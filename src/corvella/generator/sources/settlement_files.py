"""The acquirer's settlement files: one CSV per business day (Source 5).

Every business day, the acquirer lists each transaction whose money moved that
day: the settled sales, the refunds and a few fee adjustments (SRC-5.1). The
sale lines come from the payments (task 16), the refund lines from the refunds
(task 19); a refund line carries its sale's `acquirer_reference` (SRC-5.3).
The adjustment lines (SRC-5.6, SRC-T.3) are drawn here, from the sale lines,
so they get their file name, line number and lateness like any other line
(task 22, decision A1). Each line keeps the acquirer's own `file_name` and its
`line_number`, set by the settlement date, so a late file (SRC-T.4) keeps them
when it arrives with the next business day's file.
"""

from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from corvella.generator.arrival_policy import ArrivalPolicy
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    is_settled_payment,
)
from corvella.generator.business_rules.refunds import REFUND_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_type, check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.data_traps import DataQualityTrap
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.writers import ARRIVAL_COLUMN, FileWriter

SETTLEMENT_TIME_COLUMN = "settlement_date"
"""The file column of each line's settlement date, which sets its file."""

SETTLEMENT_ARRIVAL_HOUR = 10
"""The UTC hour each settlement file arrives on its settlement date (SRC-F.1)."""

SETTLEMENT_LATE_FILE_SHARE = 0.02
"""Share of settlement files that arrive one business day late (SRC-B.5, SRC-T.4)."""

SALE_LINE = "sale"
"""The `transaction_type` of a settled sale."""

REFUND_LINE = "refund"
"""The `transaction_type` of a settled refund (SRC-5.5)."""

ADJUSTMENT_LINE = "adjustment"
"""The `transaction_type` of a fee adjustment (SRC-5.6)."""

ADJUSTMENT_SHARE = 0.0005
"""Share of sales that get an adjustment line (SRC-5.6, SRC-T.3)."""

ADJUSTMENT_BUSINESS_DAYS = (1, 10)
"""An adjustment settles 1 to 10 business days after its sale (SRC-5.6)."""

ADJUSTMENT_CENTS = (1, 5)
"""An adjustment corrects the interchange fee by 1 to 5 cents, up or down
(decision B1)."""

SETTLEMENT_CURRENCY = "USD"
"""Every line's currency (SRC-5.1, SRC-C.7)."""

ACQUIRER_FILE_NAME_PREFIX = "acq_settlement_"
"""The start of the acquirer's file name, `acq_settlement_<yyyyMMdd>.csv`."""

SPEC_RUN_VOLUME_ROWS = 3_400_000
"""SRC-V.1's volume of the settlement files on the spec's 24-month run, in rows."""

_MONEY_TYPE = DecimalType(18, 2)
"""The type of every amount (SRC-C.7)."""

SETTLEMENT_FILE_COLUMNS = StructType(
    [
        StructField("file_name", StringType()),
        StructField("line_number", IntegerType()),
        StructField(SETTLEMENT_TIME_COLUMN, DateType()),
        StructField("acquirer_reference", StringType()),
        StructField("payment_id", StringType()),
        StructField("transaction_type", StringType()),
        StructField("gross_amount", _MONEY_TYPE),
        StructField("interchange_fee", _MONEY_TYPE),
        StructField("network_fee", _MONEY_TYPE),
        StructField("acquirer_fee", _MONEY_TYPE),
        StructField("net_amount", _MONEY_TYPE),
        StructField("currency", StringType()),
    ]
)
"""The columns of the settlement files, in the spec's order (SRC-5.1)."""

_LINE_COLUMNS = [
    field.name
    for field in SETTLEMENT_FILE_COLUMNS.fields
    if field.name not in ("file_name", "line_number")
]
"""The columns of a line before its file name and number are added."""

_PAYMENT_INPUT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "path",
        "captured_amount",
        SETTLEMENT_TIME_COLUMN,
        "acquirer_reference",
        "interchange_fee",
        "network_fee",
        "acquirer_fee",
        "net_amount",
    )
}
"""The payments columns the source reads, with their types."""

_REFUND_INPUT_COLUMN_TYPES = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in (
        "refund_id",
        "payment_id",
        "refund_amount",
        SETTLEMENT_TIME_COLUMN,
    )
}
"""The refunds columns the source reads, with their types."""

_LINE_RANK = {SALE_LINE: 1, REFUND_LINE: 2, ADJUSTMENT_LINE: 3}
"""The order of the line types in a file: sales, refunds, adjustments (decision C1)."""

_TIE_BREAK_COLUMN = "settlement_line_tie_break"
"""Hidden: orders two lines of one type and reference: the refund ID, else the
payment ID."""

_NO_SETTLEMENT_DATE = date(1970, 1, 1)
"""The settlement date given to payments that don't settle, a Thursday.

`_select_sale_lines` drops those payments, but Spark may merge that filter with
the arrival policy's and compute the arrival first, which stops on a null date
(task 18, decision D). No such row reaches the files.
"""

_LOST_ROWS_REASON = (
    "rows were lost or added between the payments and refunds and the files"
)
"""What a gap between the input tables and the source table means, for the message."""


class SettlementFilesSource(SourceGenerator):
    """Writes the settlement files from the payments and the refunds.

    Example:
        settlement_source = factory.create("settlement_files")
        generator_tables = {"payments": payments, "refunds": refunds}
        source_table = settlement_source.build_source_table(generator_tables)
        report = settlement_source.summarize_source_table(
            source_table, generator_tables
        )
        report.write_to_log(logger)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        arrival_policy: ArrivalPolicy,
        traps: Sequence[DataQualityTrap],
        writer: FileWriter,
    ) -> None:
        """Create the source with its delivery parts.

        Args:
            scenario: The run's settings, for the seed of the adjustment draws.
            calendar: The calendar, for the adjustments' business days.
            arrival_policy: Adds each row's `arrival_ts`: the business-day files.
            traps: The data quality traps, run in order; may be empty.
            writer: Writes the CSV files.
        """
        super().__init__(arrival_policy, traps, writer)
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)

    @property
    def source_name(self) -> str:
        """The inbox folder `settlement_files`."""
        return "settlement_files"

    @property
    def file_prefix(self) -> str:
        """The file names start with `settlement` (SRC-F.2)."""
        return "settlement"

    @property
    def columns(self) -> StructType:
        """The SRC-5.1 columns, in order, with their types."""
        return SETTLEMENT_FILE_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """A late file shares its arrival with the next day's: each keeps its name."""
        return ("file_name", "line_number")

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the payments and the refunds."""
        return ("payments", "refunds")

    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
        """Count the source table's lines, adjustments and late files.

        It runs two Spark jobs: call it on the saved source table and inputs.

        Args:
            source_table: The table `build_source_table` returned.
            generator_tables: The generator's tables it was built from, by entity.

        Returns:
            The "settlement files source report": the rows, exact against the
            lines arriving by `end_date`; the adjustment lines, against
            `ADJUSTMENT_SHARE` of the sale lines; the late files (a `file_name`
            arriving after its settlement date), against
            `SETTLEMENT_LATE_FILE_SHARE` of the files; SRC-V.1's volume and
            the lines of each type as information lines.

        The expected rows are the lines the arrival policy keeps, so the window
        rule lives in the policy alone.

        Raises:
            KeyError: If `source_table` lacks a column of `columns` or
                `arrival_ts`, or an input lacks a column the source reads.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's rows differ from the lines
                arriving by `end_date`.
        """
        self._check_input_tables(generator_tables)
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType)
        selected_lines = self._select_source_table(generator_tables)
        expected_row_count = self.arrival_policy.assign_arrival(selected_lines).count()
        is_late = F.to_date(F.col(ARRIVAL_COLUMN)) > F.col(SETTLEMENT_TIME_COLUMN)
        totals = source_table.agg(
            F.count(F.lit(1)).alias("rows"),
            *(
                F.count(F.when(F.col("transaction_type") == line_type, 1)).alias(
                    line_type
                )
                for line_type in _LINE_RANK
            ),
            F.countDistinct("file_name").alias("files"),
            F.countDistinct(F.when(is_late, F.col("file_name"))).alias("late_files"),
        ).collect()[0]
        rows_check = build_exact_count_check(
            "rows", int(totals["rows"]), expected_row_count
        )
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        adjustments_check = build_share_count_check(
            "adjustment lines",
            int(totals[ADJUSTMENT_LINE]),
            int(totals[SALE_LINE]),
            ADJUSTMENT_SHARE,
        )
        late_files_check = build_share_count_check(
            "late files",
            int(totals["late_files"]),
            int(totals["files"]),
            SETTLEMENT_LATE_FILE_SHARE,
        )
        line_counts_text = ", ".join(
            f"{int(totals[line_type]):,} {line_type}" for line_type in _LINE_RANK
        )
        return CountReport(
            title="settlement files source report",
            info_lines=(
                f"rows over the history: {rows_check.actual_count:,} "
                f"(SRC-V.1 about {SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
                f"lines: {line_counts_text}",
            ),
            count_checks=(rows_check, adjustments_check, late_files_check),
        )

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Build the sale, refund and adjustment lines, numbered in their files.

        Args:
            generator_tables: Holds `payments` and `refunds`.

        Returns:
            The lines, with the SRC-5.1 columns.

        The Spark job stops if a refund's payment has no sale line.

        Raises:
            KeyError: If an input lacks a column the source reads.
            TypeError: If one of those columns has another type.
        """
        payments = generator_tables["payments"]
        refunds = generator_tables["refunds"]
        check_column_types(payments, _PAYMENT_INPUT_COLUMN_TYPES)
        check_column_types(refunds, _REFUND_INPUT_COLUMN_TYPES)
        sale_lines = self._select_sale_lines(payments)
        refund_lines = self._select_refund_lines(refunds, sale_lines)
        adjustment_lines = self._build_adjustment_lines(sale_lines)
        all_lines = sale_lines.unionByName(refund_lines).unionByName(adjustment_lines)
        return _add_file_name_and_line_number(all_lines)

    def _select_sale_lines(self, payments: DataFrame) -> DataFrame:
        """Select one sale line per settled payment (SRC-5.1, SRC-5.4, SRC-3.5).

        Args:
            payments: The payments, with the columns the source reads.

        Returns:
            One line per settled payment, with the line columns and the tie
            break; the gross amount is the captured amount.
        """
        is_settled = F.coalesce(is_settled_payment(), F.lit(False))
        settlement_date = F.when(is_settled, F.col(SETTLEMENT_TIME_COLUMN)).otherwise(
            F.lit(_NO_SETTLEMENT_DATE)
        )
        return payments.where(is_settled).select(
            settlement_date.alias(SETTLEMENT_TIME_COLUMN),
            "acquirer_reference",
            "payment_id",
            F.lit(SALE_LINE).alias("transaction_type"),
            F.col("captured_amount").alias("gross_amount"),
            "interchange_fee",
            "network_fee",
            "acquirer_fee",
            "net_amount",
            F.lit(SETTLEMENT_CURRENCY).alias("currency"),
            F.col("payment_id").alias(_TIE_BREAK_COLUMN),
        )

    def _select_refund_lines(
        self, refunds: DataFrame, sale_lines: DataFrame
    ) -> DataFrame:
        """Select one refund line per refund, with its sale's reference (SRC-5.5).

        Args:
            refunds: The refunds, ordinary and after alerts.
            sale_lines: The sale lines, for each payment's `acquirer_reference`.

        Returns:
            One line per refund: the negated refund amount, zero fees, on the
            refund's settlement date.

        The Spark job stops if a refund's payment has no sale line.
        """
        sale_references = sale_lines.select(
            "payment_id", F.col("acquirer_reference").alias("sale_reference")
        )
        no_sale_message = F.concat(
            F.lit("refund "),
            F.col("refund_id"),
            F.lit(" of payment "),
            F.col("payment_id"),
            F.lit(" has no settled sale"),
        )
        acquirer_reference = F.when(
            F.col("sale_reference").isNull(), F.raise_error(no_sale_message)
        ).otherwise(F.col("sale_reference"))
        gross_amount = (-F.col("refund_amount")).cast(_MONEY_TYPE)
        zero_fee = F.lit(Decimal("0.00")).cast(_MONEY_TYPE)
        return refunds.join(sale_references, "payment_id", "left").select(
            SETTLEMENT_TIME_COLUMN,
            acquirer_reference.alias("acquirer_reference"),
            "payment_id",
            F.lit(REFUND_LINE).alias("transaction_type"),
            gross_amount.alias("gross_amount"),
            zero_fee.alias("interchange_fee"),
            zero_fee.alias("network_fee"),
            zero_fee.alias("acquirer_fee"),
            gross_amount.alias("net_amount"),
            F.lit(SETTLEMENT_CURRENCY).alias("currency"),
            F.col("refund_id").alias(_TIE_BREAK_COLUMN),
        )

    def _build_adjustment_lines(self, sale_lines: DataFrame) -> DataFrame:
        """Draw an adjustment line for `ADJUSTMENT_SHARE` of the sales (SRC-5.6).

        Which sales, how many business days later, by how many cents and in
        which direction are drawn keyed on the payment ID, so the same lines
        come out on every run (SRC-C.4). Only the interchange fee is corrected
        (decision B1).

        Args:
            sale_lines: The sale lines.

        Returns:
            One line per sale picked: gross 0, the interchange correction, the
            other fees 0 and the negated correction as the net amount, 1 to 10
            business days after the sale's settlement date.
        """
        is_picked = (
            self._random_values.draw_uniform("payment_id", "settlement_adjustment")
            < ADJUSTMENT_SHARE
        )
        business_days = self._random_values.draw_integer(
            "payment_id", "settlement_adjustment_days", *ADJUSTMENT_BUSINESS_DAYS
        )
        cents = self._random_values.draw_integer(
            "payment_id", "settlement_adjustment_cents", *ADJUSTMENT_CENTS
        )
        is_fee_down = (
            self._random_values.draw_uniform("payment_id", "settlement_adjustment_sign")
            < 0.5
        )
        signed_cents = F.when(is_fee_down, -cents).otherwise(cents)
        correction = (signed_cents * F.lit(Decimal("0.01"))).cast(_MONEY_TYPE)
        zero_amount = F.lit(Decimal("0.00")).cast(_MONEY_TYPE)
        adjustment_date = self._calendar.add_business_days(
            F.col(SETTLEMENT_TIME_COLUMN), business_days
        )
        return sale_lines.where(is_picked).select(
            adjustment_date.alias(SETTLEMENT_TIME_COLUMN),
            "acquirer_reference",
            "payment_id",
            F.lit(ADJUSTMENT_LINE).alias("transaction_type"),
            zero_amount.alias("gross_amount"),
            correction.alias("interchange_fee"),
            zero_amount.alias("network_fee"),
            zero_amount.alias("acquirer_fee"),
            (-correction).cast(_MONEY_TYPE).alias("net_amount"),
            F.lit(SETTLEMENT_CURRENCY).alias("currency"),
            F.col("payment_id").alias(_TIE_BREAK_COLUMN),
        )


def build_acquirer_file_name(settlement_date: Column) -> Column:
    """Build the acquirer's file name, such as `acq_settlement_20260817.csv` (SRC-5.1).

    Args:
        settlement_date: Column of the lines' settlement dates.

    Returns:
        A `string` column expression.
    """
    return F.concat(
        F.lit(ACQUIRER_FILE_NAME_PREFIX),
        F.date_format(settlement_date, "yyyyMMdd"),
        F.lit(".csv"),
    )


def _add_file_name_and_line_number(lines: DataFrame) -> DataFrame:
    """Add each line's `file_name` and its `line_number` in that file (decision C1).

    Lines are numbered from 1 within each settlement date: sales, then refunds,
    then adjustments, each by `acquirer_reference`, then the tie break.

    Args:
        lines: The lines, with the line columns and the tie break.

    Returns:
        The lines with the SRC-5.1 columns, in order.
    """
    line_rank = F.lit(None).cast("int")
    for line_type, rank in _LINE_RANK.items():
        line_rank = F.when(F.col("transaction_type") == line_type, rank).otherwise(
            line_rank
        )
    file_order = Window.partitionBy(SETTLEMENT_TIME_COLUMN).orderBy(
        line_rank, F.col("acquirer_reference"), F.col(_TIE_BREAK_COLUMN)
    )
    return lines.select(
        build_acquirer_file_name(F.col(SETTLEMENT_TIME_COLUMN)).alias("file_name"),
        F.row_number().over(file_order).alias("line_number"),
        *_LINE_COLUMNS,
    )
