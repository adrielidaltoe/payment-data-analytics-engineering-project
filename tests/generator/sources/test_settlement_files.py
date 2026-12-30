import re
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.errors import SparkRuntimeException
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DataType, DateType, DecimalType, IntegerType, StringType

from corvella.generator.arrival_policy import BusinessDayFiles
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    PaymentPath,
    is_settled_payment,
)
from corvella.generator.business_rules.refunds import REFUND_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import build_share_count_check
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import build_settlement_source
from corvella.generator.sources.settlement_files import (
    ADJUSTMENT_SHARE,
    SETTLEMENT_LATE_FILE_SHARE,
    SettlementFilesSource,
)
from corvella.generator.writers import ARRIVAL_COLUMN, CsvWriter

MONEY = DecimalType(18, 2)

SRC_5_1_COLUMN_TYPES: dict[str, DataType] = {
    "file_name": StringType(),
    "line_number": IntegerType(),
    "settlement_date": DateType(),
    "acquirer_reference": StringType(),
    "payment_id": StringType(),
    "transaction_type": StringType(),
    "gross_amount": MONEY,
    "interchange_fee": MONEY,
    "network_fee": MONEY,
    "acquirer_fee": MONEY,
    "net_amount": MONEY,
    "currency": StringType(),
}
"""The columns of a settlement line, with their types, in the spec's order."""

SRC_5_1_COLUMNS = list(SRC_5_1_COLUMN_TYPES)

LINE_COLUMNS = SRC_5_1_COLUMNS[2:]
"""The columns of a line, without its file name and number."""

PAYMENT_COLUMN_NAMES = (
    "payment_id",
    "path",
    "captured_amount",
    "settlement_date",
    "acquirer_reference",
    "interchange_fee",
    "network_fee",
    "acquirer_fee",
    "net_amount",
)
"""The payments columns the hand-made payments have: those the source reads."""

HAND_MADE_PAYMENT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in PAYMENT_COLUMN_NAMES
}

LATE_TEST_BUSINESS_DAYS = 1000
"""Hand-made sales, one per business day: about 20 late files."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""


def make_payments(
    make_table: Callable[..., DataFrame], payments: list[dict[str, Any]]
) -> DataFrame:
    """Make payments from dicts with `settled` (a date text, or None) and an
    optional `path`; a settled payment is a $100.00 credit sale."""
    rows: list[dict[str, Any]] = []
    for position, payment in enumerate(payments, start=1):
        settled = payment.get("settled")
        path = payment.get(
            "path", PaymentPath.CAPTURED if settled else PaymentPath.VOIDED_AFTER_CAPTURE
        )
        row: dict[str, Any] = {
            "payment_id": f"pay_{position}",
            "path": str(path),
            "captured_amount": Decimal("100.00"),
        }
        if settled:
            row |= {
                "settlement_date": date.fromisoformat(settled),
                "acquirer_reference": f"ref_{position:020d}",
                "interchange_fee": Decimal("2.10"),
                "network_fee": Decimal("0.14"),
                "acquirer_fee": Decimal("0.20"),
                "net_amount": Decimal("97.56"),
            }
        rows.append(row)
    return make_table(HAND_MADE_PAYMENT_COLUMN_TYPES, rows)


def make_refunds(
    make_table: Callable[..., DataFrame], refunds: list[tuple[str, str]]
) -> DataFrame:
    """Make $40.00 refunds, one per (payment ID, settlement date text)."""
    rows: list[dict[str, Any]] = [
        {
            "refund_id": f"ref_{position}",
            "payment_id": payment_id,
            "refund_ts": datetime(2026, 3, 1, tzinfo=UTC),
            "refund_amount": Decimal("40.00"),
            "reason": "customer_return",
            "settlement_date": date.fromisoformat(settled),
        }
        for position, (payment_id, settled) in enumerate(refunds, start=1)
    ]
    return make_table(REFUND_COLUMN_TYPES, rows)


def make_no_refunds(make_table: Callable[..., DataFrame]) -> DataFrame:
    """Make an empty refunds table."""
    return make_table(REFUND_COLUMN_TYPES, [])


def is_business_day(on_date: date) -> bool:
    """Check whether a date is Monday to Friday (SRC-C.6)."""
    return on_date.weekday() < 5


def count_business_days_between(start: date, end: date) -> int:
    """Count the business days after `start`, up to and including `end`."""
    return sum(
        is_business_day(start + timedelta(days=offset))
        for offset in range(1, (end - start).days + 1)
    )


def get_next_business_day(on_date: date) -> date:
    """Get the first business day after a date."""
    next_day = on_date + timedelta(days=1)
    while not is_business_day(next_day):
        next_day += timedelta(days=1)
    return next_day


def list_business_days_until(last_day: date, day_count: int) -> list[date]:
    """List the `day_count` business days up to and including `last_day`."""
    business_days: list[date] = []
    on_date = last_day
    while len(business_days) < day_count:
        if is_business_day(on_date):
            business_days.append(on_date)
        on_date -= timedelta(days=1)
    return sorted(business_days)


def collect_arrivals(source_table: DataFrame) -> list[tuple[str, str, str, str]]:
    """Collect each line's file name, payment, settlement date and arrival as text."""
    rows = (
        source_table.select(
            "file_name",
            "payment_id",
            F.col("settlement_date").cast("string").alias("settled"),
            F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival"),
        )
        .orderBy("file_name", "line_number")
        .collect()
    )
    return [(row.file_name, row.payment_id, row.settled, row.arrival) for row in rows]


@pytest.fixture(scope="module")
def settlement_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> SettlementFilesSource:
    """Return the settlement source, as the factory builds it."""
    return build_settlement_source(month_scenario, month_calendar)


@pytest.fixture(scope="module")
def exact_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> SettlementFilesSource:
    """Return the settlement source with no late file."""
    arrival_policy = BusinessDayFiles(
        month_scenario, month_calendar, "settlement_files", "settlement_date", 0.0, 10
    )
    return SettlementFilesSource(
        month_scenario, month_calendar, arrival_policy, [], CsvWriter()
    )


@pytest.fixture(scope="module")
def month_source_table(
    settlement_source: SettlementFilesSource,
    month_payment_paths: DataFrame,
    month_all_refunds: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the hand-made month's settlement source table once, saved."""
    return save_table(
        settlement_source.build_source_table(
            {"payments": month_payment_paths, "refunds": month_all_refunds}
        )
    )


def get_first_line_number(line_type: str) -> Column:
    """Get a file's first line number of one type: null if it has none."""
    return F.min(F.when(F.col("transaction_type") == line_type, F.col("line_number")))


def get_last_line_number(line_type: str) -> Column:
    """Get a file's last line number of one type: null if it has none."""
    return F.max(F.when(F.col("transaction_type") == line_type, F.col("line_number")))


def select_lines(source_table: DataFrame, transaction_type: str) -> DataFrame:
    """Keep the lines of one type, without file name, number and arrival."""
    return source_table.where(F.col("transaction_type") == transaction_type).select(
        *LINE_COLUMNS
    )


class TestSettlementFilesSource:
    """Tests of SettlementFilesSource, with hand-made payments and month."""

    def test_build_source_table_spec_columns_in_order(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-5.1: the files hold the spec's columns, in order, with their types."""
        assert month_source_table.columns == [*SRC_5_1_COLUMNS, ARRIVAL_COLUMN]
        assert [
            field.dataType for field in month_source_table.schema.fields[:-1]
        ] == list(SRC_5_1_COLUMN_TYPES.values())

    def test_build_source_table_one_sale_line_per_settled_payment(
        self, month_payment_paths: DataFrame, month_source_table: DataFrame
    ) -> None:
        """SRC-5.1, SRC-5.3, SRC-3.5: each settled payment has one sale line with
        its date, reference, amount and fees; voided and expired payments have
        none; every line is in USD."""
        sale_lines = select_lines(month_source_table, "sale")
        expected_lines = month_payment_paths.where(is_settled_payment()).select(
            "settlement_date",
            "acquirer_reference",
            "payment_id",
            F.lit("sale").alias("transaction_type"),
            F.col("captured_amount").alias("gross_amount"),
            "interchange_fee",
            "network_fee",
            "acquirer_fee",
            "net_amount",
            F.lit("USD").alias("currency"),
        )
        unsettled_ids = month_payment_paths.where(
            F.col("path") != PaymentPath.CAPTURED
        ).select("payment_id")

        assert sale_lines.count() == expected_lines.count()
        assert sale_lines.exceptAll(expected_lines).count() == 0
        assert sale_lines.select("acquirer_reference").distinct().count() == (
            sale_lines.count()
        )
        assert unsettled_ids.count() > 0
        assert month_source_table.join(unsettled_ids, "payment_id").count() == 0
        assert month_source_table.where(F.col("currency") != "USD").count() == 0

    def test_build_source_table_refund_lines(
        self,
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """SRC-5.5, SRC-5.3: each refund, alert refunds included, has one line with
        the negated amount, zero fees, its settlement date and its sale's
        reference."""
        refund_lines = select_lines(month_source_table, "refund")
        zero = F.lit(Decimal("0.00")).cast(MONEY)
        expected_lines = month_all_refunds.join(
            month_payment_paths.select("payment_id", "acquirer_reference"), "payment_id"
        ).select(
            "settlement_date",
            "acquirer_reference",
            "payment_id",
            F.lit("refund").alias("transaction_type"),
            (-F.col("refund_amount")).cast(MONEY).alias("gross_amount"),
            zero.alias("interchange_fee"),
            zero.alias("network_fee"),
            zero.alias("acquirer_fee"),
            (-F.col("refund_amount")).cast(MONEY).alias("net_amount"),
            F.lit("USD").alias("currency"),
        )

        assert refund_lines.count() == month_all_refunds.count()
        assert refund_lines.exceptAll(expected_lines).count() == 0
        assert (
            refund_lines.join(
                month_all_refunds.where(F.col("reason") == "dispute_alert").select(
                    "payment_id"
                ),
                "payment_id",
            ).count()
            > 0
        )

    def test_build_source_table_adjustment_lines(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-5.6, SRC-T.3, SRC-5.3: about 0.05% of the sales get an adjustment 1
        to 10 business days later, with the sale's reference, gross 0, an
        interchange correction of 1 to 5 cents up or down, and the other fees 0."""
        sale_lines = select_lines(month_source_table, "sale")
        adjustments = (
            select_lines(month_source_table, "adjustment")
            .alias("adjustment")
            .join(
                sale_lines.select(
                    "payment_id",
                    F.col("settlement_date").alias("sale_date"),
                    F.col("acquirer_reference").alias("sale_reference"),
                ),
                "payment_id",
            )
            .collect()
        )
        share_check = build_share_count_check(
            "adjustment lines", len(adjustments), sale_lines.count(), ADJUSTMENT_SHARE
        )

        assert adjustments
        assert share_check.is_in_range()
        for adjustment in adjustments:
            business_days = count_business_days_between(
                adjustment.sale_date, adjustment.settlement_date
            )
            correction_cents = int(adjustment.interchange_fee * 100)
            assert 1 <= business_days <= 10
            assert adjustment.acquirer_reference == adjustment.sale_reference
            assert adjustment.gross_amount == Decimal("0.00")
            assert 1 <= abs(correction_cents) <= 5
            assert adjustment.network_fee == adjustment.acquirer_fee == Decimal("0.00")
            assert adjustment.net_amount == -adjustment.interchange_fee

    def test_build_source_table_net_is_gross_less_fees(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-5.1: on every line, the net amount is the gross less the three fees."""
        fees = F.col("interchange_fee") + F.col("network_fee") + F.col("acquirer_fee")

        assert (
            month_source_table.where(
                F.col("net_amount") != F.col("gross_amount") - fees
            ).count()
            == 0
        )

    def test_build_source_table_line_numbers_per_file(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-5.1, SRC-F.2: each file is named after its settlement date, and its
        lines are numbered from 1, sales before refunds before adjustments."""

        files = (
            month_source_table.groupBy("file_name", "settlement_date")
            .agg(
                F.count(F.lit(1)).alias("lines"),
                F.min("line_number").alias("first"),
                F.max("line_number").alias("last"),
                F.countDistinct("line_number").alias("numbers"),
                get_last_line_number("sale").alias("last_sale"),
                get_first_line_number("refund").alias("first_refund"),
                get_last_line_number("refund").alias("last_refund"),
                get_first_line_number("adjustment").alias("first_adjustment"),
            )
            .collect()
        )

        assert month_source_table.select("file_name").distinct().count() == len(files)
        for file in files:
            assert file.file_name == f"acq_settlement_{file.settlement_date:%Y%m%d}.csv"
            assert (file.first, file.last, file.numbers) == (1, file.lines, file.lines)
            later_firsts = [
                line_number
                for line_number in (file.first_refund, file.first_adjustment)
                if line_number is not None
            ]
            if file.last_sale is not None:
                assert all(file.last_sale < first for first in later_firsts)
            if file.last_refund is not None and file.first_adjustment is not None:
                assert file.last_refund < file.first_adjustment

    def test_build_source_table_late_files_next_business_day(
        self,
        make_table: Callable[..., DataFrame],
        settlement_source: SettlementFilesSource,
    ) -> None:
        """SRC-T.4, SRC-B.5: on one sale per business day for 1,000 business days,
        about 2% of the files arrive at 10:00 UTC on the next business day, keeping
        their file name."""
        business_days = list_business_days_until(
            date(2026, 10, 30), LATE_TEST_BUSINESS_DAYS
        )
        payments = make_payments(
            make_table, [{"settled": day.isoformat()} for day in business_days]
        )
        source_table = settlement_source.build_source_table(
            {"payments": payments, "refunds": make_no_refunds(make_table)}
        )

        arrivals = collect_arrivals(
            source_table.where(F.col("transaction_type") == "sale")
        )

        late_arrivals = [
            (file_name, settled, arrival)
            for file_name, _, settled, arrival in arrivals
            if arrival != f"{settled} 10:00:00"
        ]
        late_files_check = build_share_count_check(
            "late files", len(late_arrivals), len(arrivals), SETTLEMENT_LATE_FILE_SHARE
        )
        assert len(arrivals) == LATE_TEST_BUSINESS_DAYS
        assert late_arrivals
        assert late_files_check.is_in_range()
        for file_name, settled, arrival in late_arrivals:
            settled_date = date.fromisoformat(settled)
            assert file_name == f"acq_settlement_{settled_date:%Y%m%d}.csv"
            assert arrival == f"{get_next_business_day(settled_date)} 10:00:00"

    def test_build_source_table_arrives_at_10_on_settlement_date(
        self, make_table: Callable[..., DataFrame], exact_source: SettlementFilesSource
    ) -> None:
        """SRC-F.1: a sale settled on a Monday arrives at 10:00 UTC that day."""
        payments = make_payments(make_table, [{"settled": "2026-03-16"}])

        source_table = exact_source.build_source_table(
            {"payments": payments, "refunds": make_no_refunds(make_table)}
        )

        assert collect_arrivals(source_table) == [
            (
                "acq_settlement_20260316.csv",
                "pay_1",
                "2026-03-16",
                "2026-03-16 10:00:00",
            )
        ]

    def test_build_source_table_end_date_rows_dropped(
        self, make_table: Callable[..., DataFrame], exact_source: SettlementFilesSource
    ) -> None:
        """SRC-C.1: a refund settling after end_date gets no line."""
        payments = make_payments(make_table, [{"settled": "2026-10-01"}])
        refunds = make_refunds(make_table, [("pay_1", "2026-11-02")])

        source_table = exact_source.build_source_table(
            {"payments": payments, "refunds": refunds}
        )

        assert collect_arrivals(source_table) == [
            (
                "acq_settlement_20261001.csv",
                "pay_1",
                "2026-10-01",
                "2026-10-01 10:00:00",
            )
        ]

    def test_build_source_table_unsettled_rows_cached_together_kept_out(
        self, make_table: Callable[..., DataFrame], exact_source: SettlementFilesSource
    ) -> None:
        """SRC-3.5: payments that don't settle, cached in one batch with a settled
        one, don't stop the job and get no line.

        Spark may merge the source's filter with the arrival policy's and compute
        the arrival of the unsettled rows (task 18, decision D).
        """
        payments = (
            make_payments(
                make_table,
                [
                    {"settled": "2026-03-16"},
                    {"settled": None},
                    {"settled": None, "path": PaymentPath.EXPIRED},
                ],
            )
            .coalesce(1)
            .cache()
        )

        try:
            source_table = exact_source.build_source_table(
                {"payments": payments, "refunds": make_no_refunds(make_table)}
            )
            arrivals = collect_arrivals(source_table)
        finally:
            payments.unpersist()

        assert [payment_id for _, payment_id, _, _ in arrivals] == ["pay_1"]

    def test_build_source_table_refund_without_sale_raises_error(
        self, make_table: Callable[..., DataFrame], exact_source: SettlementFilesSource
    ) -> None:
        payments = make_payments(make_table, [{"settled": "2026-03-16"}])
        refunds = make_refunds(make_table, [("pay_9", "2026-03-18")])

        source_table = exact_source.build_source_table(
            {"payments": payments, "refunds": refunds}
        )

        with pytest.raises(
            SparkRuntimeException,
            match="refund ref_1 of payment pay_9 has no settled sale",
        ):
            source_table.collect()

    def test_build_source_table_missing_payments_column_raises_error(
        self, make_table: Callable[..., DataFrame], exact_source: SettlementFilesSource
    ) -> None:
        payments = make_payments(make_table, [{"settled": "2026-03-16"}]).drop(
            "acquirer_reference"
        )

        with pytest.raises(KeyError, match="the table has no acquirer_reference column"):
            exact_source.build_source_table(
                {"payments": payments, "refunds": make_no_refunds(make_table)}
            )

    def test_build_source_table_missing_refunds_column_raises_error(
        self, make_table: Callable[..., DataFrame], exact_source: SettlementFilesSource
    ) -> None:
        payments = make_payments(make_table, [{"settled": "2026-03-16"}])
        refunds = make_no_refunds(make_table).drop("settlement_date")

        with pytest.raises(KeyError, match="the table has no settlement_date column"):
            exact_source.build_source_table({"payments": payments, "refunds": refunds})

    def test_write_files_writes_daily_csv_files(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: SettlementFilesSource,
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.11: each business day is one CSV file named after
        its arrival hour, with a header row and amounts with a `.`."""
        payments = make_payments(make_table, [{"settled": "2026-03-16"}])
        refunds = make_refunds(make_table, [("pay_1", "2026-03-16")])
        source_table = exact_source.build_source_table(
            {"payments": payments, "refunds": refunds}
        )

        written_files = exact_source.write_files(
            source_table, tmp_path, date(2026, 3, 16), date(2026, 3, 16)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "settlement_files/arrival_date=2026-03-16/settlement_20260316T10.csv"
        ]
        assert written_files[0].read_text(encoding="utf-8").splitlines() == [
            ",".join(SRC_5_1_COLUMNS),
            "acq_settlement_20260316.csv,1,2026-03-16,ref_00000000000000000001,pay_1,"
            "sale,100.00,2.10,0.14,0.20,97.56,USD",
            "acq_settlement_20260316.csv,2,2026-03-16,ref_00000000000000000001,pay_1,"
            "refund,-40.00,0.00,0.00,0.00,-40.00,USD",
        ]

    def test_write_files_late_file_shares_next_days_file(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: SettlementFilesSource,
        tmp_path: Path,
    ) -> None:
        """SRC-T.4, SRC-F.2: a late file arrives in the next day's CSV, its lines
        first and keeping their own file name and numbers."""
        payments = make_payments(
            make_table,
            [
                {"settled": "2026-03-20"},
                {"settled": "2026-03-19"},
                {"settled": "2026-03-20"},
            ],
        )
        source_table = exact_source.build_source_table(
            {"payments": payments, "refunds": make_no_refunds(make_table)}
        ).withColumn(ARRIVAL_COLUMN, F.to_timestamp(F.lit("2026-03-20 10:00:00")))

        written_files = exact_source.write_files(
            source_table, tmp_path, date(2026, 3, 20), date(2026, 3, 20)
        )

        lines = written_files[0].read_text(encoding="utf-8").splitlines()
        assert len(written_files) == 1
        assert [line.split(",")[:2] + [line.split(",")[4]] for line in lines[1:]] == [
            ["acq_settlement_20260319.csv", "1", "pay_2"],
            ["acq_settlement_20260320.csv", "1", "pay_1"],
            ["acq_settlement_20260320.csv", "2", "pay_3"],
        ]

    def test_summarize_source_table_counts(
        self,
        settlement_source: SettlementFilesSource,
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """The report counts every line once, the adjustments and the late files,
        each in its range, with the volume and the lines of each type."""
        row_count = month_source_table.count()
        type_counts = {
            row.transaction_type: row["count"]
            for row in month_source_table.groupBy("transaction_type").count().collect()
        }

        report = settlement_source.summarize_source_table(
            month_source_table,
            {"payments": month_payment_paths, "refunds": month_all_refunds},
        )

        rows_check, adjustments_check, _ = report.count_checks
        assert report.title == "settlement files source report"
        assert report.info_lines == (
            f"rows over the history: {row_count:,} "
            "(SRC-V.1 about 3,400,000 on the spec's window)",
            f"lines: {type_counts['sale']:,} sale, {type_counts['refund']:,} refund, "
            f"{type_counts['adjustment']:,} adjustment",
        )
        assert (rows_check.actual_count, rows_check.expected_count) == (
            row_count,
            row_count,
        )
        assert adjustments_check.actual_count == type_counts["adjustment"]
        assert all(count_check.is_in_range() for count_check in report.count_checks)

    def test_summarize_source_table_lost_rows_raises_error(
        self,
        settlement_source: SettlementFilesSource,
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        row_count = month_source_table.count()
        source_table = month_source_table.where(
            ~(
                (F.col("line_number") == 1)
                & (F.col("file_name") == "acq_settlement_20260316.csv")
            )
        )

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"the source table's rows: {row_count - 1}, expected {row_count}; "
                "rows were lost or added between the payments and refunds and the files"
            ),
        ):
            settlement_source.summarize_source_table(
                source_table,
                {"payments": month_payment_paths, "refunds": month_all_refunds},
            )

    def test_summarize_source_table_missing_arrival_raises_error(
        self,
        settlement_source: SettlementFilesSource,
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        with pytest.raises(KeyError, match="the table has no arrival_ts column"):
            settlement_source.summarize_source_table(
                month_source_table.drop(ARRIVAL_COLUMN),
                {"payments": month_payment_paths, "refunds": month_all_refunds},
            )
