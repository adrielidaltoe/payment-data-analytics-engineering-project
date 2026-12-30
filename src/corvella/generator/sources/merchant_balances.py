"""The merchant balances source: the internal ledger's daily snapshot (Source 10).

`BalanceBuilder` keeps every day of each merchant's ledger; this source writes
the days the ledger reports (`is_reported`, SRC-10.1), with the SRC-10.2
columns. Each day's file arrives at 06:00 UTC the next day (SRC-F.1), so the
day of `end_date` arrives after the window and is not written (SRC-C.1). The
spec gives the source no late files and no trap.
"""

from collections.abc import Mapping

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    BooleanType,
    DateType,
    StringType,
    StructField,
    StructType,
)

from corvella.generator.core.checks import check_column_type
from corvella.generator.core.columns import MONEY_TYPE
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    check_count_matches,
)
from corvella.generator.sources.base import SourceGenerator

MERCHANT_BALANCES_ARRIVAL_HOUR = 6
"""The UTC hour the balances file arrives, the day after its balance date (SRC-F.1)."""

BALANCE_DATE_COLUMN = "balance_date"
"""The column of the ledger day a row covers, the arrival policy's time column."""

REPORTED_COLUMN = "is_reported"
"""The balances' column of the days Source 10 reports; not written."""

MERCHANT_BALANCES_COLUMNS = StructType(
    [
        StructField(BALANCE_DATE_COLUMN, DateType()),
        StructField("merchant_id", StringType()),
        StructField("available_balance", MONEY_TYPE),
        StructField("reserve_balance", MONEY_TYPE),
        StructField("written_off_amount", MONEY_TYPE),
    ]
)
"""The columns of the merchant balances files, in the spec's order (SRC-10.2)."""

_LOST_ROWS_REASON = "rows were lost or added between the balances and the files"
"""What a gap between the balances and the source table means, for the message."""


class MerchantBalancesSource(SourceGenerator):
    """Writes the merchant balances files from the ledger's reported days.

    Example:
        balances_source = factory.create("merchant_balances")
        generator_tables = {"merchant_balances": balances}
        source_table = balances_source.build_source_table(generator_tables)
        report = balances_source.summarize_source_table(
            source_table, generator_tables
        )
        report.write_to_log(logger)
    """

    @property
    def source_name(self) -> str:
        """The inbox folder `merchant_balances`, also the file prefix."""
        return "merchant_balances"

    @property
    def columns(self) -> StructType:
        """The SRC-10.2 columns, in the spec's order."""
        return MERCHANT_BALANCES_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """A day's file has one row per merchant."""
        return (BALANCE_DATE_COLUMN, "merchant_id")

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the ledger's balances."""
        return ("merchant_balances",)

    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
        """Count the source table's rows against the reported days arriving by `end_date`.

        It runs two Spark jobs: call it on the saved source table and balances.

        Args:
            source_table: The table `build_source_table` returned.
            generator_tables: The generator's tables it was built from, by entity.

        Returns:
            The "merchant balances source report": the rows, exact. SRC-V.1's
            volume is in the balances report.

        Raises:
            KeyError: If `generator_tables` lacks the balances, or they lack
                `is_reported` or a column of `columns`.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's rows differ from the reported days
                whose file arrives by `end_date`.
        """
        self._check_input_tables(generator_tables)
        selected_balances = self._select_source_table(generator_tables)
        expected_row_count = self.arrival_policy.assign_arrival(selected_balances).count()
        rows_check = build_exact_count_check(
            "rows", source_table.count(), expected_row_count
        )
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        return CountReport(
            title="merchant balances source report",
            info_lines=(),
            count_checks=(rows_check,),
        )

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Select the reported days of the ledger, with the SRC-10.2 columns.

        Args:
            generator_tables: Holds `merchant_balances`.

        Returns:
            One row per reported merchant day: the columns of `columns`.

        Raises:
            KeyError: If the balances lack `is_reported` or a column of `columns`.
            TypeError: If one of those columns has another type.
        """
        balances = generator_tables["merchant_balances"]
        self._check_column_types(balances)
        check_column_type(balances, REPORTED_COLUMN, BooleanType())
        return balances.where(F.col(REPORTED_COLUMN)).select(*self.columns.fieldNames())
