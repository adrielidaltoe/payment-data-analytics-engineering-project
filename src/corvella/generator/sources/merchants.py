"""The merchants source: the Know Your Customer system's daily change extract (Source 9).

Each merchant version, built by `MerchantVersionBuilder`, is one row of the
extract of its `extract_date`. The file of that day arrives the next morning at
05:00 UTC (SRC-F.1, SRC-9.1). The versions already carry the source's defects:
late onboarding records (SRC-9.7), backdated changes (SRC-9.8) and the initial
extract (SRC-9.9). So the source adds no trap.
"""

from collections.abc import Mapping

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from corvella.generator.core.checks import check_column_type
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    check_count_matches,
)
from corvella.generator.sources.base import SourceGenerator

MERCHANTS_ARRIVAL_HOUR = 5
"""The UTC hour the merchants file arrives, the day after its extract date (SRC-F.1)."""

EXTRACT_DATE_COLUMN = "extract_date"
"""The versions' column of the day whose extract holds the row; not written."""

SPEC_RUN_VOLUME_ROWS = 2400
"""SRC-V.1's volume of the merchants source on the spec's 24-month run, in rows."""

MERCHANTS_COLUMNS = StructType(
    [
        StructField("merchant_id", StringType()),
        StructField("legal_name", StringType()),
        StructField("mcc", StringType()),
        StructField("segment", StringType()),
        StructField("risk_tier", StringType()),
        StructField("reserve_rate", DecimalType(5, 4)),
        StructField("status", StringType()),
        StructField("account_manager_id", StringType()),
        StructField("contact_email", StringType()),
        StructField("onboarding_date", DateType()),
        StructField("updated_at", TimestampType()),
    ]
)
"""The columns of the merchants files, in the spec's order (SRC-9.2)."""

_LOST_ROWS_REASON = "rows were lost or added between the versions and the files"
"""What a gap between the versions and the source table means, for the message."""


class MerchantsSource(SourceGenerator):
    """Writes the merchants files from the merchant versions.

    Example:
        merchants_source = factory.create("merchants")
        generator_tables = {"merchant_versions": versions}
        source_table = merchants_source.build_source_table(generator_tables)
        report = merchants_source.summarize_source_table(
            source_table, generator_tables
        )
        report.write_to_log(logger)
    """

    @property
    def source_name(self) -> str:
        """The inbox folder `merchants`, also the file prefix."""
        return "merchants"

    @property
    def columns(self) -> StructType:
        """The SRC-9.2 columns, in the spec's order."""
        return MERCHANTS_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """A merchant's versions in one file are told apart by `updated_at`."""
        return ("merchant_id", "updated_at")

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the merchant versions."""
        return ("merchant_versions",)

    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
        """Count the source table's rows against the versions arriving by `end_date`.

        It runs two Spark jobs: call it on the saved source table and versions.

        Args:
            source_table: The table `build_source_table` returned.
            generator_tables: The generator's tables it was built from, by entity.

        Returns:
            The "merchants source report": the rows, exact, and SRC-V.1's volume
            as an information line, since it only holds on the spec's window.

        The expected rows are the versions the arrival policy keeps, so the
        window rule lives in the policy alone.

        Raises:
            KeyError: If `generator_tables` lacks the versions, or they lack
                `extract_date` or a column of `columns`.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's rows differ from the versions whose
                file arrives by `end_date`.
        """
        self._check_input_tables(generator_tables)
        selected_versions = self._select_source_table(generator_tables)
        expected_row_count = self.arrival_policy.assign_arrival(selected_versions).count()
        rows_check = build_exact_count_check(
            "rows", source_table.count(), expected_row_count
        )
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        return CountReport(
            title="merchants source report",
            info_lines=(
                f"rows over the history: {rows_check.actual_count:,} "
                f"(SRC-V.1 about {SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
            ),
            count_checks=(rows_check,),
        )

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Select the SRC-9.2 columns of the versions, and the hidden `extract_date`.

        Args:
            generator_tables: Holds `merchant_versions`.

        Returns:
            One row per version: the columns of `columns`, then `extract_date`.

        Raises:
            KeyError: If the versions lack `extract_date` or a column of `columns`.
            TypeError: If one of those columns has another type.
        """
        versions = generator_tables["merchant_versions"]
        self._check_column_types(versions)
        check_column_type(versions, EXTRACT_DATE_COLUMN, DateType())
        return versions.select(*self.columns.fieldNames(), EXTRACT_DATE_COLUMN)
