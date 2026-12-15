"""The gateway authorizations source: one line per authorization attempt (Source 1).

The payment gateway sends a JSON Lines file every hour, 5 minutes after the
hour it covers, with every attempt of that hour, approved or declined (SRC-F.1).
Each payment of the payments table is one attempt. The files keep the SRC-1.1
columns and drop the hidden ones the business rules added.

A new merchant's first-day authorizations mostly arrive before its onboarding
row in the merchants files (SRC-T.5). No trap makes this: it follows from the
merchant selling from its onboarding time and its record arriving the next
morning.
"""

from collections.abc import Mapping

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Row
from pyspark.sql.types import StructField, StructType, TimestampType

from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.checks import check_column_type
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import SEQUENCE_NUMBER_COLUMN
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.writers import ARRIVAL_COLUMN

SPEC_RUN_VOLUME_ROWS = 3_650_000
"""SRC-V.1's volume of the authorizations source on the spec's 24-month run, in rows."""

HIDDEN_PAYMENT_COLUMNS = ("segment", SEQUENCE_NUMBER_COLUMN)
"""The payments table's columns that no authorization file shows."""

AUTHORIZATION_COLUMNS = StructType(
    [
        StructField(column_name, column_type)
        for column_name, column_type in PAYMENT_COLUMN_TYPES.items()
        if column_name not in HIDDEN_PAYMENT_COLUMNS
    ]
)
"""The columns of the authorization files, in the spec's order (SRC-1.1)."""

AUTHORIZATION_ID_COLUMN = "authorization_id"
"""The column that identifies each authorization; a resent copy keeps it."""

_LOST_ROWS_REASON = "rows were lost or added between the payments and the files"
"""What a gap between the payments and the source table means, for the message."""


class GatewayAuthorizationsSource(SourceGenerator):
    """Writes the gateway authorization files from the payments.

    Example:
        authorizations_source = factory.create("gateway_authorizations")
        source_table = authorizations_source.build_source_table(
            {"payments": payments}
        )
        authorizations_source.summarize_source_table(
            source_table, payments
        ).write_to_log(logger)
    """

    @property
    def source_name(self) -> str:
        """The inbox folder `gateway_authorizations`, also the file prefix."""
        return "gateway_authorizations"

    @property
    def columns(self) -> StructType:
        """The SRC-1.1 columns, in the spec's order."""
        return AUTHORIZATION_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """Each authorization is once in a file: a resent copy lands in a later one."""
        return (AUTHORIZATION_ID_COLUMN,)

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the payments, with their paths."""
        return ("payments",)

    def summarize_source_table(
        self, source_table: DataFrame, payments: DataFrame
    ) -> CountReport:
        """Count the source table's rows, resent copies and late files.

        It runs two Spark jobs: call it on the saved source table and payments.

        Args:
            source_table: The table `build_source_table` returned.
            payments: The payments it was built from.

        Returns:
            The "gateway authorizations source report": the original rows,
            exact against the payments whose file arrives by `end_date`; the
            resent copies, against `GATEWAY_RESEND_SHARE` of the originals; the
            late files, against `GATEWAY_LATE_FILE_SHARE` of the files; and
            SRC-V.1's volume as an information line, since it only holds on the
            spec's window.

        The expected rows are the payments the arrival policy keeps, so the
        window rule lives in the policy alone. A copy always arrives after its
        original, so each authorization's earliest row is the original.

        The late files are counted among the files arriving by `end_date`: a
        file of the window's last 48 hours whose late arrival falls after it is
        dropped, so it is counted neither as late nor as a file. Over the spec's
        24 months this is negligible; on a short window the count is a little low.

        Raises:
            KeyError: If `source_table` or `payments` lacks a column of
                `columns`, or `source_table` lacks `arrival_ts`.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's original rows differ from the
                payments whose file arrives by `end_date`.
        """
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType)
        selected_payments = self._select_source_table({"payments": payments})
        expected_row_count = self.arrival_policy.assign_arrival(selected_payments).count()
        source_counts = self._count_source_table(source_table)
        rows_check = build_exact_count_check(
            "rows", source_counts.original_count, expected_row_count
        )
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        resent_check = build_share_count_check(
            "resent duplicates",
            source_counts.row_count - source_counts.original_count,
            source_counts.original_count,
            GATEWAY_RESEND_SHARE,
        )
        late_files_check = build_share_count_check(
            "late files",
            source_counts.late_file_count,
            source_counts.file_count,
            GATEWAY_LATE_FILE_SHARE,
        )
        return CountReport(
            title="gateway authorizations source report",
            info_lines=(
                f"rows over the history: {source_counts.row_count:,} "
                f"(SRC-V.1 about {SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
            ),
            count_checks=(rows_check, resent_check, late_files_check),
        )

    def _count_source_table(self, source_table: DataFrame) -> Row:
        """Count the rows, originals, files and late files of the source table.

        A file is an on-time arrival hour of the originals; it is late if its
        originals arrived at another time.

        Args:
            source_table: The table `build_source_table` returned.

        Returns:
            One row with `row_count`, `original_count`, `file_count` and
            `late_file_count`, each 0 for an empty table.
        """
        originals = source_table.groupBy(AUTHORIZATION_ID_COLUMN).agg(
            F.min(ARRIVAL_COLUMN).alias("original_arrival"),
            F.min("event_ts").alias("event_ts"),
            F.count(F.lit(1)).alias("row_count"),
        )
        on_time_arrival = self.arrival_policy.get_file_time(F.col("event_ts"))
        is_late = F.col("original_arrival") != on_time_arrival
        return originals.agg(
            F.coalesce(F.sum("row_count"), F.lit(0)).alias("row_count"),
            F.count(F.lit(1)).alias("original_count"),
            F.count_distinct(on_time_arrival).alias("file_count"),
            F.count_distinct(F.when(is_late, on_time_arrival)).alias("late_file_count"),
        ).collect()[0]

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Select the SRC-1.1 columns of every payment, approved or declined.

        Args:
            generator_tables: Holds `payments`.

        Returns:
            One row per payment, with the columns of `columns`.

        Raises:
            KeyError: If the payments lack a column of `columns`.
            TypeError: If one of those columns has another type.
        """
        payments = generator_tables["payments"]
        self._check_column_types(payments)
        return payments.select(*self.columns.fieldNames())
