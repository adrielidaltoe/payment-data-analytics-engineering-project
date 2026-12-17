"""What the payment gateway's sources share: their rows, columns and report.

The gateway sends one source per event type: authorizations, captures, voids
and refunds (SRC-F.1). Each reads the business rules' table of its events,
keeps the rows that hold one, renames a few columns to the file's names, and
reports the same counts: the original rows, the resent copies and the late
files. `GatewaySource` does all of this once; each gateway source only says
which columns it writes, where they come from, and its ID and volume.
"""

from abc import abstractmethod
from collections.abc import Mapping, Sequence
from typing import ClassVar

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Row
from pyspark.sql.types import DataType, StructField, StructType, TimestampType

from corvella.generator.arrival_policy import ArrivalPolicy
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
)
from corvella.generator.core.checks import check_column_type, check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.data_traps import DataQualityTrap
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.writers import ARRIVAL_COLUMN, FileWriter

EVENT_TIME_COLUMN = "event_ts"
"""The file column of each gateway event's time, which sets its hourly file."""

_NO_EVENT_TIME_SECONDS = 0
"""The event time (1970-01-01 UTC) given to input rows without an event.

`_select_source_table` drops those rows, but Spark merges that filter with the
arrival policy's and may compute the arrival first, so a row's time must not be
null where its ID is null. No such row reaches the files.
"""


class GatewaySource(SourceGenerator):
    """Writes one gateway source's files from the table of its events.

    Subclasses set `SOURCE_NAME` and `ID_COLUMN`, and give `input_columns`
    and `spec_run_volume_rows`. The factory reads the two class constants to
    build the arrival policy and the trap before the source exists. The input
    table is the payments; a source that reads another table, such as the
    refunds, overrides `input_entities` and `input_column_types`.

    Example:
        captures_source = factory.create("gateway_captures")
        source_table = captures_source.build_source_table({"payments": payments})
        captures_source.summarize_source_table(source_table, payments).write_to_log(
            logger
        )
    """

    SOURCE_NAME: ClassVar[str]
    """The source's inbox folder, such as `gateway_captures`."""

    ID_COLUMN: ClassVar[str]
    """The file column that identifies each event; a resent copy keeps it."""

    def __init__(
        self,
        arrival_policy: ArrivalPolicy,
        traps: Sequence[DataQualityTrap],
        writer: FileWriter,
    ) -> None:
        """Create the source with its delivery parts, and check its column mapping.

        Args:
            arrival_policy: Adds each row's `arrival_ts` from the hourly schedule.
            traps: The data quality traps, run in order; may be empty.
            writer: Writes the JSON Lines files.

        Raises:
            TypeError: If the class doesn't set `SOURCE_NAME` or `ID_COLUMN`.
            ValueError: If `SOURCE_NAME` is not lowercase letters, digits and `_`.
            KeyError: If `input_columns` reads a column the input table
                doesn't have, or `ID_COLUMN` or `event_ts` is not one of its
                file columns.
        """
        for constant_name in ("SOURCE_NAME", "ID_COLUMN"):
            if not hasattr(type(self), constant_name):
                raise TypeError(
                    f"{type(self).__name__} doesn't set the class constant "
                    f"{constant_name}, which every gateway source needs"
                )
        super().__init__(arrival_policy, traps, writer)
        input_entity = self.input_entities[0]
        for file_column, input_column in self.input_columns.items():
            if input_column not in self.input_column_types:
                raise KeyError(
                    f"{self.source_name} maps {file_column} to {input_column}, "
                    f"which is not a {input_entity} column"
                )
        if self.id_column not in self.input_columns:
            raise KeyError(
                f"{self.source_name}'s ID column {self.id_column} is not one of its "
                f"columns {list(self.input_columns)}"
            )
        if EVENT_TIME_COLUMN not in self.input_columns:
            raise KeyError(
                f"{self.source_name} has no {EVENT_TIME_COLUMN} column, which sets "
                f"its hourly file; its columns are {list(self.input_columns)}"
            )

    @property
    def source_name(self) -> str:
        """The source's inbox folder, also the file prefix: `SOURCE_NAME`."""
        return self.SOURCE_NAME

    @property
    def id_column(self) -> str:
        """The file column that identifies each event: `ID_COLUMN`."""
        return self.ID_COLUMN

    @property
    @abstractmethod
    def input_columns(self) -> Mapping[str, str]:
        """Each file column, in the spec's order, with the input column it comes from.

        Such as `{"capture_id": "capture_id", "event_ts": "capture_ts", …}`.
        """

    @property
    @abstractmethod
    def spec_run_volume_rows(self) -> int:
        """SRC-V.1's volume of the source on the spec's 24-month run, in rows."""

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The one table the source reads: by default the payments, with their paths."""
        return ("payments",)

    @property
    def input_column_types(self) -> Mapping[str, DataType]:
        """The input table's columns with their types: by default the payments'."""
        return PAYMENT_PATH_COLUMN_TYPES

    @property
    def columns(self) -> StructType:
        """The file columns, in order, each with its input column's type."""
        return StructType(
            [
                StructField(file_column, self.input_column_types[input_column])
                for file_column, input_column in self.input_columns.items()
            ]
        )

    @property
    def order_columns(self) -> tuple[str, ...]:
        """Each event is once in a file: a resent copy lands in a later one."""
        return (self.id_column,)

    def summarize_source_table(
        self, source_table: DataFrame, input_table: DataFrame
    ) -> CountReport:
        """Count the source table's rows, resent copies and late files.

        It runs two Spark jobs: call it on the saved source table and input table.

        Args:
            source_table: The table `build_source_table` returned.
            input_table: The table it was built from, such as the payments.

        Returns:
            The "<source name> source report", such as "gateway captures source
            report": the original rows, exact against the events whose file
            arrives by `end_date`; the resent copies, against
            `GATEWAY_RESEND_SHARE` of the originals; the late files, against
            `GATEWAY_LATE_FILE_SHARE` of the files; and SRC-V.1's volume as an
            information line, since it only holds on the spec's window.

        The expected rows are the events the arrival policy keeps, so the
        window rule lives in the policy alone. A copy always arrives after its
        original, so each event's earliest row is the original.

        The late files are counted among the files arriving by `end_date`: a
        file of the window's last 48 hours whose late arrival falls after it is
        dropped, so it is counted neither as late nor as a file. Over the spec's
        24 months this is negligible; on a short window the count is a little low.

        Raises:
            KeyError: If `source_table` or `input_table` lacks a column the
                source reads, or `source_table` lacks `arrival_ts`.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's original rows differ from the
                events whose file arrives by `end_date`.
        """
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType)
        input_entity = self.input_entities[0]
        selected_events = self._select_source_table({input_entity: input_table})
        expected_row_count = self.arrival_policy.assign_arrival(selected_events).count()
        source_counts = self._count_source_table(source_table)
        rows_check = build_exact_count_check(
            "rows", source_counts.original_count, expected_row_count
        )
        check_count_matches(
            rows_check,
            "source table",
            f"rows were lost or added between the {input_entity} and the files",
        )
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
            title=f"{self.source_name.replace('_', ' ')} source report",
            info_lines=(
                f"rows over the history: {source_counts.row_count:,} "
                f"(SRC-V.1 about {self.spec_run_volume_rows:,} on the spec's window)",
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
        originals = source_table.groupBy(self.id_column).agg(
            F.min(ARRIVAL_COLUMN).alias("original_arrival"),
            F.min(EVENT_TIME_COLUMN).alias(EVENT_TIME_COLUMN),
            F.count(F.lit(1)).alias("row_count"),
        )
        on_time_arrival = self.arrival_policy.get_file_time(F.col(EVENT_TIME_COLUMN))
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
        """Select the rows that hold an event, with the file's column names.

        Args:
            generator_tables: Holds the input table, such as `payments`.

        Returns:
            One row per input row whose ID column is not null, with the columns
            of `columns`, renamed from the input's.

        The Spark job stops if a row with an ID has a null event time.

        Raises:
            KeyError: If the input table lacks a column the source reads.
            TypeError: If one of those columns has another type.
        """
        input_table = generator_tables[self.input_entities[0]]
        check_column_types(
            input_table,
            {
                input_column: self.input_column_types[input_column]
                for input_column in self.input_columns.values()
            },
        )
        has_event = F.col(self.input_columns[self.id_column]).isNotNull()
        return input_table.where(has_event).select(
            *[
                self._select_file_column(file_column, input_column, has_event)
                for file_column, input_column in self.input_columns.items()
            ]
        )

    @staticmethod
    def _select_file_column(
        file_column: str, input_column: str, has_event: Column
    ) -> Column:
        """Read one file column from its input column.

        Spark does not keep the order of the filters (it may compute a row's
        arrival before dropping the row for its null ID), so the event time of
        a row without an event is a fixed placeholder instead of null. A row
        with an event keeps its own time, so a null time still stops the job.

        Args:
            file_column: The column's name in the files.
            input_column: The input column it is read from.
            has_event: True for the input rows that hold an event.

        Returns:
            The input column, named as in the files.
        """
        input_value = F.col(input_column)
        if file_column != EVENT_TIME_COLUMN:
            return input_value.alias(file_column)
        no_event_time = F.timestamp_seconds(F.lit(_NO_EVENT_TIME_SECONDS))
        return F.when(has_event, input_value).otherwise(no_event_time).alias(file_column)
