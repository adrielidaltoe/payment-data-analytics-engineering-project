"""The delivery steps every source runs, in a fixed order.

Each source writes some of the generator's tables as files, on its own
schedule. `SourceGenerator` runs the same four steps for every source (Template
Method): select the source's columns, add each row's arrival time, add the
data quality traps, then write the files of one arrival period. A subclass only
says which columns it writes and how it picks them from the tables.
"""

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, TimestampType

from corvella.generator.arrival_policy import ArrivalPolicy
from corvella.generator.core.checks import (
    check_column_type,
    check_date,
    check_date_order,
    check_lowercase_name,
)
from corvella.generator.core.count_report import CountReport
from corvella.generator.data_traps import DataQualityTrap
from corvella.generator.writers import ARRIVAL_COLUMN, FileWriter


class SourceGenerator(ABC):
    """Writes one source's files from the generator's tables.

    The work is split in two calls, so the source table of the whole history is
    built once and written one arrival month at a time:

    - `build_source_table` selects the source's table from the generator's
      tables, adds `arrival_ts` and applies the traps.
    - `write_files` writes the rows of that table arriving in a period.

    Subclasses give `source_name`, `columns`, `order_columns`,
    `input_entities`, `_select_source_table` and `summarize_source_table`, and
    may change `file_prefix`.

    Example:
        generator = factory.create("gateway_authorizations")
        source_table = generator.build_source_table({"payments": payments})
        written = generator.write_files(
            source_table, output_folder, date(2026, 8, 1), date(2026, 8, 31)
        )
    """

    def __init__(
        self,
        arrival_policy: ArrivalPolicy,
        traps: Sequence[DataQualityTrap],
        writer: FileWriter,
    ) -> None:
        """Create the generator of one source with its delivery parts.

        Args:
            arrival_policy: Adds each row's `arrival_ts` from the source's schedule.
            traps: The data quality traps, run in order; may be empty.
            writer: Writes the files in the source's format.

        Raises:
            ValueError: If the subclass's `source_name` or `file_prefix` is not
                lowercase letters, digits and `_`.
        """
        check_lowercase_name(self.source_name, "source_name")
        check_lowercase_name(self.file_prefix, "file_prefix")
        self._arrival_policy = arrival_policy
        self._traps = tuple(traps)
        self._writer = writer

    @property
    @abstractmethod
    def source_name(self) -> str:
        """The source's inbox folder, also its name in salts and messages."""

    @property
    def file_prefix(self) -> str:
        """The start of each file name; the source name unless a source changes it."""
        return self.source_name

    @property
    @abstractmethod
    def columns(self) -> StructType:
        """The columns of each file, left to right, with their Spark types.

        These are the spec's Columns table for the source.
        """

    @property
    @abstractmethod
    def order_columns(self) -> tuple[str, ...]:
        """The columns that sort the rows inside each file, top to bottom.

        Spark returns rows in no fixed order, so the writer sorts each file by
        these columns to write the same bytes on every run (SRC-C.4). Together
        they must identify each row of a file, such as `("authorization_id",)`:
        the writer stops if two rows of a file have the same values.
        """

    @property
    @abstractmethod
    def input_entities(self) -> tuple[str, ...]:
        """The names of the generator tables the source reads, such as `("payments",)`."""

    @abstractmethod
    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Select the source's table from the generator's tables.

        The generator's tables hold everything the business rules made, such
        as every payment with hidden facts. The source's table keeps only what
        the source sends: the rows it reports (e.g., gateway voids: only the voided
        payments) and the columns of its files.

        Args:
            generator_tables: The generator's tables, by entity; holds every
                entity of `input_entities`.

        Returns:
            The source's table, with every column of `columns` and no
            `arrival_ts` yet. It may hold extra columns the arrival policy
            reads, such as merchants' `extract_date`; they are not written.
        """

    @abstractmethod
    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
        """Count the source table's rows against the tables it was built from.

        The run calls every source's report the same way, so each source reads
        its own inputs from `generator_tables`.

        Args:
            source_table: The table `build_source_table` returned, saved.
            generator_tables: The generator's tables, by entity; holds every
                entity of `input_entities`.

        Returns:
            The source's report. Its rows are exact: a row lost or added stops
            the run.

        Raises:
            KeyError: If an input table or a column is missing.
            TypeError: If a column has another type.
            ValueError: If the source table's rows are not the ones expected.
        """

    @property
    def arrival_policy(self) -> ArrivalPolicy:
        """The policy that adds each row's `arrival_ts`."""
        return self._arrival_policy

    @property
    def traps(self) -> tuple[DataQualityTrap, ...]:
        """The data quality traps, in the order they run."""
        return self._traps

    @property
    def writer(self) -> FileWriter:
        """The writer of the source's files."""
        return self._writer

    @property
    def written_columns(self) -> list[str]:
        """The names of `columns`, in order, followed by `arrival_ts`."""
        return [field.name for field in self.columns.fields] + [ARRIVAL_COLUMN]

    def build_source_table(self, generator_tables: Mapping[str, DataFrame]) -> DataFrame:
        """Build the source's table for the whole history (steps 1 to 3).

        1. Select: selects the source's table from the generator's tables, and
           checks each column of `columns` is there with its type.
        2. Arrival: the arrival policy adds each row's `arrival_ts`.
        3. Traps: each trap adds its defect, in order.

        Spark computes nothing yet: the table is computed when it is written.

        Args:
            generator_tables: The generator's tables, by entity name, such as
                `{"payments": payments}`. It must hold every entity of
                `input_entities`; the orchestrator reads them from storage.

        Returns:
            The source's table with traps: the columns of `columns`, in order,
            then `arrival_ts`; the extra columns of the selected table are dropped.

        Raises:
            KeyError: If `generator_tables` lacks an entity of
                `input_entities`, or the selected table lacks a column of `columns`.
            TypeError: If a column of the selected table has another type than
                in `columns`.
            ValueError: If a trap changes the columns.

        The arrival policy and the traps raise their own errors too.
        """
        self._check_input_tables(generator_tables)
        source_table = self._select_source_table(generator_tables)
        self._check_column_types(source_table)
        source_table_with_arrival_ts = self._arrival_policy.assign_arrival(source_table)
        source_table_with_traps = self._apply_traps(source_table_with_arrival_ts)
        return source_table_with_traps.select(*self.written_columns)

    def write_files(
        self,
        source_table: DataFrame,
        output_folder: Path,
        first_arrival_date: date,
        last_arrival_date: date,
    ) -> list[Path]:
        """Write the files of the rows arriving in a period (step 4).

        Keeps the rows whose `arrival_ts` falls on a UTC date from
        `first_arrival_date` to `last_arrival_date`, and writes them into
        `<output_folder>/<source_name>/`, one file per arrival hour.

        Args:
            source_table: The table from `build_source_table`, or the same table
                read back from storage; extra columns are dropped.
            output_folder: The folder holding every source's folder.
            first_arrival_date: The period's first UTC arrival date.
            last_arrival_date: The period's last UTC arrival date; may equal
                the first.

        Returns:
            The paths of the files written, sorted; empty if no row arrives in
            the period.

        Raises:
            TypeError: If a date is not a `date`, or a column of `source_table`
                has another type than in `columns`, or `arrival_ts` is not a
                timestamp.
            ValueError: If `first_arrival_date` is after `last_arrival_date`.
            KeyError: If `source_table` lacks a column of `columns` or `arrival_ts`.

        The writer raises its own errors too, such as a file already there.
        """
        check_date(first_arrival_date, "first_arrival_date")
        check_date(last_arrival_date, "last_arrival_date")
        check_date_order(
            first_arrival_date,
            last_arrival_date,
            "first_arrival_date",
            "last_arrival_date",
        )
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType)
        arrival_date = F.to_date(F.col(ARRIVAL_COLUMN))
        source_table_in_period = source_table.where(
            arrival_date.between(F.lit(first_arrival_date), F.lit(last_arrival_date))
        ).select(*self.written_columns)
        return self._writer.write(
            source_table_in_period,
            output_folder / self.source_name,
            self.file_prefix,
            self.order_columns,
        )

    def _check_input_tables(self, generator_tables: Mapping[str, DataFrame]) -> None:
        """Check the generator's tables hold every entity the source reads.

        Args:
            generator_tables: The generator's tables, by entity name.

        Raises:
            KeyError: If an entity of `input_entities` is missing.
        """
        missing_entities = [
            entity for entity in self.input_entities if entity not in generator_tables
        ]
        if missing_entities:
            raise KeyError(
                f"{self.source_name} needs the tables {list(self.input_entities)}, "
                f"missing {missing_entities}; got {sorted(generator_tables)}"
            )

    def _check_column_types(self, table: DataFrame) -> None:
        """Check the table has every column of `columns`, each with its full type.

        Args:
            table: The source's rows.

        Raises:
            KeyError: If a column is not in the table.
            TypeError: If a column has another type, such as `decimal(10,2)`
                instead of `decimal(18,2)`.
        """
        for field in self.columns.fields:
            check_column_type(table, field.name, field.dataType)

    def _apply_traps(self, source_table_with_arrival_ts: DataFrame) -> DataFrame:
        """Run each trap on the table, in order, and check none changes the columns.

        The columns are compared by name and type, so a trap that recasts a
        column is caught here, naming the trap. Nullability is not compared.

        Args:
            source_table_with_arrival_ts: The source's table, with each row's
                `arrival_ts`.

        Returns:
            The source's table with every trap's defects added.

        Raises:
            ValueError: If a trap adds, removes, renames or retypes a column.
        """
        source_table_with_traps = source_table_with_arrival_ts
        for trap in self._traps:
            columns_before_trap = _list_column_types(source_table_with_traps)
            source_table_with_traps = trap.apply(source_table_with_traps)
            columns_after_trap = _list_column_types(source_table_with_traps)
            if columns_after_trap != columns_before_trap:
                raise ValueError(
                    f"trap {type(trap).__name__} changed the columns of "
                    f"{self.source_name}: {columns_before_trap} became "
                    f"{columns_after_trap}"
                )
        return source_table_with_traps


def _list_column_types(table: DataFrame) -> list[str]:
    """List the table's columns with their types, such as `amount decimal(18,2)`.

    Args:
        table: Any table.

    Returns:
        One `<name> <type>` text per column, in the table's order.
    """
    return [
        f"{field.name} {field.dataType.simpleString()}" for field in table.schema.fields
    ]
