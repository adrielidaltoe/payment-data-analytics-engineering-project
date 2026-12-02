"""Write source files as the spec describes: JSON Lines or CSV, named by arrival hour.

Spark can't write a file with a chosen name: it writes a folder of `part-` files.
`FileWriter.write` therefore has Spark write every file of a call in one job,
one sub-folder per file in a staging folder, then moves each part file to its
final name in its `arrival_date=` folder (SRC-F.2, SRC-F.3). `JsonLinesWriter`
and `CsvWriter` set the format (SRC-C.10, SRC-C.11).
"""

import re
import shutil
from abc import ABC, abstractmethod
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

ARRIVAL_COLUMN = "arrival_ts"
"""Column of each row's UTC arrival time, which picks its file. It is not written."""

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
"""Timestamps in UTC, to the second, with `Z` (SRC-C.5)."""

DATE_FORMAT = "yyyy-MM-dd"

FILE_HOUR_FORMAT = "yyyyMMdd'T'HH"
"""The arrival hour in a file name, as in `gateway_authorizations_20260814T16.json`."""

UTC_TIME_ZONES = ("UTC", "Etc/UTC")
"""Names of UTC accepted for the Spark session's time zone."""

STAGING_FOLDER_PREFIX = "_staging_"
"""Start of the staging folder's name, next to the source folder: `_staging_<source>`."""

_WRITABLE_TYPES: tuple[type[DataType], ...] = (
    StringType,
    DecimalType,
    TimestampType,
    DateType,
    IntegerType,
    LongType,
)
_WRITABLE_TYPE_NAMES = "string, decimal, timestamp, date, int and bigint"

_ARRIVAL_DATE_PARTITION = "writer_arrival_date"
_FILE_NAME_PARTITION = "writer_file_name"
"""Names of the staging sub-folder columns, unlikely to clash with a source's columns."""

_FILE_PREFIX_PATTERN = re.compile(r"[a-z0-9_]+")


class FileWriter(ABC):
    """Writes a table as one file per arrival hour, in `arrival_date=` folders.

    `write` runs the same steps for every format (Template Method): check the
    inputs, turn each value into the text the spec asks for, have Spark write
    the files into a staging folder, then move them to their final names.
    Subclasses give the file extension and how Spark writes the part files.
    """

    @property
    @abstractmethod
    def extension(self) -> str:
        """The file extension, without the dot, such as `json`."""

    @abstractmethod
    def _write_part_files(self, table: DataFrame, staging_folder: Path) -> None:
        """Have Spark write `table` into `staging_folder`, one sub-folder per file.

        Args:
            table: The formatted rows, with the two partition columns.
            staging_folder: The folder Spark writes into; it doesn't exist yet.
        """

    def write(
        self,
        table: DataFrame,
        source_folder: Path,
        file_prefix: str,
        order_columns: list[str],
    ) -> list[Path]:
        """Write the rows of `table` into one file per arrival hour.

        Each row goes to `<source_folder>/arrival_date=<UTC arrival date>/
        <file_prefix>_<YYYYMMDD>T<HH>.<extension>`, from its `arrival_ts`. Inside
        a file, rows are sorted by `order_columns`, so the same rows always give
        the same bytes.

        Args:
            table: The source's columns, in the order they are written, plus
                `arrival_ts`.
            source_folder: The source's folder, such as `.../gateway_authorizations`.
            file_prefix: The start of each file name: lowercase letters, digits
                and `_`.
            order_columns: Columns that together identify each row, in sort order.

        Returns:
            The paths of the files written, sorted; empty if `table` has no rows.

        Raises:
            ValueError: If the session's time zone is not UTC, `file_prefix` is
                invalid, or `order_columns` is empty.
            KeyError: If `arrival_ts` or an order column is not in the table.
            TypeError: If `arrival_ts` is not a timestamp, or a column has a type
                the writers don't take.
            FileExistsError: If a file to write already exists.

        The Spark job stops if a row has a null `arrival_ts`, a timestamp with a
        fraction of a second, or the same order values as another row of its
        file.
        """
        _check_session_time_zone(table)
        _check_file_prefix(file_prefix)
        _check_columns(table, order_columns)
        file_rows = self._add_file_columns(table, file_prefix)
        checked_rows = _check_rows(file_rows, table.columns, file_prefix, order_columns)
        # Sorted on the original values, before they become text, so a decimal
        # sorts by number and arrival_ts can be an order column.
        sorted_rows = checked_rows.repartition(
            _ARRIVAL_DATE_PARTITION, _FILE_NAME_PARTITION
        ).sortWithinPartitions(
            _ARRIVAL_DATE_PARTITION, _FILE_NAME_PARTITION, *order_columns
        )
        formatted_rows = _format_values(sorted_rows, table)
        # One staging folder per source, so writers running at the same time
        # never share one.
        staging_folder = (
            source_folder.parent / f"{STAGING_FOLDER_PREFIX}{source_folder.name}"
        )
        _remove_staging_folder(staging_folder)
        try:
            self._write_part_files(formatted_rows, staging_folder)
            return _move_part_files(staging_folder, source_folder)
        finally:
            _remove_staging_folder(staging_folder)

    def _add_file_columns(self, table: DataFrame, file_prefix: str) -> DataFrame:
        """Add each row's arrival date and file name, from its `arrival_ts`.

        Args:
            table: The rows to write.
            file_prefix: The start of each file name.

        Returns:
            `table` with the two partition columns.
        """
        arrival = F.col(ARRIVAL_COLUMN)
        return table.withColumn(
            _ARRIVAL_DATE_PARTITION, F.date_format(arrival, DATE_FORMAT)
        ).withColumn(
            _FILE_NAME_PARTITION,
            F.concat(
                F.lit(f"{file_prefix}_"),
                F.date_format(arrival, FILE_HOUR_FORMAT),
                F.lit(f".{self.extension}"),
            ),
        )


class JsonLinesWriter(FileWriter):
    """Writes JSON Lines files: one object per line, nulls kept as `null` (SRC-C.10)."""

    @property
    def extension(self) -> str:
        """The file extension: `json`."""
        return "json"

    def _write_part_files(self, table: DataFrame, staging_folder: Path) -> None:
        """Have Spark write JSON Lines, keeping null values as `null`.

        Args:
            table: The formatted rows, with the two partition columns.
            staging_folder: The folder Spark writes into.
        """
        (
            table.write.partitionBy(_ARRIVAL_DATE_PARTITION, _FILE_NAME_PARTITION)
            .option("ignoreNullFields", "false")
            .option("maxRecordsPerFile", 0)
            .mode("errorifexists")
            .json(str(staging_folder))
        )


class CsvWriter(FileWriter):
    """Writes CSV files: header row, commas, empty field for null (SRC-C.11)."""

    @property
    def extension(self) -> str:
        """The file extension: `csv`."""
        return "csv"

    def _write_part_files(self, table: DataFrame, staging_folder: Path) -> None:
        """Have Spark write CSV with a header, doubling quotes inside values.

        Args:
            table: The formatted rows, with the two partition columns.
            staging_folder: The folder Spark writes into.
        """
        (
            table.write.partitionBy(_ARRIVAL_DATE_PARTITION, _FILE_NAME_PARTITION)
            .option("header", "true")
            .option("escape", '"')
            # Spark trims spaces around text when writing CSV unless told not to.
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
            .option("maxRecordsPerFile", 0)
            .mode("errorifexists")
            .csv(str(staging_folder))
        )


def _check_session_time_zone(table: DataFrame) -> None:
    """Check that the Spark session runs in UTC, so timestamps are written in UTC.

    Args:
        table: A table of the session.

    Raises:
        ValueError: If the session's time zone is not UTC.
    """
    session_time_zone = table.sparkSession.conf.get("spark.sql.session.timeZone")
    if session_time_zone not in UTC_TIME_ZONES:
        raise ValueError(
            f"the Spark session time zone must be UTC, got {session_time_zone!r}"
        )


def _check_file_prefix(file_prefix: str) -> None:
    """Check that a file prefix holds only lowercase letters, digits and `_`.

    Args:
        file_prefix: The start of each file name.

    Raises:
        ValueError: If the prefix is empty or has other characters.
    """
    if not isinstance(file_prefix, str) or not _FILE_PREFIX_PATTERN.fullmatch(
        file_prefix
    ):
        raise ValueError(
            f"file_prefix must be lowercase letters, digits and _, got {file_prefix!r}"
        )


def _check_columns(table: DataFrame, order_columns: list[str]) -> None:
    """Check the table's arrival column, column types and order columns.

    Args:
        table: The rows to write.
        order_columns: The columns that order the rows of a file.

    Raises:
        KeyError: If `arrival_ts` or an order column is not in the table.
        TypeError: If `arrival_ts` is not a timestamp, or a column has a type
            the writers don't take.
        ValueError: If `order_columns` is empty.
    """
    column_types = {field.name: field.dataType for field in table.schema.fields}
    if ARRIVAL_COLUMN not in column_types:
        raise KeyError(
            f"the table has no {ARRIVAL_COLUMN} column; its columns are {table.columns}"
        )
    if not isinstance(column_types[ARRIVAL_COLUMN], TimestampType):
        raise TypeError(
            f"{ARRIVAL_COLUMN} must be a timestamp, "
            f"got {column_types[ARRIVAL_COLUMN].simpleString()}"
        )
    for column_name, column_type in column_types.items():
        if not isinstance(column_type, _WRITABLE_TYPES):
            raise TypeError(
                f"column {column_name!r} has type {column_type.simpleString()}; "
                f"the writers take {_WRITABLE_TYPE_NAMES}"
            )
    if not order_columns:
        raise ValueError(
            f"order_columns must name at least one column, got {order_columns}"
        )
    for column_name in order_columns:
        if column_name not in column_types:
            raise KeyError(
                f"order column {column_name!r} is not in the table; "
                f"its columns are {table.columns}"
            )


def _check_rows(
    table: DataFrame,
    source_columns: list[str],
    file_prefix: str,
    order_columns: list[str],
) -> DataFrame:
    """Add the checks Spark runs on each row: arrival, whole seconds, unique order.

    Args:
        table: The rows, with the two partition columns.
        source_columns: The table's own columns, including `arrival_ts`.
        file_prefix: The start of each file name, for the messages.
        order_columns: The columns that order the rows of a file.

    Returns:
        `table`, whose file name column stops the job when a check fails. That
        column is always written, so Spark can't skip the checks.
    """
    timestamp_columns = [
        field.name
        for field in table.schema.fields
        if field.name in source_columns and isinstance(field.dataType, TimestampType)
    ]
    window = Window.partitionBy(_ARRIVAL_DATE_PARTITION, _FILE_NAME_PARTITION).orderBy(
        *order_columns
    )
    order_values = F.struct(*order_columns)
    checked_file_name = F.when(
        F.col(ARRIVAL_COLUMN).isNull(),
        F.raise_error(F.lit(f"{ARRIVAL_COLUMN} is null for a row of {file_prefix}")),
    ).when(
        order_values.eqNullSafe(F.lag(order_values).over(window)),
        F.raise_error(
            F.concat(
                F.lit(f"order columns {order_columns} don't identify each row of "),
                F.col(_FILE_NAME_PARTITION),
            )
        ),
    )
    for column_name in timestamp_columns:
        timestamp = F.col(column_name)
        checked_file_name = checked_file_name.when(
            timestamp != F.date_trunc("second", timestamp),
            F.raise_error(
                F.concat(
                    F.lit(f"{column_name} has a fraction of a second: "),
                    timestamp.cast("string"),
                )
            ),
        )
    return table.withColumn(
        _FILE_NAME_PARTITION, checked_file_name.otherwise(F.col(_FILE_NAME_PARTITION))
    )


def _format_values(table: DataFrame, source_table: DataFrame) -> DataFrame:
    """Turn each source column into the text the spec writes, and drop `arrival_ts`.

    Decimals keep their decimals as text, so JSON writes amounts as strings
    (SRC-C.7); timestamps become UTC text with `Z` (SRC-C.5); dates become
    `yyyy-MM-dd`. Text and whole numbers are kept.

    Args:
        table: The checked rows, with the two partition columns.
        source_table: The table as given, for its column types.

    Returns:
        The source columns (without `arrival_ts`), in order, then the two
        partition columns.
    """
    formatted_columns: list[Column] = []
    for field in source_table.schema.fields:
        if field.name == ARRIVAL_COLUMN:
            continue
        formatted_columns.append(
            _format_column(field.name, field.dataType).alias(field.name)
        )
    return table.select(*formatted_columns, _ARRIVAL_DATE_PARTITION, _FILE_NAME_PARTITION)


def _format_column(column_name: str, column_type: DataType) -> Column:
    """Turn one column into the text, or number, the spec writes.

    Args:
        column_name: The column's name.
        column_type: The column's type, one the writers take.

    Returns:
        A column expression.
    """
    column = F.col(column_name)
    if isinstance(column_type, DecimalType):
        return column.cast("string")
    if isinstance(column_type, TimestampType):
        return F.date_format(column, TIMESTAMP_FORMAT)
    if isinstance(column_type, DateType):
        return F.date_format(column, DATE_FORMAT)
    return column


def _move_part_files(staging_folder: Path, source_folder: Path) -> list[Path]:
    """Move each part file from the staging folder to its final name and folder.

    Every target is checked before anything is moved, so a clash leaves no
    file half moved.

    Args:
        staging_folder: The folder Spark wrote, one sub-folder per file.
        source_folder: The source's folder.

    Returns:
        The paths of the files written, sorted.

    Raises:
        FileExistsError: If a target file already exists.
        ValueError: If a file's sub-folder doesn't hold exactly one part file.
    """
    moves: list[tuple[Path, Path]] = []
    for file_folder in sorted(staging_folder.glob(f"{_ARRIVAL_DATE_PARTITION}=*/*=*")):
        arrival_date = file_folder.parent.name.split("=", 1)[1]
        file_name = file_folder.name.split("=", 1)[1]
        part_files = sorted(file_folder.glob("part-*"))
        if len(part_files) != 1:
            raise ValueError(
                f"{file_folder} must hold exactly one part file, got {len(part_files)}"
            )
        moves.append(
            (part_files[0], source_folder / f"arrival_date={arrival_date}" / file_name)
        )
    for _, target_file in moves:
        if target_file.exists():
            raise FileExistsError(f"{target_file} already exists")
    for part_file, target_file in moves:
        target_file.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(part_file, target_file)
    return sorted(target_file for _, target_file in moves)


def _remove_staging_folder(staging_folder: Path) -> None:
    """Delete a staging folder if it exists: before a write, and after it.

    Before a write, a staging folder can only be left by a failed run; it is
    this writer's scratch space, so it is deleted.

    Args:
        staging_folder: The folder Spark writes into.
    """
    if staging_folder.exists():
        shutil.rmtree(staging_folder)
