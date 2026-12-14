"""Input checks shared by several parts of the generator.

Each check raises a specific error naming the wrong value, so a caller fails
fast with the same message wherever the check runs.
"""

import re
from collections.abc import Mapping
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DataType

UTC_TIME_ZONES = ("UTC", "Etc/UTC")
"""Names of UTC accepted for the Spark session's time zone."""

_LOWERCASE_NAME_PATTERN = re.compile(r"[a-z0-9_]+")


def check_utc_session(spark: SparkSession) -> None:
    """Check that the Spark session runs in UTC.

    Spark reads and writes timestamps without a zone in the session's time
    zone, so any other zone would shift every conversion (SRC-C.5).

    Args:
        spark: The Spark session to check.

    Raises:
        ValueError: If the session's time zone is not UTC.
    """
    session_time_zone = spark.conf.get("spark.sql.session.timeZone")
    if session_time_zone not in UTC_TIME_ZONES:
        raise ValueError(
            f"the Spark session time zone must be UTC, got {session_time_zone!r}"
        )


def check_order_columns(table: DataFrame, order_columns: list[str]) -> None:
    """Check that order columns are given and are all in the table.

    Args:
        table: The table the columns sort.
        order_columns: The columns to sort it by.

    Raises:
        ValueError: If `order_columns` is empty.
        KeyError: If an order column is not in the table.
    """
    if not order_columns:
        raise ValueError(
            f"order_columns must name at least one column, got {order_columns}"
        )
    for column_name in order_columns:
        if column_name not in table.columns:
            raise KeyError(
                f"order column {column_name!r} is not in the table; "
                f"its columns are {table.columns}"
            )


def check_column_type(
    table: DataFrame, column_name: str, expected_type: type[DataType] | DataType
) -> None:
    """Check that a column is in the table and has the expected type.

    Args:
        table: The table that must hold the column.
        column_name: The column's name, such as `arrival_ts`.
        expected_type: The column's Spark type. A type class, such as
            `DecimalType`, accepts any of its forms (any precision); a full
            type, such as `DecimalType(18, 2)`, must match exactly.

    Raises:
        KeyError: If the column is not in the table.
        TypeError: If the column has another type.
    """
    column_types = {field.name: field.dataType for field in table.schema.fields}
    if column_name not in column_types:
        raise KeyError(
            f"the table has no {column_name} column; its columns are {table.columns}"
        )
    column_type = column_types[column_name]
    if isinstance(expected_type, DataType):
        if column_type != expected_type:
            raise TypeError(
                f"{column_name} must be a {expected_type.simpleString()}, "
                f"got {column_type.simpleString()}"
            )
        return
    if not isinstance(column_type, expected_type):
        raise TypeError(
            f"{column_name} must be a {expected_type.typeName()}, "
            f"got {column_type.simpleString()}"
        )


def check_column_types(table: DataFrame, column_types: Mapping[str, DataType]) -> None:
    """Check that a table has each of the columns, with its type.

    Args:
        table: The table that must hold the columns.
        column_types: The columns, with their Spark types, as `check_column_type`
            takes them.

    Raises:
        KeyError: If a column is not in the table.
        TypeError: If a column has another type.
    """
    for column_name, column_type in column_types.items():
        check_column_type(table, column_name, column_type)


def check_date(value: object, setting_name: str) -> None:
    """Check that a value is a date, and not a `datetime`.

    Args:
        value: The value to check.
        setting_name: The setting it comes from, for the message, such as
            `start_date`.

    Raises:
        TypeError: If the value is not a `date`; a `datetime` is rejected too.
    """
    if not isinstance(value, date) or isinstance(value, datetime):
        raise TypeError(
            f"{setting_name} must be a date, got {value!r} of type {type(value).__name__}"
        )


def check_date_order(
    first_date: date, last_date: date, first_name: str, last_name: str
) -> None:
    """Check that a period's first date is not after its last; they may be equal.

    Args:
        first_date: The period's first date.
        last_date: The period's last date.
        first_name: The first date's setting, for the message, such as `start_date`.
        last_name: The last date's setting, for the message, such as `end_date`.

    Raises:
        ValueError: If `first_date` is after `last_date`.
    """
    if first_date > last_date:
        raise ValueError(f"{first_name} {first_date} is after {last_name} {last_date}")


def check_share(value: float, setting_name: str) -> None:
    """Check that a share is a number from 0 to 1.

    Args:
        value: The share to check, such as a late or resend share.
        setting_name: The setting it comes from, for the message, such as
            `late_share`.

    Raises:
        TypeError: If the share is not a number; `True` and `False` are
            rejected too.
        ValueError: If the share is not from 0 to 1, or is NaN.
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError(f"{setting_name} must be a number, got {value!r}")
    # Written so NaN, which fails every comparison, fails the check.
    if not 0 <= value <= 1:
        raise ValueError(f"{setting_name} must be from 0 to 1, got {value}")


def check_lowercase_name(name: str, setting_name: str) -> None:
    """Check that a name holds only lowercase letters, digits and `_`.

    Such names are safe in file names and random-value salts.

    Args:
        name: The name to check, such as a file prefix or a source name.
        setting_name: What the name is, for the message, such as `file_prefix`.

    Raises:
        ValueError: If the name is not text, is empty or has other characters.
    """
    if not isinstance(name, str) or not _LOWERCASE_NAME_PATTERN.fullmatch(name):
        raise ValueError(
            f"{setting_name} must be lowercase letters, digits and _, got {name!r}"
        )
