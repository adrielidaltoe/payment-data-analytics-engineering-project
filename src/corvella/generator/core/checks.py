"""Input checks shared by several parts of the generator.

Each check raises a specific error naming the wrong value, so a caller fails
fast with the same message wherever the check runs.
"""

from pyspark.sql import DataFrame, SparkSession

UTC_TIME_ZONES = ("UTC", "Etc/UTC")
"""Names of UTC accepted for the Spark session's time zone."""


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
