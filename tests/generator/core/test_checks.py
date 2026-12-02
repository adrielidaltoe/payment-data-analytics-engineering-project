import pytest
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.core.checks import check_order_columns, check_utc_session


def build_table(spark: SparkSession) -> DataFrame:
    """Build a one-row table with the columns `row_key` and `event_ts`."""
    return spark.createDataFrame([("a", "2026-08-14")], "row_key string, event_ts string")


class TestCheckUtcSession:
    """Tests of check_utc_session."""

    @pytest.mark.parametrize("time_zone", ["UTC", "Etc/UTC"])
    def test_check_utc_session_utc_names_pass(
        self, spark: SparkSession, time_zone: str
    ) -> None:
        spark.conf.set("spark.sql.session.timeZone", time_zone)
        try:
            check_utc_session(spark)
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")

    def test_check_utc_session_other_time_zone_raises_error(
        self, spark: SparkSession
    ) -> None:
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        try:
            with pytest.raises(
                ValueError,
                match="the Spark session time zone must be UTC, got 'America/Sao_Paulo'",
            ):
                check_utc_session(spark)
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")


class TestCheckOrderColumns:
    """Tests of check_order_columns."""

    def test_check_order_columns_columns_in_table_pass(self, spark: SparkSession) -> None:
        check_order_columns(build_table(spark), ["event_ts", "row_key"])

    def test_check_order_columns_empty_list_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(
            ValueError, match=r"order_columns must name at least one column, got \[\]"
        ):
            check_order_columns(build_table(spark), [])

    def test_check_order_columns_missing_column_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(
            KeyError,
            match=r"order column 'authorized_ts' is not in the table; "
            r"its columns are \['row_key', 'event_ts'\]",
        ):
            check_order_columns(build_table(spark), ["row_key", "authorized_ts"])
