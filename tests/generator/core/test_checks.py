import re
from datetime import date, datetime

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import ArrayType, DateType, DecimalType, StringType

from corvella.generator.core.checks import (
    check_column_type,
    check_column_types,
    check_date,
    check_date_order,
    check_lowercase_name,
    check_order_columns,
    check_share,
    check_utc_session,
)


def build_table(spark: SparkSession) -> DataFrame:
    """Build a one-row table with the columns `row_key` and `event_ts`."""
    return spark.createDataFrame([("a", "2026-08-14")], "row_key string, event_ts string")


def build_amount_table(
    spark: SparkSession, amount_type: str = "decimal(18,2)"
) -> DataFrame:
    """Build a one-row table with an `amount` column of the given type."""
    return spark.createDataFrame([("a",)], "row_key string").selectExpr(
        "row_key", f"cast(10.5 as {amount_type}) as amount"
    )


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


class TestCheckColumnType:
    """Tests of check_column_type."""

    def test_check_column_type_expected_type_passes(self, spark: SparkSession) -> None:
        check_column_type(build_table(spark), "event_ts", StringType)

    def test_check_column_type_missing_column_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(
            KeyError,
            match=r"the table has no arrival_ts column; "
            r"its columns are \['row_key', 'event_ts'\]",
        ):
            check_column_type(build_table(spark), "arrival_ts", StringType)

    def test_check_column_type_other_type_raises_error(self, spark: SparkSession) -> None:
        with pytest.raises(TypeError, match="event_ts must be a date, got string"):
            check_column_type(build_table(spark), "event_ts", DateType)

    def test_check_column_type_type_with_parameters_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(TypeError, match="event_ts must be a array, got string"):
            check_column_type(build_table(spark), "event_ts", ArrayType)

    def test_check_column_type_equal_full_type_passes(self, spark: SparkSession) -> None:
        check_column_type(build_amount_table(spark), "amount", DecimalType(18, 2))

    def test_check_column_type_other_precision_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(
            TypeError,
            match=re.escape("amount must be a decimal(18,2), got decimal(10,2)"),
        ):
            check_column_type(
                build_amount_table(spark, "decimal(10,2)"), "amount", DecimalType(18, 2)
            )


class TestCheckColumnTypes:
    """Tests of check_column_types."""

    def test_check_column_types_all_present_pass(self, spark: SparkSession) -> None:
        check_column_types(
            build_table(spark), {"row_key": StringType(), "event_ts": StringType()}
        )

    def test_check_column_types_missing_column_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(KeyError, match="the table has no arrival_ts column"):
            check_column_types(
                build_table(spark), {"row_key": StringType(), "arrival_ts": StringType()}
            )

    def test_check_column_types_other_type_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(TypeError, match="event_ts must be a date, got string"):
            check_column_types(
                build_table(spark), {"row_key": StringType(), "event_ts": DateType()}
            )


class TestCheckDate:
    """Tests of check_date."""

    def test_check_date_date_passes(self) -> None:
        check_date(date(2026, 8, 1), "first_arrival_date")

    @pytest.mark.parametrize(
        ("value", "type_name"),
        [("2026-08-01", "str"), (datetime(2026, 8, 1), "datetime"), (None, "NoneType")],
    )
    def test_check_date_not_a_date_raises_error(
        self, value: object, type_name: str
    ) -> None:
        with pytest.raises(
            TypeError,
            match=re.escape(
                f"first_arrival_date must be a date, got {value!r} of type {type_name}"
            ),
        ):
            check_date(value, "first_arrival_date")


class TestCheckDateOrder:
    """Tests of check_date_order."""

    @pytest.mark.parametrize(
        ("first_date", "last_date"),
        [(date(2026, 8, 1), date(2026, 8, 31)), (date(2026, 8, 31), date(2026, 8, 31))],
    )
    def test_check_date_order_first_not_after_last_passes(
        self, first_date: date, last_date: date
    ) -> None:
        check_date_order(first_date, last_date, "first_arrival_date", "last_arrival_date")

    def test_check_date_order_first_after_last_raises_error(self) -> None:
        with pytest.raises(
            ValueError,
            match="first_arrival_date 2026-09-01 is after last_arrival_date 2026-08-31",
        ):
            check_date_order(
                date(2026, 9, 1),
                date(2026, 8, 31),
                "first_arrival_date",
                "last_arrival_date",
            )


class TestCheckLowercaseName:
    """Tests of check_lowercase_name."""

    @pytest.mark.parametrize("name", ["gateway_authorizations", "settlement", "s3_x"])
    def test_check_lowercase_name_valid_names_pass(self, name: str) -> None:
        check_lowercase_name(name, "source_name")

    @pytest.mark.parametrize(
        ("name", "shown_name"),
        [
            (None, "None"),
            ("", "''"),
            ("Gateway Auth", "'Gateway Auth'"),
            ("a-b", "'a-b'"),
        ],
        ids=["none", "empty", "capitals_and_space", "hyphen"],
    )
    def test_check_lowercase_name_invalid_name_raises_error(
        self, name: str, shown_name: str
    ) -> None:
        expected_message = "source_name must be lowercase letters, digits and _, got "
        with pytest.raises(ValueError, match=f"{expected_message}{shown_name}$"):
            check_lowercase_name(name, "source_name")


class TestCheckShare:
    """Tests of check_share."""

    @pytest.mark.parametrize("share", [0, 0.0, 0.001, 1, 1.0])
    def test_check_share_number_from_0_to_1_passes(self, share: float) -> None:
        check_share(share, "resend_share")

    @pytest.mark.parametrize(
        ("share", "expected_error", "expected_message"),
        [
            (-0.1, ValueError, "resend_share must be from 0 to 1, got -0.1"),
            (1.5, ValueError, "resend_share must be from 0 to 1, got 1.5"),
            (float("nan"), ValueError, "resend_share must be from 0 to 1, got nan"),
            ("0.5", TypeError, "resend_share must be a number, got '0.5'"),
            (True, TypeError, "resend_share must be a number, got True"),
            (None, TypeError, "resend_share must be a number, got None"),
        ],
        ids=["negative", "above_1", "nan", "text", "bool", "none"],
    )
    def test_check_share_invalid_share_raises_error(
        self, share: float, expected_error: type[Exception], expected_message: str
    ) -> None:
        with pytest.raises(expected_error, match=f"{expected_message}$"):
            check_share(share, "resend_share")
