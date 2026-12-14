import math
from datetime import date, timedelta

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructField, StructType

from corvella.generator.business_rules.payment_volume import (
    MERCHANT_DAY_COLUMN_TYPES,
    MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES,
    PAYMENT_SLOT_COLUMN_TYPES,
    WEEKLY_FACTORS_BY_SEGMENT,
    PaymentVolume,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario, SaleMonth

SPEC_SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's full run: 730 days from 2024-11-01."""

SEPTEMBER_2026 = SaleMonth(first_day=date(2026, 9, 1), last_day=date(2026, 9, 30))
"""A sale month outside the season."""

MONDAY = date(2026, 9, 7)
"""The first day of a whole week in `SEPTEMBER_2026`."""

ROUNDING_MERCHANT_COUNT = 2000
"""Merchants sharing one day, for the rounding test."""


@pytest.fixture(scope="module")
def payment_volume(spark: SparkSession) -> PaymentVolume:
    """Return the payment volume of the spec run."""
    return PaymentVolume(SPEC_SCENARIO, BusinessCalendar(spark))


def make_merchants(spark: SparkSession, size_weights: dict[str, float]) -> DataFrame:
    """Make a merchants table of `merchant_id` and `size_weight`."""
    return spark.createDataFrame(
        list(size_weights.items()), "merchant_id string, size_weight double"
    )


def make_versions(
    spark: SparkSession, versions: list[tuple[str, str, str, str, str, str]]
) -> DataFrame:
    """Make a versions table from (merchant_id, updated_at as UTC text, status,
    segment, mcc, change_kind) rows."""
    return spark.createDataFrame(
        versions,
        "merchant_id string, updated_at string, status string, segment string, "
        "mcc string, change_kind string",
    ).withColumn("updated_at", F.to_timestamp("updated_at"))


def build_version(
    updated_at: str,
    status: str,
    change_kind: str,
    mcc: str = "5411",
    merchant_id: str = "mer_00001",
) -> tuple[str, str, str, str, str, str]:
    """Build one version row of a retail merchant, for `make_versions`."""
    return (merchant_id, updated_at, status, "retail", mcc, change_kind)


def make_merchant_days(
    spark: SparkSession, merchants: list[tuple[str, str, float]], days: list[date]
) -> DataFrame:
    """Make merchant days: each (merchant_id, segment, size_weight) on each day."""
    schema = StructType(
        [
            StructField(column_name, column_type)
            for column_name, column_type in MERCHANT_DAY_COLUMN_TYPES.items()
        ]
    )
    rows = [
        (merchant_id, on_date, segment, "5999", size_weight, 0)
        for merchant_id, segment, size_weight in merchants
        for on_date in days
    ]
    return spark.createDataFrame(rows, schema)


def list_selling_days(merchant_days: DataFrame) -> list[tuple[str, date, str]]:
    """List the (merchant_id, sale_date, mcc) of merchant days, in order."""
    return [
        (row["merchant_id"], row["sale_date"], row["mcc"])
        for row in merchant_days.orderBy("merchant_id", "sale_date").collect()
    ]


def list_september_days(first_day: int, last_day: int) -> list[date]:
    """List the days of September 2026 from `first_day` to `last_day`."""
    return [date(2026, 9, day) for day in range(first_day, last_day + 1)]


class TestPaymentVolume:
    """Tests of PaymentVolume: daily volume, selling days, counts and slots."""

    def test_get_daily_payment_count_window_average(
        self, payment_volume: PaymentVolume
    ) -> None:
        """SRC-G.2: the 730 days of the spec window average 5,000 payments a day."""
        window_days = [
            SPEC_SCENARIO.start_date + timedelta(days=day) for day in range(730)
        ]

        daily_counts = [
            payment_volume.get_daily_payment_count(day) for day in window_days
        ]

        assert sum(daily_counts) / len(daily_counts) == pytest.approx(5000, rel=0.01)

    def test_get_daily_payment_count_grows_ten_percent_a_year(
        self, payment_volume: PaymentVolume
    ) -> None:
        """SRC-G.2: the volume grows 10% a year."""
        ratio = payment_volume.get_daily_payment_count(
            date(2026, 6, 1)
        ) / payment_volume.get_daily_payment_count(date(2025, 6, 1))

        assert ratio == pytest.approx(1.10, rel=0.001)

    def test_get_daily_payment_count_season(self, payment_volume: PaymentVolume) -> None:
        """SRC-G.2: the volume is 20% higher from 15 November to 31 December."""
        one_day_growth = 1.1 ** (1 / 365.25)

        season_start = payment_volume.get_daily_payment_count(
            date(2025, 11, 15)
        ) / payment_volume.get_daily_payment_count(date(2025, 11, 14))
        season_end = payment_volume.get_daily_payment_count(
            date(2025, 12, 31)
        ) / payment_volume.get_daily_payment_count(date(2026, 1, 1))

        assert season_start / one_day_growth == pytest.approx(1.2)
        assert season_end * one_day_growth == pytest.approx(1.2)

    def test_count_merchant_payment_dates_weekly_pattern(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        """SRC-G.2: each day's expected count follows the segment's weekly factors."""
        merchants = [
            (f"mer_0000{position}", segment, 1.0)
            for position, segment in enumerate(WEEKLY_FACTORS_BY_SEGMENT, start=1)
        ]
        week = [MONDAY + timedelta(days=offset) for offset in range(7)]
        merchant_days = make_merchant_days(spark, merchants, week)

        counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        ).collect()

        for row in counts:
            even_share = payment_volume.get_daily_payment_count(row["sale_date"]) / 4
            factor = WEEKLY_FACTORS_BY_SEGMENT[row["segment"]][row["sale_date"].weekday()]
            assert row["expected_count"] == pytest.approx(even_share * factor)
        assert len(counts) == 28

    def test_count_merchant_payment_dates_share_by_size_weight(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        """SRC-9.3: each merchant takes its size weight's share of the day."""
        merchant_days = make_merchant_days(
            spark, [("mer_00001", "retail", 1.0), ("mer_00002", "retail", 3.0)], [MONDAY]
        )

        counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        ).collect()

        daily_count = payment_volume.get_daily_payment_count(MONDAY)
        expected_by_merchant = {
            row["merchant_id"]: row["expected_count"] for row in counts
        }
        assert expected_by_merchant == {
            "mer_00001": pytest.approx(daily_count * 0.25),
            "mer_00002": pytest.approx(daily_count * 0.75),
        }

    def test_count_merchant_payment_dates_rounding_keeps_expected_count(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchants = [
            (f"mer_{number:05d}", "retail", 1.0)
            for number in range(1, ROUNDING_MERCHANT_COUNT + 1)
        ]
        merchant_days = make_merchant_days(spark, merchants, [MONDAY])

        counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        ).collect()

        expected_count = (
            payment_volume.get_daily_payment_count(MONDAY) / ROUNDING_MERCHANT_COUNT
        )
        whole_count = math.floor(expected_count)
        fraction = expected_count - whole_count
        drawn_counts = [row["payment_count"] for row in counts]
        rounded_up = sum(1 for count in drawn_counts if count == whole_count + 1)
        spread = 4 * math.sqrt(ROUNDING_MERCHANT_COUNT * fraction * (1 - fraction))
        assert set(drawn_counts) <= {whole_count, whole_count + 1}
        assert abs(rounded_up - ROUNDING_MERCHANT_COUNT * fraction) <= spread

    def test_count_merchant_payment_dates_columns(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchant_days = make_merchant_days(
            spark, [("mer_00001", "retail", 1.0)], [MONDAY]
        )

        counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        )

        assert {field.name: field.dataType for field in counts.schema.fields} == (
            MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES
        )
        assert counts.columns == list(MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES)

    def test_build_payment_slots_one_row_per_payment(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        schema = StructType(
            [
                StructField(column_name, column_type)
                for column_name, column_type in (
                    MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES.items()
                )
            ]
        )
        day_counts = spark.createDataFrame(
            [
                ("mer_00001", MONDAY, "retail", "5411", 1.0, 0, 0.4, 0),
                ("mer_00002", MONDAY, "retail", "5411", 1.0, 0, 1.2, 1),
                ("mer_00003", MONDAY, "retail", "5411", 1.0, 36000, 2.8, 3),
            ],
            schema,
        )

        slots = payment_volume.build_payment_slots(day_counts)

        assert [
            (row["merchant_id"], row["payment_index"])
            for row in slots.orderBy("merchant_id", "payment_index").collect()
        ] == [
            ("mer_00002", 1),
            ("mer_00003", 1),
            ("mer_00003", 2),
            ("mer_00003", 3),
        ]
        assert {field.name: field.dataType for field in slots.schema.fields} == (
            PAYMENT_SLOT_COLUMN_TYPES
        )

    def test_build_merchant_payment_dates_sells_from_onboarding_date(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        """SRC-9.7: a merchant onboarded on 2026-09-10 sells from that day."""
        versions = make_versions(
            spark,
            [
                (
                    "mer_00001",
                    "2026-09-10 15:00:00",
                    "active",
                    "retail",
                    "5411",
                    "onboarding",
                )
            ],
        )

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        assert list_selling_days(merchant_days) == [
            ("mer_00001", on_date, "5411") for on_date in list_september_days(10, 30)
        ]
        assert merchant_days.columns == list(MERCHANT_DAY_COLUMN_TYPES)

    def test_build_merchant_payment_dates_sells_from_version_time_on_its_first_day(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        # 15:00 UTC is 11:00 in US Eastern daylight time: 39,600 seconds.
        versions = make_versions(
            spark,
            [
                build_version("2025-01-01 15:00:00", "active", "onboarding"),
                build_version(
                    "2026-09-15 15:00:00", "active", "category_change", mcc="5732"
                ),
            ],
        )

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        sells_from_seconds = {
            row["sale_date"]: row["sells_from_second"] for row in merchant_days.collect()
        }
        assert sells_from_seconds[date(2026, 9, 15)] == 39600
        assert {
            seconds
            for on_date, seconds in sells_from_seconds.items()
            if on_date != date(2026, 9, 15)
        } == {0}

    def test_build_merchant_payment_dates_stops_when_closed_or_suspended(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        versions = make_versions(
            spark,
            [
                build_version("2025-01-01 15:00:00", "active", "onboarding"),
                build_version("2026-09-12 14:00:00", "suspended", "suspension"),
                build_version("2026-09-20 14:00:00", "closed", "closure"),
            ],
        )

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        assert list_selling_days(merchant_days) == [
            ("mer_00001", on_date, "5411") for on_date in list_september_days(1, 11)
        ]

    def test_build_merchant_payment_dates_takes_new_mcc_from_its_day(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        # 03:30 UTC on the 15th is 23:30 on the 14th in US Eastern time.
        versions = make_versions(
            spark,
            [
                build_version("2025-01-01 15:00:00", "active", "onboarding"),
                build_version(
                    "2026-09-15 03:30:00", "active", "category_change", mcc="5732"
                ),
            ],
        )

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        assert list_selling_days(merchant_days) == [
            ("mer_00001", on_date, "5411") for on_date in list_september_days(1, 13)
        ] + [("mer_00001", on_date, "5732") for on_date in list_september_days(14, 30)]

    def test_build_merchant_payment_dates_uses_updated_at_not_extract_date(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        """SRC-9.8: a backdated change applies from its updated_at, not its extract."""
        versions = make_versions(
            spark,
            [
                build_version("2025-01-01 15:00:00", "active", "onboarding"),
                build_version("2026-09-20 15:00:00", "closed", "closure"),
            ],
        ).withColumn(
            "extract_date",
            F.when(F.col("status") == "closed", F.lit(date(2026, 9, 23))).otherwise(
                F.to_date("updated_at")
            ),
        )

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        assert list_selling_days(merchant_days) == [
            ("mer_00001", on_date, "5411") for on_date in list_september_days(1, 19)
        ]

    def test_count_merchant_payment_dates_no_active_merchant_no_rows(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        versions = make_versions(
            spark,
            [
                build_version("2025-01-01 15:00:00", "active", "onboarding"),
                build_version("2026-08-20 15:00:00", "closed", "closure"),
            ],
        )
        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        day_counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        )

        assert day_counts.count() == 0
        assert payment_volume.build_payment_slots(day_counts).count() == 0

    def test_build_merchant_payment_dates_merchant_without_size_weight_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        versions = make_versions(
            spark,
            [
                (
                    "mer_00002",
                    "2025-01-01 15:00:00",
                    "active",
                    "retail",
                    "5411",
                    "onboarding",
                )
            ],
        )

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        with pytest.raises(
            SparkRuntimeException,
            match="merchant mer_00002 has versions but no size_weight",
        ):
            merchant_days.collect()

    @pytest.mark.parametrize("column_name", ["status", "segment", "mcc"])
    def test_build_merchant_payment_dates_null_attribute_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume, column_name: str
    ) -> None:
        versions = make_versions(
            spark,
            [
                (
                    "mer_00001",
                    "2026-09-10 15:00:00",
                    "active",
                    "retail",
                    "5411",
                    "onboarding",
                )
            ],
        ).withColumn(column_name, F.lit(None).cast("string"))

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        with pytest.raises(
            SparkRuntimeException,
            match=f"{column_name} is null in a version of merchant mer_00001",
        ):
            merchant_days.collect()

    @pytest.mark.parametrize(
        ("change_kind", "expected_message"),
        [
            (
                "reactivation",
                "unknown change_kind reactivation in a version of merchant mer_00001",
            ),
            (None, "unknown change_kind null in a version of merchant mer_00001"),
        ],
    )
    def test_build_merchant_payment_dates_unknown_change_kind_raises_error(
        self,
        spark: SparkSession,
        payment_volume: PaymentVolume,
        change_kind: str | None,
        expected_message: str,
    ) -> None:
        versions = make_versions(
            spark, [build_version("2026-09-10 15:00:00", "active", "onboarding")]
        ).withColumn("change_kind", F.lit(change_kind).cast("string"))

        merchant_days = payment_volume.build_merchant_payment_dates(
            make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
        )

        with pytest.raises(SparkRuntimeException, match=expected_message):
            merchant_days.collect()

    def test_build_merchant_payment_dates_missing_column_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchants = spark.createDataFrame([("mer_00001",)], "merchant_id string")
        versions = make_versions(
            spark,
            [
                (
                    "mer_00001",
                    "2026-09-10 15:00:00",
                    "active",
                    "retail",
                    "5411",
                    "onboarding",
                )
            ],
        )

        with pytest.raises(KeyError, match="the table has no size_weight column"):
            payment_volume.build_merchant_payment_dates(
                merchants, versions, SEPTEMBER_2026
            )

    def test_build_merchant_payment_dates_version_column_wrong_type_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        versions = make_versions(
            spark,
            [
                (
                    "mer_00001",
                    "2026-09-10 15:00:00",
                    "active",
                    "retail",
                    "5411",
                    "onboarding",
                )
            ],
        ).withColumn("updated_at", F.col("updated_at").cast("string"))

        with pytest.raises(TypeError, match="updated_at must be a timestamp, got string"):
            payment_volume.build_merchant_payment_dates(
                make_merchants(spark, {"mer_00001": 2.0}), versions, SEPTEMBER_2026
            )

    def test_count_merchant_payment_dates_date_outside_month_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchant_days = make_merchant_days(
            spark, [("mer_00001", "retail", 1.0)], [date(2026, 10, 1)]
        )

        day_counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        )

        with pytest.raises(
            SparkRuntimeException,
            match="sale_date must be from 2026-09-01 to 2026-09-30, got 2026-10-01",
        ):
            day_counts.collect()

    def test_count_merchant_payment_dates_unknown_segment_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchant_days = make_merchant_days(
            spark, [("mer_00001", "travel", 1.0)], [MONDAY]
        )

        day_counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        )

        with pytest.raises(
            SparkRuntimeException, match="no weekly factors for segment travel"
        ):
            day_counts.collect()

    def test_count_merchant_payment_dates_missing_column_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchant_days = make_merchant_days(
            spark, [("mer_00001", "retail", 1.0)], [MONDAY]
        ).drop("size_weight")

        with pytest.raises(KeyError, match="the table has no size_weight column"):
            payment_volume.count_merchant_payment_dates(merchant_days, SEPTEMBER_2026)

    def test_build_payment_slots_missing_column_raises_error(
        self, spark: SparkSession, payment_volume: PaymentVolume
    ) -> None:
        merchant_days = make_merchant_days(
            spark, [("mer_00001", "retail", 1.0)], [MONDAY]
        )
        day_counts = payment_volume.count_merchant_payment_dates(
            merchant_days, SEPTEMBER_2026
        ).drop("payment_count")

        with pytest.raises(KeyError, match="the table has no payment_count column"):
            payment_volume.build_payment_slots(day_counts)

    def test_weekly_factors_average_one(self) -> None:
        """SRC-G.2: the weekly pattern moves payments between days, not the week's
        total."""
        for factors in WEEKLY_FACTORS_BY_SEGMENT.values():
            assert sum(factors) / 7 == pytest.approx(1.0)

    def test_get_daily_payment_count_not_a_date_raises_error(
        self, payment_volume: PaymentVolume
    ) -> None:
        with pytest.raises(TypeError, match="on_date must be a date, got '2026-09-01'"):
            payment_volume.get_daily_payment_count("2026-09-01")  # type: ignore[arg-type]
