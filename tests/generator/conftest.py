"""Shared fixtures for the generator tests.

Besides the Spark session, it holds one hand-made sale month, built once per
run: 40 merchants (10 per segment) selling every day of March 2026, at 0.1%
scale, about 15,600 payments, 14,400 of them approved. The payment tests read
its payments; the payment path and source tests read the same payments after
`build_payment_paths`, and the refund, alert and source tests the refunds and
alerts built from them.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DataType, StructField, StructType

from corvella.generator.business_rules.alerts import AlertBuilder
from corvella.generator.business_rules.payment_lifecycle import build_payment_paths
from corvella.generator.business_rules.payment_volume import (
    MERCHANT_DAY_COLUMN_TYPES,
    PaymentVolume,
)
from corvella.generator.business_rules.payments import PaymentBuilder
from corvella.generator.business_rules.refunds import RefundBuilder
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario, SaleMonth

MONTH_SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.001,
    seed=42,
    dispute_window_days=120,
)
"""The spec's window at 0.1%: about 500 payments a day."""

MONTH = SaleMonth(first_day=date(2026, 3, 1), last_day=date(2026, 3, 31))
"""A sale month with the spring daylight saving change, on 8 March."""

MONTH_SEGMENTS = ("ecommerce", "subscriptions", "restaurants", "retail")

MONTH_MERCHANTS_PER_SEGMENT = 10

TableMaker = Callable[[Mapping[str, DataType], list[dict[str, Any]]], DataFrame]
"""Builds a DataFrame with the given column types from rows given as dicts."""


def make_month_merchant_days(spark: SparkSession, sale_month: SaleMonth) -> DataFrame:
    """Make 10 merchants per segment, each selling every day of the month."""
    schema = StructType(
        [
            StructField(column_name, column_type)
            for column_name, column_type in MERCHANT_DAY_COLUMN_TYPES.items()
        ]
    )
    month_days = (sale_month.last_day - sale_month.first_day).days + 1
    rows = [
        (
            f"mer_{segment_position * 100 + merchant_position:05d}",
            sale_month.first_day + timedelta(days=offset),
            segment,
            "5999",
            1.0,
            0,
        )
        for segment_position, segment in enumerate(MONTH_SEGMENTS, start=1)
        for merchant_position in range(1, MONTH_MERCHANTS_PER_SEGMENT + 1)
        for offset in range(month_days)
    ]
    return spark.createDataFrame(rows, schema)


@pytest.fixture(scope="session")
def month_scenario() -> GenerationScenario:
    """Return the scenario the hand-made month is built with."""
    return MONTH_SCENARIO


@pytest.fixture(scope="session")
def month_calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


@pytest.fixture(scope="session")
def month_payment_date_counts(
    spark: SparkSession, month_calendar: BusinessCalendar
) -> Iterator[DataFrame]:
    """Return the hand-made month's merchant day counts, cached."""
    counts = (
        PaymentVolume(MONTH_SCENARIO, month_calendar)
        .count_merchant_payment_dates(make_month_merchant_days(spark, MONTH), MONTH)
        .cache()
    )
    yield counts
    counts.unpersist()


@pytest.fixture(scope="session")
def month_payments(
    month_calendar: BusinessCalendar, month_payment_date_counts: DataFrame
) -> Iterator[DataFrame]:
    """Return the hand-made month's payments, cached."""
    payment_slots = PaymentVolume(MONTH_SCENARIO, month_calendar).build_payment_slots(
        month_payment_date_counts
    )
    payments = (
        PaymentBuilder(MONTH_SCENARIO, month_calendar)
        .build_payments(payment_slots, MONTH)
        .cache()
    )
    yield payments
    payments.unpersist()


@pytest.fixture(scope="session")
def month_payment_paths(
    month_calendar: BusinessCalendar, month_payments: DataFrame
) -> Iterator[DataFrame]:
    """Return the hand-made month's payments with their paths, cached."""
    payment_paths = build_payment_paths(
        month_payments, MONTH_SCENARIO, month_calendar
    ).cache()
    yield payment_paths
    payment_paths.unpersist()


@pytest.fixture(scope="session")
def month_payment_path_rows(month_payment_paths: DataFrame) -> list[Any]:
    """Return the hand-made month's payments with their paths, collected."""
    return month_payment_paths.collect()


@pytest.fixture(scope="session")
def month_refunds(
    month_calendar: BusinessCalendar, month_payment_paths: DataFrame
) -> Iterator[DataFrame]:
    """Return the hand-made month's ordinary refunds, cached."""
    refunds = (
        RefundBuilder(MONTH_SCENARIO, month_calendar)
        .build_refunds(month_payment_paths)
        .cache()
    )
    yield refunds
    refunds.unpersist()


@pytest.fixture(scope="session")
def month_alerts(
    month_calendar: BusinessCalendar,
    month_payment_paths: DataFrame,
    month_refunds: DataFrame,
) -> Iterator[DataFrame]:
    """Return the hand-made month's alerts, cached."""
    alerts = (
        AlertBuilder(MONTH_SCENARIO, month_calendar)
        .build_alerts(month_payment_paths, month_refunds)
        .cache()
    )
    yield alerts
    alerts.unpersist()


@pytest.fixture(scope="session")
def month_all_refunds(
    month_calendar: BusinessCalendar,
    month_refunds: DataFrame,
    month_alerts: DataFrame,
) -> Iterator[DataFrame]:
    """Return the hand-made month's ordinary and alert refunds together, cached.

    Task 29 saves the refunds table as this union (decision A1 of task 21).
    """
    alert_refunds = AlertBuilder(MONTH_SCENARIO, month_calendar).build_alert_refunds(
        month_alerts
    )
    all_refunds = month_refunds.unionByName(alert_refunds).cache()
    yield all_refunds
    all_refunds.unpersist()


@pytest.fixture(scope="session")
def make_table(spark: SparkSession) -> TableMaker:
    """Return a function that builds a table from column types and dict rows.

    A column missing from a row is null.
    """

    def build_table(
        column_types: Mapping[str, DataType], rows: list[dict[str, Any]]
    ) -> DataFrame:
        schema = StructType(
            [
                StructField(column_name, column_type)
                for column_name, column_type in column_types.items()
            ]
        )
        return spark.createDataFrame(
            [tuple(row.get(column_name) for column_name in column_types) for row in rows],
            schema,
        )

    return build_table


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Start one local SparkSession for the whole test run.

    The session runs in UTC, like the generated data, and uses few shuffle
    partitions because test DataFrames have only a handful of rows. Its driver
    has a 2 GB heap: with Spark's default 1 GB, the whole run ran out of memory
    (decision E of task 21).
    """
    session = (
        SparkSession.builder.master("local[2]")
        .appName("corvella-generator-tests")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def repository_root() -> Path:
    """Return the repository's root folder, to read the real config and seed files."""
    return Path(__file__).resolve().parents[2]
