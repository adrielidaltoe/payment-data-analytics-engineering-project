"""Shared fixtures for the generator tests.

Besides the Spark session, it holds one hand-made sale month, built once per
run: 40 merchants (10 per segment) selling every day of March 2026, at 0.1%
scale, about 15,600 payments, 14,400 of them approved. The payment tests read
its payments; the payment path and source tests read the same payments after
`build_payment_paths`, and the refund, alert, dispute and source tests the
refunds, alerts, disputes and dispute rounds built from them. For the
disputes, the month's merchants have hand-made versions (one tier raise
mid-month) and one drift plan.

Tables that several tests share are saved with `save_table`, not with
`cache()` (two tests are the exception, see `save_table`): Spark keeps memory
for every query run over a cached table until the cache is cleared, and over
the whole suite that outgrew a 2 GB driver (task 25b).
"""

import hashlib
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DataType, StructField, StructType

from corvella.generator.business_rules.alerts import AlertBuilder
from corvella.generator.business_rules.dispute_rounds import DisputeRoundBuilder
from corvella.generator.business_rules.disputes import DisputeBuilder
from corvella.generator.business_rules.merchant_changes import CHANGE_COLUMN_TYPES
from corvella.generator.business_rules.merchant_drift import DRIFT_PLAN_COLUMN_TYPES
from corvella.generator.business_rules.payment_lifecycle import build_payment_paths
from corvella.generator.business_rules.payment_volume import (
    MERCHANT_DAY_COLUMN_TYPES,
    PaymentVolume,
)
from corvella.generator.business_rules.payments import PaymentBuilder
from corvella.generator.business_rules.refunds import RefundBuilder
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.orchestrator import GenerationRun
from corvella.generator.reference.seed_reader import ReasonCode, SeedReader
from corvella.generator.scenario import GenerationScenario, SaleMonth
from corvella.generator.table_store import FolderTableStore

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

VERSION_KEY_COLUMN_TYPES = {
    column_name: CHANGE_COLUMN_TYPES[column_name]
    for column_name in ("merchant_id", "updated_at", "risk_tier", "change_kind")
}
"""The versions columns the disputes read."""

MONTH_RAISED_MERCHANT = "mer_00203"
"""The month's merchant whose tier is raised from medium to high mid-month."""

MONTH_RAISE_TS = datetime(2026, 3, 16, 13, 0, tzinfo=UTC)
"""When the month's raised merchant gets its high tier."""

MONTH_DRIFTING_MERCHANT = "mer_00405"
"""The month's drifting merchant, climbing towards its peak through March."""

MONTH_DRIFT_PLAN = {
    "merchant_id": MONTH_DRIFTING_MERCHANT,
    "drift_start_date": date(2026, 2, 20),
    "peak_date": date(2026, 4, 30),
    "peak_dispute_rate": Decimal("0.0110"),
    "watch_line_date": date(2026, 3, 18),
    "tier_raise_date": date(2026, 5, 29),
    "recovery_end_date": date(2026, 8, 31),
}
"""The month's drift plan; it never reaches the limit."""

TableMaker = Callable[[Mapping[str, DataType], list[dict[str, Any]]], DataFrame]
"""Builds a DataFrame with the given column types from rows given as dicts."""

TableSaver = Callable[[DataFrame], DataFrame]
"""Computes a table once and returns it with its rows saved (`localCheckpoint`)."""


TINY_SCENARIO = GenerationScenario(
    start_date=date(2026, 10, 1),
    end_date=date(2026, 10, 31),
    scale=0.0005,
    seed=42,
    dispute_window_days=61,
)
"""One month and the shortest dispute window: payments from 1 August, three
sale months, about 20 merchants."""

RunMaker = Callable[..., tuple[GenerationRun, FolderTableStore]]


@dataclass(frozen=True)
class CompletedRun:
    """A finished full run of the tiny scenario.

    Attributes:
        generation_run: The run, to rebuild months with.
        table_store: Its tables.
        source_history_folder: Its files.
        file_digests: Each file's SHA-256 after the full run, by relative path.
        messages: The lines it logged.
    """

    generation_run: GenerationRun
    table_store: FolderTableStore
    source_history_folder: Path
    file_digests: dict[str, str]
    messages: tuple[str, ...]

    def digest_files(self) -> dict[str, str]:
        """Map each file, by relative path, to its SHA-256 as it is now."""
        return digest_files(self.source_history_folder)


class ListHandler(logging.Handler):
    """Keeps the messages logged."""

    def __init__(self) -> None:
        """Create the handler with no message."""
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the record's message."""
        self.messages.append(record.getMessage())


def digest_files(folder: Path) -> dict[str, str]:
    """Map each file under a folder, by relative path, to its SHA-256."""
    return {
        str(file_path.relative_to(folder)): hashlib.sha256(
            file_path.read_bytes()
        ).hexdigest()
        for file_path in sorted(folder.rglob("*"))
        if file_path.is_file()
    }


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
    spark: SparkSession, month_calendar: BusinessCalendar, save_table: TableSaver
) -> DataFrame:
    """Return the hand-made month's merchant day counts, saved."""
    return save_table(
        PaymentVolume(MONTH_SCENARIO, month_calendar).count_merchant_payment_dates(
            make_month_merchant_days(spark, MONTH), MONTH
        )
    )


@pytest.fixture(scope="session")
def month_payments(
    month_calendar: BusinessCalendar,
    month_payment_date_counts: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the hand-made month's payments, saved."""
    payment_slots = PaymentVolume(MONTH_SCENARIO, month_calendar).build_payment_slots(
        month_payment_date_counts
    )
    return save_table(
        PaymentBuilder(MONTH_SCENARIO, month_calendar).build_payments(
            payment_slots, MONTH
        )
    )


@pytest.fixture(scope="session")
def month_payment_paths(
    month_calendar: BusinessCalendar, month_payments: DataFrame, save_table: TableSaver
) -> DataFrame:
    """Return the hand-made month's payments with their paths, saved."""
    return save_table(build_payment_paths(month_payments, MONTH_SCENARIO, month_calendar))


@pytest.fixture(scope="session")
def month_payment_path_rows(month_payment_paths: DataFrame) -> list[Any]:
    """Return the hand-made month's payments with their paths, collected."""
    return month_payment_paths.collect()


@pytest.fixture(scope="session")
def month_refunds(
    month_calendar: BusinessCalendar,
    month_payment_paths: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the hand-made month's ordinary refunds, saved."""
    return save_table(
        RefundBuilder(MONTH_SCENARIO, month_calendar).build_refunds(month_payment_paths)
    )


@pytest.fixture(scope="session")
def month_alerts(
    month_calendar: BusinessCalendar,
    month_payment_paths: DataFrame,
    month_refunds: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the hand-made month's alerts, saved."""
    return save_table(
        AlertBuilder(MONTH_SCENARIO, month_calendar).build_alerts(
            month_payment_paths, month_refunds
        )
    )


@pytest.fixture(scope="session")
def month_all_refunds(
    month_calendar: BusinessCalendar,
    month_refunds: DataFrame,
    month_alerts: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the hand-made month's ordinary and alert refunds together, saved.

    Task 29 saves the refunds table as this union (decision A1 of task 21).
    """
    alert_refunds = AlertBuilder(MONTH_SCENARIO, month_calendar).build_alert_refunds(
        month_alerts
    )
    return save_table(month_refunds.unionByName(alert_refunds))


def list_month_merchant_ids() -> list[str]:
    """List the hand-made month's merchants, as `make_month_merchant_days` names them."""
    return [
        f"mer_{segment_position * 100 + merchant_position:05d}"
        for segment_position in range(1, len(MONTH_SEGMENTS) + 1)
        for merchant_position in range(1, MONTH_MERCHANTS_PER_SEGMENT + 1)
    ]


def get_month_starting_tier(merchant_id: str) -> str:
    """Return a month merchant's starting tier: low for the first of each segment,
    high for the second, medium for the others."""
    merchant_position = int(merchant_id[-2:])
    return {1: "low", 2: "high"}.get(merchant_position, "medium")


@pytest.fixture(scope="session")
def month_versions(make_table: TableMaker) -> DataFrame:
    """Return the month merchants' versions: one from 2024, and the raise."""
    rows: list[dict[str, Any]] = [
        {
            "merchant_id": merchant_id,
            "updated_at": datetime(2024, 7, 1, 4, 0, tzinfo=UTC),
            "risk_tier": get_month_starting_tier(merchant_id),
            "change_kind": "initial_extract",
        }
        for merchant_id in list_month_merchant_ids()
    ]
    rows.append(
        {
            "merchant_id": MONTH_RAISED_MERCHANT,
            "updated_at": MONTH_RAISE_TS,
            "risk_tier": "high",
            "change_kind": "drift_tier_raise",
        }
    )
    return make_table(VERSION_KEY_COLUMN_TYPES, rows)


@pytest.fixture(scope="session")
def month_drift_plans(make_table: TableMaker) -> DataFrame:
    """Return the month's one drift plan."""
    return make_table(DRIFT_PLAN_COLUMN_TYPES, [MONTH_DRIFT_PLAN])


@pytest.fixture(scope="session")
def reason_codes(repository_root: Path) -> tuple[ReasonCode, ...]:
    """Return the real reason codes seed."""
    return SeedReader(repository_root / "dbt" / "seeds").get_reason_codes()


@pytest.fixture(scope="session")
def month_dispute_builder(
    month_calendar: BusinessCalendar, reason_codes: tuple[ReasonCode, ...]
) -> DisputeBuilder:
    """Return the builder of the month's disputes, which keeps its totals for the
    report: no other test builds disputes with it."""
    return DisputeBuilder(MONTH_SCENARIO, month_calendar, reason_codes)


@pytest.fixture(scope="session")
def month_disputes(
    month_dispute_builder: DisputeBuilder,
    month_payment_paths: DataFrame,
    month_all_refunds: DataFrame,
    month_alerts: DataFrame,
    month_versions: DataFrame,
    month_drift_plans: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the hand-made month's disputes, saved."""
    return save_table(
        month_dispute_builder.build_disputes(
            month_payment_paths,
            month_all_refunds,
            month_alerts,
            month_versions,
            month_drift_plans,
        )
    )


@pytest.fixture(scope="session")
def auto_accept_limit(repository_root: Path) -> Decimal:
    """Return the real `auto_accept_limit` threshold, valid at the month's start."""
    seed_reader = SeedReader(repository_root / "dbt" / "seeds")
    return seed_reader.get_threshold_value("auto_accept_limit", MONTH.first_day)


@pytest.fixture(scope="session")
def month_round_builder(
    month_calendar: BusinessCalendar, auto_accept_limit: Decimal
) -> DisputeRoundBuilder:
    """Return a builder of dispute rounds for the month's scenario."""
    return DisputeRoundBuilder(MONTH_SCENARIO, month_calendar, auto_accept_limit)


@pytest.fixture(scope="session")
def month_first_rounds(
    month_round_builder: DisputeRoundBuilder,
    month_disputes: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the first rounds of the hand-made month's disputes, saved."""
    return save_table(month_round_builder.build_first_rounds(month_disputes))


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
def save_table() -> TableSaver:
    """Return a function that saves a table's rows for the tests that share it.

    The table is computed once, right away, and comes back with the same rows
    and columns, but its plan only points to the saved rows
    (`localCheckpoint`). Unlike `cache()`, it stays out of Spark's cache
    manager, which keeps memory for every query run over a cached table until
    the cache is cleared: over the whole suite that outgrew the 2 GB driver
    (task 25b). Nothing needs freeing: Spark's cleaner removes the rows once no
    fixture holds the table.

    For tests only: the generator's own code saves or caches each step's table
    (task 25, decision E), since `localCheckpoint` may not be supported on
    serverless compute.

    Two tests still call `cache()`, on purpose: the gateway source's payments
    with no event and the settlement source's unsettled rows cached together.
    They reproduce task 18's decision D, a filter merge Spark makes only over a
    cached input (task 25b, decision E1).
    """

    def save(table: DataFrame) -> DataFrame:
        return table.localCheckpoint(eager=True)

    return save


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Start one local SparkSession for the whole test run.

    The session runs in UTC, like the generated data, and uses few shuffle
    partitions because test DataFrames have only a handful of rows. Its driver
    has a 3 GB heap: with Spark's default 1 GB, the whole run ran out of memory
    (decision E of task 21; raised from 2 GB in task 29).
    """
    session = (
        SparkSession.builder.master("local[2]")
        .appName("corvella-generator-tests")
        .config("spark.driver.memory", "3g")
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


@pytest.fixture(scope="session")
def make_run(spark: SparkSession, repository_root: Path) -> RunMaker:
    """Return a function that makes a run whose tables and files go under a folder."""

    def make(
        folder: Path,
        scenario: GenerationScenario = TINY_SCENARIO,
        logger: logging.Logger | None = None,
    ) -> tuple[GenerationRun, FolderTableStore]:
        table_store = FolderTableStore(spark, folder / "tables")
        (folder / "source_history").mkdir(exist_ok=True)
        generation_run = GenerationRun(
            scenario,
            BusinessCalendar(spark),
            SeedReader(repository_root / "dbt" / "seeds"),
            table_store,
            folder / "source_history",
            logger or logging.getLogger("generator_tests"),
        )
        return generation_run, table_store

    return make


@pytest.fixture(scope="session")
def tiny_scenario() -> GenerationScenario:
    """Return the settings of the end-to-end tests' run."""
    return TINY_SCENARIO


@pytest.fixture(scope="session")
def completed_run(
    make_run: RunMaker, tmp_path_factory: pytest.TempPathFactory
) -> CompletedRun:
    """Do the tiny scenario's full run once, for every test that reads it.

    A test may run it again, but must leave the same files.
    """
    folder = tmp_path_factory.mktemp("tiny_run")
    handler = ListHandler()
    logger = logging.Logger("tiny_run", logging.INFO)
    logger.addHandler(handler)
    generation_run, table_store = make_run(folder, logger=logger)
    generation_run.run()
    source_history_folder = folder / "source_history"
    return CompletedRun(
        generation_run,
        table_store,
        source_history_folder,
        digest_files(source_history_folder),
        tuple(handler.messages),
    )
