import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DateType, StringType, StructField, StructType

from corvella.generator.business_rules.merchant_changes import ChangeKind
from corvella.generator.business_rules.merchant_drift import MerchantDrift
from corvella.generator.business_rules.merchant_timeline import MerchantTimeline
from corvella.generator.business_rules.merchant_versions import (
    VERSION_COLUMNS,
    MerchantVersionBuilder,
)
from corvella.generator.business_rules.merchants import MerchantPopulation
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import build_merchants_source
from corvella.generator.sources.merchants import MERCHANTS_COLUMNS, MerchantsSource
from corvella.generator.writers import ARRIVAL_COLUMN

SPEC_SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's full run: payments start on 2024-07-04."""

SRC_9_2_COLUMNS = [
    "merchant_id",
    "legal_name",
    "mcc",
    "segment",
    "risk_tier",
    "reserve_rate",
    "status",
    "account_manager_id",
    "contact_email",
    "onboarding_date",
    "updated_at",
]
"""The columns of the merchants extract, in the spec's order."""

RESERVE_RATE_BY_TIER = {
    "low": Decimal("0.0000"),
    "medium": Decimal("0.0500"),
    "high": Decimal("0.1000"),
}
"""SRC-9.4's reserve rate of each tier."""

VERSION_ATTRIBUTES = {
    "legal_name": "Summit Market LLC",
    "mcc": "5732",
    "segment": "retail",
    "risk_tier": "medium",
    "reserve_rate": Decimal("0.0500"),
    "status": "active",
    "account_manager_id": "acm_007",
    "contact_email": "owner_00412@example.com",
    "onboarding_date": date(2025, 3, 2),
}
"""The attributes of the hand-made versions, apart from the key and the dates."""

VERSIONS_SCHEMA = StructType(
    [
        *MERCHANTS_COLUMNS.fields,
        StructField("extract_date", DateType()),
        StructField("change_kind", StringType()),
    ]
)
"""The columns of `VERSION_COLUMNS`, with their types."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""

SOURCE_REASON = "rows were lost or added between the versions and the files"
"""The end of the source report's error message."""


def make_versions(
    spark: SparkSession, versions: list[tuple[str, str, date]]
) -> DataFrame:
    """Make a versions table from `(merchant_id, updated_at UTC text, extract_date)`."""
    rows = [
        {
            **VERSION_ATTRIBUTES,
            "merchant_id": merchant_id,
            "updated_at": datetime.fromisoformat(updated_at).replace(tzinfo=UTC),
            "extract_date": extract_date,
            "change_kind": ChangeKind.TIER_REVIEW.value,
        }
        for merchant_id, updated_at, extract_date in versions
    ]
    return spark.createDataFrame(
        [tuple(row[column] for column in VERSION_COLUMNS) for row in rows],
        VERSIONS_SCHEMA,
    )


def collect_arrivals(source_table: DataFrame) -> list[tuple[str, str, str]]:
    """Collect each row's merchant, `updated_at` and `arrival_ts`, as UTC text."""
    rows = (
        source_table.select(
            "merchant_id",
            F.date_format("updated_at", UTC_TEXT_FORMAT).alias("updated_at"),
            F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival"),
        )
        .orderBy("merchant_id", "updated_at")
        .collect()
    )
    return [(row.merchant_id, row.updated_at, row.arrival) for row in rows]


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


@pytest.fixture(scope="module")
def merchants_source(calendar: BusinessCalendar) -> MerchantsSource:
    """Return the merchants source of the spec scenario, as the factory builds it."""
    return build_merchants_source(SPEC_SCENARIO, calendar)


@pytest.fixture(scope="module")
def spec_versions(
    spark: SparkSession,
    calendar: BusinessCalendar,
    repository_root: Path,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the spec run's versions once, drifts included, saved."""
    seed_reader = SeedReader(repository_root / "dbt" / "seeds")
    merchant_categories = seed_reader.get_merchant_categories()
    population = MerchantPopulation(SPEC_SCENARIO, merchant_categories)
    merchants = population.build_merchants(spark)
    timeline = MerchantTimeline(SPEC_SCENARIO, calendar, merchant_categories)
    merchant_plans = save_table(timeline.build_merchant_plans(merchants))
    drift = MerchantDrift(
        SPEC_SCENARIO,
        calendar,
        population.count_merchants_at_start() + population.count_new_merchants(),
        seed_reader.get_threshold_value("watch_line", SPEC_SCENARIO.end_date),
        seed_reader.get_threshold_value("network_merchant_limit", SPEC_SCENARIO.end_date),
    )
    changes = drift.apply_drifts(
        timeline.build_changes(merchant_plans), drift.build_drift_plans(merchant_plans)
    )
    return save_table(
        MerchantVersionBuilder(SPEC_SCENARIO, calendar).build_versions(changes)
    )


@pytest.fixture(scope="module")
def spec_source_table(
    merchants_source: MerchantsSource,
    spec_versions: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the spec run's source table once, saved."""
    return save_table(
        merchants_source.build_source_table({"merchant_versions": spec_versions})
    )


class TestMerchantsSource:
    """Tests of MerchantsSource, with hand-made versions and the spec run."""

    def test_build_source_table_spec_columns_in_order(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """SRC-9.2: the files hold the spec's columns, in order, with their types."""
        versions = make_versions(
            spark, [("mer_00412", "2025-03-02 15:00:00", date(2025, 3, 2))]
        )

        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        assert source_table.columns == [*SRC_9_2_COLUMNS, ARRIVAL_COLUMN]
        assert [field.dataType for field in source_table.schema.fields[:-1]] == [
            field.dataType for field in MERCHANTS_COLUMNS.fields
        ]

    def test_build_source_table_arrives_next_day_at_five(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """SRC-F.1, SRC-9.1: a row arrives at 05:00 UTC the day after its extract date."""
        versions = make_versions(
            spark,
            [
                ("mer_00412", "2025-03-02 23:59:59", date(2025, 3, 2)),
                ("mer_00413", "2025-03-02 04:00:00", date(2025, 3, 2)),
            ],
        )

        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        assert collect_arrivals(source_table) == [
            ("mer_00412", "2025-03-02 23:59:59", "2025-03-03 05:00:00"),
            ("mer_00413", "2025-03-02 04:00:00", "2025-03-03 05:00:00"),
        ]

    def test_build_source_table_two_changes_same_day_two_rows(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """SRC-9.1: a merchant changed twice in a day appears twice, in the same file."""
        versions = make_versions(
            spark,
            [
                ("mer_00412", "2025-03-02 14:00:00", date(2025, 3, 2)),
                ("mer_00412", "2025-03-02 18:30:00", date(2025, 3, 2)),
            ],
        )

        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        assert collect_arrivals(source_table) == [
            ("mer_00412", "2025-03-02 14:00:00", "2025-03-03 05:00:00"),
            ("mer_00412", "2025-03-02 18:30:00", "2025-03-03 05:00:00"),
        ]

    def test_build_source_table_end_date_changes_dropped(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """SRC-C.1: a change extracted on end_date arrives after it, so is dropped."""
        versions = make_versions(
            spark,
            [
                ("mer_00412", "2026-10-30 15:00:00", date(2026, 10, 30)),
                ("mer_00413", "2026-10-31 15:00:00", date(2026, 10, 31)),
            ],
        )

        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        assert collect_arrivals(source_table) == [
            ("mer_00412", "2026-10-30 15:00:00", "2026-10-31 05:00:00"),
        ]

    def test_build_source_table_missing_extract_date_raises_error(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """Versions without extract_date stop the job, naming the column."""
        versions = make_versions(
            spark, [("mer_00412", "2025-03-02 15:00:00", date(2025, 3, 2))]
        ).drop("extract_date")

        with pytest.raises(KeyError, match="the table has no extract_date column"):
            merchants_source.build_source_table({"merchant_versions": versions})

    def test_build_source_table_extract_date_wrong_type_raises_error(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """An extract_date that is not a date stops the job, naming both types."""
        versions = make_versions(
            spark, [("mer_00412", "2025-03-02 15:00:00", date(2025, 3, 2))]
        ).withColumn("extract_date", F.col("extract_date").cast("string"))

        with pytest.raises(TypeError, match="extract_date must be a date, got string"):
            merchants_source.build_source_table({"merchant_versions": versions})

    def test_build_source_table_onboarding_arrives_next_morning(
        self, spec_versions: DataFrame, spec_source_table: DataFrame
    ) -> None:
        """SRC-9.7: every new merchant's record arrives the morning after it goes live."""
        expected_arrival = F.concat(
            F.date_add(F.col("onboarding_date"), 1).cast("string"),
            F.lit(" 05:00:00"),
        )
        onboarding_rows = (
            spec_versions.where(F.col("change_kind") == ChangeKind.ONBOARDING.value)
            .select("merchant_id", "updated_at")
            .join(spec_source_table, ["merchant_id", "updated_at"])
            .select(
                "merchant_id",
                expected_arrival.alias("expected_arrival"),
                F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival"),
            )
        )

        assert onboarding_rows.count() > 0
        assert (
            onboarding_rows.where(F.col("arrival") != F.col("expected_arrival")).count()
            == 0
        )

    def test_build_source_table_backdated_arrives_later(
        self, calendar: BusinessCalendar, spec_source_table: DataFrame
    ) -> None:
        """SRC-9.8: a backdated change arrives 2 to 4 days after its US Eastern date,
        a file 1 to 3 days later than on time."""
        eastern_date = calendar.get_eastern_date(F.col("updated_at"))
        days_to_arrival = F.datediff(F.to_date(ARRIVAL_COLUMN), eastern_date)
        later_rows = spec_source_table.where(
            F.to_date(ARRIVAL_COLUMN) > F.lit(SPEC_SCENARIO.payments_start)
        )

        late_day_counts = {
            row.days_to_arrival: row["count"]
            for row in later_rows.where(days_to_arrival != 1)
            .groupBy(days_to_arrival.alias("days_to_arrival"))
            .count()
            .collect()
        }

        assert late_day_counts
        assert set(late_day_counts) <= {2, 3, 4}

    def test_build_source_table_initial_extract_one_file(
        self, calendar: BusinessCalendar, spec_source_table: DataFrame
    ) -> None:
        """SRC-9.9: the initial extract arrives in one file on payments start at
        05:00 UTC, one row per merchant live then, and only it."""
        arrival_text = F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT)
        first_file_rows = spec_source_table.where(arrival_text == "2024-07-04 05:00:00")
        earliest_arrival = spec_source_table.agg(F.min(arrival_text)).first()
        eastern_date = calendar.get_eastern_date(F.col("updated_at"))

        assert earliest_arrival is not None
        assert earliest_arrival[0] == "2024-07-04 05:00:00"
        assert first_file_rows.count() == 300
        assert first_file_rows.select("merchant_id").distinct().count() == 300
        assert (
            first_file_rows.where(
                eastern_date >= F.lit(SPEC_SCENARIO.payments_start)
            ).count()
            == 0
        )

    def test_build_source_table_no_nulls_allowed_values(
        self, spec_source_table: DataFrame
    ) -> None:
        """SRC-9.2: no column is null, and the listed columns hold only their
        allowed values, with the reserve rate of the tier."""
        null_counts = spec_source_table.select(
            [
                F.count_if(F.col(column).isNull()).alias(column)
                for column in SRC_9_2_COLUMNS
            ]
        ).first()
        value_rows = (
            spec_source_table.select("segment", "risk_tier", "reserve_rate", "status")
            .distinct()
            .collect()
        )

        assert null_counts is not None
        assert set(null_counts.asDict().values()) == {0}
        assert {row.segment for row in value_rows} <= {
            "ecommerce",
            "subscriptions",
            "restaurants",
            "retail",
        }
        assert {row.status for row in value_rows} <= {"active", "suspended", "closed"}
        assert {(row.risk_tier, row.reserve_rate) for row in value_rows} <= set(
            RESERVE_RATE_BY_TIER.items()
        )

    def test_build_source_table_spec_run_volume_in_tolerance(
        self, spec_source_table: DataFrame
    ) -> None:
        """SRC-V.1: the spec run's rows are within 10% of about 2,400."""
        assert 2160 <= spec_source_table.count() <= 2640

    def test_write_files_writes_daily_json_files(
        self, spark: SparkSession, merchants_source: MerchantsSource, tmp_path: Path
    ) -> None:
        """SRC-F.1, SRC-9.2: each extract day is one JSON Lines file, named after its
        arrival hour, holding the spec's columns with decimals as text."""
        versions = make_versions(
            spark,
            [
                ("mer_00412", "2025-03-02 15:00:00", date(2025, 3, 2)),
                ("mer_00413", "2025-03-03 16:30:00", date(2025, 3, 3)),
            ],
        )
        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        written_files = merchants_source.write_files(
            source_table, tmp_path, date(2025, 3, 1), date(2025, 3, 31)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "merchants/arrival_date=2025-03-03/merchants_20250303T05.json",
            "merchants/arrival_date=2025-03-04/merchants_20250304T05.json",
        ]
        first_record = json.loads(written_files[0].read_text(encoding="utf-8"))
        assert list(first_record) == SRC_9_2_COLUMNS
        assert first_record["reserve_rate"] == "0.0500"
        assert first_record["onboarding_date"] == "2025-03-02"
        assert first_record["updated_at"] == "2025-03-02T15:00:00Z"

    def test_write_files_day_without_changes_writes_no_file(
        self, spark: SparkSession, merchants_source: MerchantsSource, tmp_path: Path
    ) -> None:
        """SRC-F.1: files come on weekends too, and a day without changes has no file."""
        versions = make_versions(
            spark,
            [
                ("mer_00412", "2025-03-01 15:00:00", date(2025, 3, 1)),
                ("mer_00413", "2025-03-03 16:30:00", date(2025, 3, 3)),
            ],
        )
        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        written_files = merchants_source.write_files(
            source_table, tmp_path, date(2025, 3, 1), date(2025, 3, 31)
        )

        assert [path.parent.name for path in written_files] == [
            "arrival_date=2025-03-02",
            "arrival_date=2025-03-04",
        ]
        assert not (tmp_path / "merchants" / "arrival_date=2025-03-03").exists()

    def test_summarize_source_table_counts_rows(
        self,
        merchants_source: MerchantsSource,
        spec_versions: DataFrame,
        spec_source_table: DataFrame,
    ) -> None:
        """SRC-V.1: the report counts the rows against the versions arriving by
        end_date, and shows the spec's volume."""
        report = merchants_source.summarize_source_table(
            spec_source_table, {"merchant_versions": spec_versions}
        )

        assert report.title == "merchants source report"
        assert report.list_lines() == [
            "rows over the history: 2,350 (SRC-V.1 about 2,400 on the spec's window)",
            "rows: 2350 (expected 2350) ok",
        ]

    def test_summarize_source_table_lost_rows_raises_error(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """A source table missing a row stops the job, naming both counts."""
        versions = make_versions(
            spark,
            [
                ("mer_00412", "2025-03-02 15:00:00", date(2025, 3, 2)),
                ("mer_00413", "2025-03-03 16:30:00", date(2025, 3, 3)),
            ],
        )
        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        with pytest.raises(
            ValueError,
            match=re.escape(f"the source table's rows: 1, expected 2; {SOURCE_REASON}"),
        ):
            merchants_source.summarize_source_table(
                source_table.where(F.col("merchant_id") == "mer_00412"),
                {"merchant_versions": versions},
            )

    def test_summarize_source_table_missing_extract_date_raises_error(
        self, spark: SparkSession, merchants_source: MerchantsSource
    ) -> None:
        """Versions without extract_date stop the report, naming the column."""
        versions = make_versions(
            spark, [("mer_00412", "2025-03-02 15:00:00", date(2025, 3, 2))]
        )
        source_table = merchants_source.build_source_table(
            {"merchant_versions": versions}
        )

        with pytest.raises(KeyError, match="the table has no extract_date column"):
            merchants_source.summarize_source_table(
                source_table, {"merchant_versions": versions.drop("extract_date")}
            )
