import re
from collections.abc import Callable, Iterator
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    FIRST_RECORD_KINDS,
    ChangeKind,
    TierMove,
)
from corvella.generator.business_rules.merchant_timeline import MerchantTimeline
from corvella.generator.business_rules.merchant_versions import (
    VERSION_COLUMNS,
    MerchantVersionBuilder,
)
from corvella.generator.business_rules.merchants import MerchantPopulation
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.reference.seed_reader import MerchantCategory, SeedReader
from corvella.generator.scenario import GenerationScenario

SPEC_SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's full run: payments start on 2024-07-04."""

RESERVE_RATE_BY_TIER = {
    "low": Decimal("0.0000"),
    "medium": Decimal("0.0500"),
    "high": Decimal("0.1000"),
}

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

STARTING_ATTRIBUTES = {
    "legal_name": "Summit Makret LLC",
    "mcc": "5732",
    "segment": "retail",
    "status": "active",
    "account_manager_id": "acm_007",
    "contact_email": "ops@summitmarket.example",
    "onboarding_date": date(2025, 3, 2),
}
"""The starting attributes of the hand-made merchants, apart from the tier."""


def make_changes(spark: SparkSession, changes: list[dict[str, object]]) -> DataFrame:
    """Make a changes table from a few changes, `updated_at` given as UTC text.

    A column a change leaves out is null.
    """
    schema = StructType(
        [
            StructField(
                column_name,
                StringType() if column_name == "updated_at" else column_type,
            )
            for column_name, column_type in CHANGE_COLUMN_TYPES.items()
        ]
    )
    rows = [
        tuple(change.get(column_name) for column_name in CHANGE_COLUMN_TYPES)
        for change in changes
    ]
    return spark.createDataFrame(rows, schema).withColumn(
        "updated_at", F.col("updated_at").cast(TimestampType())
    )


def make_first_record(
    merchant_id: str, updated_at: str, risk_tier: str = "medium"
) -> dict[str, object]:
    """Make an onboarding change with `STARTING_ATTRIBUTES` and the given tier."""
    return {
        "merchant_id": merchant_id,
        "updated_at": updated_at,
        "change_kind": ChangeKind.ONBOARDING.value,
        "risk_tier": risk_tier,
        **STARTING_ATTRIBUTES,
    }


def make_review(merchant_id: str, updated_at: str, draw: float) -> dict[str, object]:
    """Make a tier review with its direction draw."""
    return {
        "merchant_id": merchant_id,
        "updated_at": updated_at,
        "change_kind": ChangeKind.TIER_REVIEW.value,
        "tier_move": TierMove.REVIEW.value,
        "tier_move_draw": draw,
    }


def make_raise(merchant_id: str, updated_at: str) -> dict[str, object]:
    """Make a drift's tier raise."""
    return {
        "merchant_id": merchant_id,
        "updated_at": updated_at,
        "change_kind": ChangeKind.DRIFT_TIER_RAISE.value,
        "tier_move": TierMove.RAISE.value,
    }


def collect_versions(versions: DataFrame) -> list[Row]:
    """Collect versions in time order, `updated_at` as UTC text."""
    return (
        versions.withColumn(
            "updated_at", F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss")
        )
        .orderBy("merchant_id", "updated_at")
        .collect()
    )


@pytest.fixture(scope="module")
def merchant_categories(repository_root: Path) -> tuple[MerchantCategory, ...]:
    """Return the real merchant categories seed."""
    return SeedReader(repository_root / "dbt" / "seeds").get_merchant_categories()


@pytest.fixture(scope="module")
def version_builder(spark: SparkSession) -> MerchantVersionBuilder:
    """Return the version builder of the spec scenario."""
    return MerchantVersionBuilder(SPEC_SCENARIO, BusinessCalendar(spark))


def build_changes(
    spark: SparkSession,
    scenario: GenerationScenario,
    merchant_categories: tuple[MerchantCategory, ...],
) -> DataFrame:
    """Build a scenario's merchants, then their changes."""
    merchants = MerchantPopulation(scenario, merchant_categories).build_merchants(spark)
    timeline = MerchantTimeline(scenario, BusinessCalendar(spark), merchant_categories)
    return timeline.build_changes(timeline.build_merchant_plans(merchants))


def build_versions(
    spark: SparkSession,
    scenario: GenerationScenario,
    merchant_categories: tuple[MerchantCategory, ...],
) -> DataFrame:
    """Build a scenario's merchants, their changes, then their versions."""
    changes = build_changes(spark, scenario, merchant_categories)
    return MerchantVersionBuilder(scenario, BusinessCalendar(spark)).build_versions(
        changes
    )


@pytest.fixture(scope="module")
def changes(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> Iterator[DataFrame]:
    """Build the spec scenario's changes once, kept in memory for the module."""
    built_changes = build_changes(spark, SPEC_SCENARIO, merchant_categories).cache()
    yield built_changes
    built_changes.unpersist()


@pytest.fixture(scope="module")
def versions(
    version_builder: MerchantVersionBuilder, changes: DataFrame
) -> Iterator[DataFrame]:
    """Build the spec scenario's versions once, kept in memory for the module."""
    built_versions = version_builder.build_versions(changes).cache()
    yield built_versions
    built_versions.unpersist()


@pytest.fixture(scope="module")
def later_versions(spark: SparkSession, versions: DataFrame) -> list[Row]:
    """Collect the spec scenario's versions other than first records, with the US
    Eastern date of each."""
    eastern_date = BusinessCalendar(spark).get_eastern_date(F.col("updated_at"))
    return (
        versions.where(
            ~F.col("change_kind").isin(*[kind.value for kind in FIRST_RECORD_KINDS])
        )
        .select("extract_date", eastern_date.alias("eastern_date"))
        .collect()
    )


def collect_version_rows(versions: DataFrame) -> set[tuple[object, ...]]:
    """Collect every column of the versions, with `updated_at` as UTC text."""
    return {
        tuple(row)
        for row in versions.select(
            *[
                F.date_format(column_name, "yyyy-MM-dd HH:mm:ss").alias(column_name)
                if column_name == "updated_at"
                else F.col(column_name)
                for column_name in VERSION_COLUMNS
            ]
        ).collect()
    }


class TestMerchantVersionBuilder:
    """Tests of MerchantVersionBuilder: hand-made changes, then the spec's run."""

    def test_build_versions_carry_attributes_forward(
        self, spark: SparkSession, version_builder: MerchantVersionBuilder
    ) -> None:
        """SRC-9.1, SRC-9.2, SRC-9.5, SRC-9.6: each version holds the extract's
        columns, with all the merchant's attributes, and differs from the one
        before only in what its change sets; a suspension sets only the status."""
        changes = make_changes(
            spark,
            [
                make_first_record("mer_00412", "2025-03-02 19:21:08"),
                make_review("mer_00412", "2025-06-09 19:02:44", 0.2),
                {
                    "merchant_id": "mer_00412",
                    "updated_at": "2025-08-20 22:40:31",
                    "change_kind": ChangeKind.NAME_CORRECTION.value,
                    "legal_name": "Summit Market LLC",
                },
                {
                    "merchant_id": "mer_00412",
                    "updated_at": "2025-09-10 15:00:00",
                    "change_kind": ChangeKind.CATEGORY_CHANGE.value,
                    "mcc": "5812",
                    "segment": "restaurants",
                },
                {
                    "merchant_id": "mer_00412",
                    "updated_at": "2026-02-16 14:10:00",
                    "change_kind": ChangeKind.SUSPENSION.value,
                    "status": "suspended",
                },
                {
                    "merchant_id": "mer_00412",
                    "updated_at": "2026-04-03 20:55:12",
                    "change_kind": ChangeKind.CLOSURE.value,
                    "status": "closed",
                },
            ],
        )

        built_versions = version_builder.build_versions(changes)
        versions = collect_versions(built_versions)

        assert built_versions.columns == [*SRC_9_2_COLUMNS, "extract_date", "change_kind"]
        assert [
            (
                version.change_kind,
                version.legal_name,
                version.mcc,
                version.segment,
                version.risk_tier,
                version.reserve_rate,
                version.status,
            )
            for version in versions
        ] == [
            ("onboarding", "Summit Makret LLC", "5732", "retail", "medium",
             Decimal("0.0500"), "active"),
            ("tier_review", "Summit Makret LLC", "5732", "retail", "high",
             Decimal("0.1000"), "active"),
            ("name_correction", "Summit Market LLC", "5732", "retail", "high",
             Decimal("0.1000"), "active"),
            ("category_change", "Summit Market LLC", "5812", "restaurants", "high",
             Decimal("0.1000"), "active"),
            ("suspension", "Summit Market LLC", "5812", "restaurants", "high",
             Decimal("0.1000"), "suspended"),
            ("closure", "Summit Market LLC", "5812", "restaurants", "high",
             Decimal("0.1000"), "closed"),
        ]  # fmt: skip
        assert all(
            (
                version.account_manager_id,
                version.contact_email,
                version.onboarding_date,
            )
            == ("acm_007", "ops@summitmarket.example", date(2025, 3, 2))
            for version in versions
        )

    def test_build_versions_tier_walk(
        self, spark: SparkSession, version_builder: MerchantVersionBuilder
    ) -> None:
        """SRC-9.4, SRC-9.5, SRC-B.2: a review moves the tier one step: to medium
        from low or high, from medium up if its draw is below 0.5, down
        otherwise; a drift's raise moves it one step up; the reserve rate
        follows."""
        changes = make_changes(
            spark,
            [
                make_first_record("mer_00001", "2025-03-02 19:00:00", "low"),
                make_review("mer_00001", "2025-03-10 15:00:00", 0.9),
                make_review("mer_00001", "2025-03-17 15:00:00", 0.2),
                make_review("mer_00001", "2025-03-24 15:00:00", 0.7),
                make_review("mer_00001", "2025-03-31 15:00:00", 0.7),
                make_first_record("mer_00002", "2025-03-02 19:00:00", "high"),
                make_review("mer_00002", "2025-03-10 15:00:00", 0.2),
                make_first_record("mer_00003", "2025-03-02 19:00:00", "low"),
                make_raise("mer_00003", "2025-04-14 16:00:00"),
                make_raise("mer_00003", "2025-05-12 16:00:00"),
            ],
        )

        versions = collect_versions(version_builder.build_versions(changes))

        assert [(version.merchant_id, version.risk_tier) for version in versions] == [
            ("mer_00001", "low"),
            ("mer_00001", "medium"),
            ("mer_00001", "high"),
            ("mer_00001", "medium"),
            ("mer_00001", "low"),
            ("mer_00002", "high"),
            ("mer_00002", "medium"),
            ("mer_00003", "low"),
            ("mer_00003", "medium"),
            ("mer_00003", "high"),
        ]
        assert all(
            version.reserve_rate == RESERVE_RATE_BY_TIER[version.risk_tier]
            for version in versions
        )

    def test_build_versions_change_without_effect_dropped(
        self, spark: SparkSession, version_builder: MerchantVersionBuilder
    ) -> None:
        """SRC-9.1, SRC-B.2: a change that sets nothing new, such as a raise of a
        merchant already at high, writes no version; the report counts it."""
        changes = make_changes(
            spark,
            [
                make_first_record("mer_00001", "2025-03-02 19:00:00", "high"),
                make_raise("mer_00001", "2025-04-14 16:00:00"),
                make_review("mer_00001", "2025-04-21 15:00:00", 0.2),
            ],
        )

        built_versions = version_builder.build_versions(changes)
        versions = collect_versions(built_versions)
        report = version_builder.summarize_versions(built_versions, changes)

        assert [(version.change_kind, version.risk_tier) for version in versions] == [
            ("onboarding", "high"),
            ("tier_review", "medium"),
        ]
        assert report.info_lines == ("changes without effect: 1 (drift_tier_raise 1)",)

    def test_build_versions_same_time_in_change_kind_order(
        self, spark: SparkSession, version_builder: MerchantVersionBuilder
    ) -> None:
        """SRC-9.1: two changes at the same updated_at are applied in ChangeKind
        order, whatever their order in the changes table."""
        changes = make_changes(
            spark,
            [
                {
                    "merchant_id": "mer_00412",
                    "updated_at": "2025-08-20 22:40:31",
                    "change_kind": ChangeKind.CLOSURE.value,
                    "status": "closed",
                },
                {
                    "merchant_id": "mer_00412",
                    "updated_at": "2025-08-20 22:40:31",
                    "change_kind": ChangeKind.NAME_CORRECTION.value,
                    "legal_name": "Summit Market LLC",
                },
                make_first_record("mer_00412", "2025-03-02 19:21:08"),
            ],
        )

        versions = collect_versions(version_builder.build_versions(changes))
        by_kind = {version.change_kind: version for version in versions}

        assert (
            by_kind["name_correction"].legal_name,
            by_kind["name_correction"].status,
        ) == ("Summit Market LLC", "active")
        assert (by_kind["closure"].legal_name, by_kind["closure"].status) == (
            "Summit Market LLC",
            "closed",
        )

    def test_build_versions_extract_dates(
        self, spark: SparkSession, version_builder: MerchantVersionBuilder
    ) -> None:
        """SRC-9.7, SRC-9.9: an initial extract is in the extract of the day
        before payments start; an onboarding in that of its US Eastern date."""
        initial_extract = {
            **make_first_record("mer_00001", "2023-05-01 14:00:00"),
            "change_kind": ChangeKind.INITIAL_EXTRACT.value,
            "onboarding_date": date(2023, 5, 1),
        }
        changes = make_changes(
            spark,
            [
                initial_extract,
                make_first_record("mer_00002", "2025-03-03 03:30:00"),
            ],
        )

        versions = collect_versions(version_builder.build_versions(changes))

        assert [version.extract_date for version in versions] == [
            date(2024, 7, 3),
            date(2025, 3, 2),
        ]

    @pytest.mark.parametrize(
        ("broken_change", "expected_message"),
        [
            (
                {"risk_tier": "low"},
                "only a first record sets risk_tier, got it on a tier_review",
            ),
            ({"tier_move": "jump"}, "unknown tier move: jump"),
            ({"tier_move_draw": None}, "tier move without a draw: review"),
            (
                {"change_kind": "suspended_forever"},
                "unknown change kind: suspended_forever",
            ),
        ],
    )
    def test_build_versions_invalid_change_values_raises_error(
        self,
        spark: SparkSession,
        version_builder: MerchantVersionBuilder,
        broken_change: dict[str, object],
        expected_message: str,
    ) -> None:
        """A review the builder can't use stops the job, with what is wrong."""
        changes = make_changes(
            spark,
            [
                make_first_record("mer_00001", "2025-03-02 19:00:00"),
                {
                    **make_review("mer_00001", "2025-03-10 15:00:00", 0.2),
                    **broken_change,
                },
            ],
        )

        with pytest.raises(SparkRuntimeException, match=re.escape(expected_message)):
            version_builder.build_versions(changes).collect()

    @pytest.mark.parametrize("risk_tier", [None, "High"])
    def test_build_versions_unknown_starting_tier_raises_error(
        self,
        spark: SparkSession,
        version_builder: MerchantVersionBuilder,
        risk_tier: str | None,
    ) -> None:
        """A first record without a known tier stops the job."""
        first_record = {
            **make_first_record("mer_00001", "2025-03-02 19:00:00"),
            "risk_tier": risk_tier,
        }
        changes = make_changes(spark, [first_record])

        with pytest.raises(
            SparkRuntimeException,
            match=re.escape(f"unknown starting risk tier: {risk_tier or 'null'}"),
        ):
            version_builder.build_versions(changes).collect()

    @pytest.mark.parametrize(
        ("broken_changes", "expected_error", "expected_message"),
        [
            (
                lambda changes: changes.drop("change_kind"),
                KeyError,
                "the table has no change_kind column",
            ),
            (
                lambda changes: changes.withColumn(
                    "tier_move_draw", F.col("tier_move_draw").cast("string")
                ),
                TypeError,
                "tier_move_draw must be a double, got string",
            ),
        ],
    )
    def test_build_versions_invalid_changes_raises_error(
        self,
        spark: SparkSession,
        version_builder: MerchantVersionBuilder,
        broken_changes: Callable[[DataFrame], DataFrame],
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        """A changes table without a column, or with another type, is rejected."""
        changes = make_changes(
            spark, [make_first_record("mer_00001", "2025-03-02 19:00:00")]
        )

        with pytest.raises(expected_error, match=re.escape(expected_message)):
            version_builder.build_versions(broken_changes(changes))

    def test_build_versions_backdated_share(self, later_versions: list[Row]) -> None:
        """SRC-9.8: about 2% of changes reach the extract 1 to 3 days after their
        US Eastern date; first records never do."""
        days_late = [
            (version.extract_date - version.eastern_date).days
            for version in later_versions
        ]
        backdated_days = [days for days in days_late if days != 0]

        assert 0.01 <= len(backdated_days) / len(later_versions) <= 0.03
        assert set(backdated_days) <= {1, 2, 3}

    def test_build_versions_same_seed_same_rows(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        versions: DataFrame,
    ) -> None:
        """SRC-C.4: the same seed gives the same versions, every column alike;
        another seed, other ones."""
        original = collect_version_rows(versions)
        other_seed_scenario = GenerationScenario(
            start_date=SPEC_SCENARIO.start_date,
            end_date=SPEC_SCENARIO.end_date,
            scale=SPEC_SCENARIO.scale,
            seed=43,
            dispute_window_days=SPEC_SCENARIO.dispute_window_days,
        )

        rebuilt = collect_version_rows(
            build_versions(spark, SPEC_SCENARIO, merchant_categories)
        )
        other_seed = collect_version_rows(
            build_versions(spark, other_seed_scenario, merchant_categories)
        )

        assert rebuilt == original
        assert len(original & other_seed) / len(original) <= 0.01

    def test_summarize_versions_counts_match_versions(
        self,
        version_builder: MerchantVersionBuilder,
        changes: DataFrame,
        versions: DataFrame,
        later_versions: list[Row],
    ) -> None:
        """SRC-9.8: the report counts the backdated versions, in their range on
        the spec's run, and the changes that wrote no version."""
        dropped_rows = (
            changes.groupBy("change_kind")
            .count()
            .exceptAll(versions.groupBy("change_kind").count())
            .collect()
        )
        report = version_builder.summarize_versions(versions, changes)
        backdated_count = sum(
            version.extract_date != version.eastern_date for version in later_versions
        )

        assert report.title == "merchant versions report"
        assert dropped_rows == []
        assert report.info_lines == ("changes without effect: 0",)
        assert [check.name for check in report.count_checks] == ["backdated changes"]
        assert report.count_checks[0].actual_count == backdated_count
        assert report.count_checks[0].expected_count == pytest.approx(
            0.02 * len(later_versions)
        )
        assert report.count_checks[0].is_in_range()

    def test_summarize_versions_missing_column_raises_error(
        self,
        version_builder: MerchantVersionBuilder,
        changes: DataFrame,
        versions: DataFrame,
    ) -> None:
        """The report rejects versions without a column it reads, and changes
        without a column of their format."""
        with pytest.raises(KeyError, match="the table has no extract_date column"):
            version_builder.summarize_versions(versions.drop("extract_date"), changes)
        with pytest.raises(KeyError, match="the table has no tier_move column"):
            version_builder.summarize_versions(versions, changes.drop("tier_move"))

    def test_summarize_versions_other_changes_raises_error(
        self,
        version_builder: MerchantVersionBuilder,
        changes: DataFrame,
        versions: DataFrame,
    ) -> None:
        """The report rejects changes with fewer rows of a kind than the
        versions, which were then not built from them."""
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the versions have more rows than the changes for {'onboarding'"
            ),
        ):
            version_builder.summarize_versions(
                versions,
                changes.where(F.col("change_kind") != ChangeKind.ONBOARDING.value),
            )
