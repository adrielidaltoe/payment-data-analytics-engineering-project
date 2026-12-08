import logging
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from decimal import Decimal
from itertools import pairwise
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, Row, SparkSession

from corvella.generator.business_rules.merchant_timeline import (
    VERSION_COLUMNS,
    ChangeKind,
    CountCheck,
    MerchantTimeline,
    MerchantTimelineReport,
    list_typo_words,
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

TIER_LEVELS = {"low": 0, "medium": 1, "high": 2}

ATTRIBUTE_COLUMNS = (
    "legal_name",
    "mcc",
    "segment",
    "risk_tier",
    "reserve_rate",
    "status",
    "account_manager_id",
    "contact_email",
    "onboarding_date",
)
"""The SRC-9.2 columns a change can set."""

CHANGED_ATTRIBUTES = {
    ChangeKind.TIER_REVIEW: {"risk_tier", "reserve_rate"},
    ChangeKind.CATEGORY_CHANGE: {"mcc", "segment"},
    ChangeKind.NAME_CORRECTION: {"legal_name"},
    ChangeKind.CLOSURE: {"status"},
}
"""The attributes each kind of change may set."""

FIRST_RECORD_KINDS = {ChangeKind.INITIAL_EXTRACT, ChangeKind.ONBOARDING}

CHANGE_ORDER = {
    change_kind.value: position for position, change_kind in enumerate(ChangeKind)
}


@pytest.fixture(scope="module")
def merchant_categories(repository_root: Path) -> tuple[MerchantCategory, ...]:
    """Return the real merchant categories seed."""
    return SeedReader(repository_root / "dbt" / "seeds").get_merchant_categories()


def build_versions(
    spark: SparkSession,
    scenario: GenerationScenario,
    merchant_categories: tuple[MerchantCategory, ...],
) -> DataFrame:
    """Build a scenario's merchants, then their versions."""
    merchants = MerchantPopulation(scenario, merchant_categories).build_merchants(spark)
    timeline = MerchantTimeline(scenario, BusinessCalendar(spark), merchant_categories)
    return timeline.build_versions(merchants)


@pytest.fixture(scope="module")
def merchants(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> dict[str, Row]:
    """Build the spec scenario's merchants once, by merchant ID."""
    population = MerchantPopulation(SPEC_SCENARIO, merchant_categories)
    return {
        merchant.merchant_id: merchant
        for merchant in population.build_merchants(spark).collect()
    }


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


@pytest.fixture(scope="module")
def timeline(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> MerchantTimeline:
    """Return the timeline of the spec scenario."""
    return MerchantTimeline(SPEC_SCENARIO, BusinessCalendar(spark), merchant_categories)


@pytest.fixture(scope="module")
def versions(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> Iterator[DataFrame]:
    """Build the spec scenario's versions once, kept in memory for the module."""
    built_versions = build_versions(spark, SPEC_SCENARIO, merchant_categories).cache()
    yield built_versions
    built_versions.unpersist()


@pytest.fixture(scope="module")
def versions_by_merchant(
    spark: SparkSession, versions: DataFrame
) -> dict[str, list[Row]]:
    """Collect the spec scenario's versions, each merchant's in time order.

    Each row also holds `updated_at` as UTC text, and its US Eastern date,
    weekday (1 is Sunday, 2 Monday) and whether it falls in working hours.
    """
    calendar = BusinessCalendar(spark)
    versions = versions.select(
        *VERSION_COLUMNS,
        F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("updated_at_text"),
        calendar.get_eastern_date(F.col("updated_at")).alias("eastern_date"),
        F.dayofweek(calendar.get_eastern_date(F.col("updated_at"))).alias(
            "eastern_weekday"
        ),
        calendar.is_in_working_hours(F.col("updated_at")).alias("is_in_working_hours"),
    )
    grouped: dict[str, list[Row]] = defaultdict(list)
    for version in versions.collect():
        grouped[version.merchant_id].append(version)
    for merchant_versions in grouped.values():
        merchant_versions.sort(
            key=lambda version: (
                version.updated_at_text,
                CHANGE_ORDER[version.change_kind],
            )
        )
    return dict(grouped)


def get_live_from(version: Row) -> date:
    """Return the day the version's merchant history starts: payments start, or its
    onboarding."""
    return max(version.onboarding_date, SPEC_SCENARIO.payments_start)


def list_changes(
    versions_by_merchant: dict[str, list[Row]], change_kind: ChangeKind
) -> list[tuple[Row, Row]]:
    """List each version of `change_kind` with the version before it."""
    return [
        (previous, version)
        for merchant_versions in versions_by_merchant.values()
        for previous, version in pairwise(merchant_versions)
        if version.change_kind == change_kind.value
    ]


class TestMerchantTimeline:
    """Tests of MerchantTimeline, on the spec's scenario at 1%."""

    def test_build_versions_first_record_per_merchant(
        self, versions_by_merchant: dict[str, list[Row]], merchants: dict[str, Row]
    ) -> None:
        """SRC-9.7, SRC-9.9: each merchant's first record is in the initial extract
        if it was live when payments start, otherwise in its onboarding day's
        extract, with the onboarding time as updated_at."""
        payments_start = SPEC_SCENARIO.payments_start
        first_records = [versions[0] for versions in versions_by_merchant.values()]
        first_kinds = Counter(record.change_kind for record in first_records)

        assert set(versions_by_merchant) == set(merchants)
        assert first_kinds == {"initial_extract": 300, "onboarding": 850}
        assert all(
            version.change_kind not in FIRST_RECORD_KINDS
            for versions in versions_by_merchant.values()
            for version in versions[1:]
        )
        for record in first_records:
            assert record.eastern_date == record.onboarding_date
            assert record.status == "active"
            if record.change_kind == ChangeKind.INITIAL_EXTRACT:
                assert record.onboarding_date < payments_start
                assert record.extract_date == payments_start - timedelta(days=1)
            else:
                assert record.onboarding_date >= payments_start
                assert record.extract_date == record.eastern_date

    def test_build_versions_carry_attributes_forward(
        self, versions_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.1, SRC-9.6: each version holds all the merchant's attributes and
        differs from the one before only in what its change sets."""
        for merchant_versions in versions_by_merchant.values():
            assert all(
                getattr(version, column_name) is not None
                for version in merchant_versions
                for column_name in ATTRIBUTE_COLUMNS
            )
            for previous, version in pairwise(merchant_versions):
                changed = {
                    column_name
                    for column_name in ATTRIBUTE_COLUMNS
                    if getattr(previous, column_name) != getattr(version, column_name)
                }
                allowed = CHANGED_ATTRIBUTES[ChangeKind(version.change_kind)]
                assert changed, version
                assert changed <= allowed, version

    def test_build_versions_tier_reviews_on_mondays(
        self, versions_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.4, SRC-9.5: reviews on Mondays in working hours move the tier one
        step, about 1% of merchants a week, and the reserve rate follows."""
        reviews = list_changes(versions_by_merchant, ChangeKind.TIER_REVIEW)
        review_weeks = (SPEC_SCENARIO.end_date - SPEC_SCENARIO.payments_start).days / 7

        assert 2 <= len(reviews) / review_weeks <= 7
        for previous, review in reviews:
            assert review.eastern_weekday == 2
            assert review.is_in_working_hours
            level_change = TIER_LEVELS[review.risk_tier] - TIER_LEVELS[previous.risk_tier]
            assert abs(level_change) == 1
        assert all(
            version.reserve_rate == RESERVE_RATE_BY_TIER[version.risk_tier]
            for versions in versions_by_merchant.values()
            for version in versions
        )

    def test_build_versions_closures_match_portfolio(
        self, versions_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.3: about 750 closures, so about 400 merchants are active at the
        end; a closed merchant has no later change."""
        closures = list_changes(versions_by_merchant, ChangeKind.CLOSURE)
        active_at_end = [
            versions
            for versions in versions_by_merchant.values()
            if versions[-1].status == "active"
        ]

        assert 650 <= len(closures) <= 850
        assert 350 <= len(active_at_end) <= 450
        for versions in versions_by_merchant.values():
            statuses = [version.status for version in versions]
            if "closed" in statuses:
                assert statuses.index("closed") == len(statuses) - 1

    def test_build_versions_category_changes(
        self,
        versions_by_merchant: dict[str, list[Row]],
        merchant_categories: tuple[MerchantCategory, ...],
    ) -> None:
        """SRC-9.5: 5 merchants move to an MCC of another segment, on a business
        day in working hours, at least 90 days into their history and while
        active, the segment following."""
        segment_by_mcc = {
            category.mcc: category.segment for category in merchant_categories
        }
        changes = list_changes(versions_by_merchant, ChangeKind.CATEGORY_CHANGE)

        assert len(changes) == 5
        for previous, change in changes:
            assert change.segment != previous.segment
            assert segment_by_mcc[change.mcc] == change.segment
            assert change.is_in_working_hours
            assert previous.status == "active"
            assert change.eastern_date >= get_live_from(change) + timedelta(days=90)

    def test_build_versions_name_corrections(
        self, versions_by_merchant: dict[str, list[Row]], merchants: dict[str, Row]
    ) -> None:
        """SRC-9.6: 10 merchants start with two adjacent letters of their name
        swapped, and a fix 30 to 180 days into their history (moved off a
        weekend) restores task 12's name."""
        corrections = list_changes(versions_by_merchant, ChangeKind.NAME_CORRECTION)

        assert len(corrections) == 10
        for previous, correction in corrections:
            first_record = versions_by_merchant[correction.merchant_id][0]
            assert correction.legal_name == merchants[correction.merchant_id].legal_name
            assert previous.legal_name == first_record.legal_name
            assert (
                first_record.legal_name.split(" ")[1:]
                == (correction.legal_name.split(" ")[1:])
            )
            first_word = first_record.legal_name.split(" ")[0]
            assert first_word in list_typo_words(correction.legal_name.split(" ")[0])
            assert correction.is_in_working_hours
            days_into_history = (correction.eastern_date - get_live_from(correction)).days
            assert 30 <= days_into_history <= 182
        corrected_merchant_ids = {correction.merchant_id for _, correction in corrections}
        assert all(
            versions[0].legal_name == merchants[merchant_id].legal_name
            for merchant_id, versions in versions_by_merchant.items()
            if merchant_id not in corrected_merchant_ids
        )

    def test_build_versions_backdated_share(
        self, versions_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.8: about 2% of changes reach the extract 1 to 3 days after their
        US Eastern date; first records never do."""
        changes = [
            version
            for versions in versions_by_merchant.values()
            for version in versions
            if version.change_kind not in FIRST_RECORD_KINDS
        ]
        days_late = [
            (change.extract_date - change.eastern_date).days for change in changes
        ]
        backdated_days = [days for days in days_late if days != 0]

        assert 0.01 <= len(backdated_days) / len(changes) <= 0.03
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
        timeline: MerchantTimeline,
        versions: DataFrame,
        versions_by_merchant: dict[str, list[Row]],
    ) -> None:
        """SRC-9.3, SRC-9.5, SRC-9.6, SRC-9.8: the report counts what the versions
        hold, and every count of the spec's run is in its range."""
        report = timeline.summarize_versions(versions)
        checks = {check.name: check for check in report.count_checks}
        kinds = Counter(
            version.change_kind
            for merchant_versions in versions_by_merchant.values()
            for version in merchant_versions
        )
        backdated_count = sum(
            version.extract_date != version.eastern_date
            for merchant_versions in versions_by_merchant.values()
            for version in merchant_versions[1:]
        )

        assert (report.initial_extract_count, report.onboarding_count) == (300, 850)
        assert checks["closures"].actual_count == kinds["closure"]
        assert checks["active at end"].actual_count == 1150 - kinds["closure"]
        assert checks["tier reviews"].actual_count == kinds["tier_review"]
        assert checks["backdated changes"].actual_count == backdated_count
        assert checks["category changes"].actual_count == 5
        assert checks["name corrections"].actual_count == 10
        assert checks["closures"].expected_count == pytest.approx(750, abs=50)
        assert all(check.is_in_range() for check in report.count_checks)
        assert report.list_lines()[0] == (
            "first records: 300 initial extract, 850 onboarding"
        )
        assert report.list_lines()[-1] == "name corrections: 10 (expected 10) ok"

    def test_summarize_versions_too_few_picks_raises_error(
        self, timeline: MerchantTimeline, versions: DataFrame
    ) -> None:
        without_category_changes = versions.where(
            F.col("change_kind") != ChangeKind.CATEGORY_CHANGE.value
        )

        with pytest.raises(
            ValueError,
            match=re.escape(
                "the versions have 0 category changes, expected 5; "
                "too few merchants qualify"
            ),
        ):
            timeline.summarize_versions(without_category_changes)

    def test_summarize_versions_missing_column_raises_error(
        self, timeline: MerchantTimeline, versions: DataFrame
    ) -> None:
        with pytest.raises(KeyError, match="the table has no change_kind column"):
            timeline.summarize_versions(versions.drop("change_kind"))

    @pytest.mark.parametrize(
        ("broken_merchants", "expected_error", "expected_message"),
        [
            (
                lambda merchants: merchants.drop("size_weight"),
                KeyError,
                "the table has no size_weight column",
            ),
            (
                lambda merchants: merchants.withColumn(
                    "onboarding_date", F.col("onboarding_date").cast("string")
                ),
                TypeError,
                "onboarding_date must be a date, got string",
            ),
        ],
    )
    def test_build_versions_invalid_merchants_raises_error(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        broken_merchants: Callable[[DataFrame], DataFrame],
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        merchants = MerchantPopulation(
            SPEC_SCENARIO, merchant_categories
        ).build_merchants(spark)
        timeline = MerchantTimeline(
            SPEC_SCENARIO, BusinessCalendar(spark), merchant_categories
        )

        with pytest.raises(expected_error, match=re.escape(expected_message)):
            timeline.build_versions(broken_merchants(merchants))

    def test_build_versions_unknown_name_word_raises_error(
        self, spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
    ) -> None:
        merchants = MerchantPopulation(
            SPEC_SCENARIO, merchant_categories
        ).build_merchants(spark)
        renamed_merchants = merchants.withColumn("legal_name", F.lit("Acme Market LLC"))
        timeline = MerchantTimeline(
            SPEC_SCENARIO, BusinessCalendar(spark), merchant_categories
        )

        with pytest.raises(
            SparkRuntimeException,
            match="legal name does not start with a known word: Acme Market LLC",
        ):
            timeline.build_versions(renamed_merchants).collect()


class TestListTypoWords:
    """Tests of list_typo_words."""

    def test_list_typo_words_swaps_adjacent_different_letters(self) -> None:
        """SRC-9.6: each typo swaps two adjacent, different letters, never the first."""
        assert list_typo_words("Summit") == ["Smumit", "Sumimt", "Summti"]

    def test_list_typo_words_no_letters_to_swap_raises_error(self) -> None:
        with pytest.raises(
            ValueError, match="word 'Aoo' has no two adjacent letters to swap"
        ):
            list_typo_words("Aoo")


class TestMerchantTimelineReport:
    """Tests of MerchantTimelineReport."""

    def test_write_to_log_out_of_range_logs_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        report = MerchantTimelineReport(
            initial_extract_count=300,
            onboarding_count=850,
            count_checks=(
                CountCheck("closures", 728, 751.2, 690.4, 812.0),
                CountCheck("tier reviews", 900, 430.0, 347.0, 513.0),
            ),
        )
        logger = logging.getLogger("test_merchant_timeline")

        with caplog.at_level(logging.INFO, logger=logger.name):
            report.write_to_log(logger)

        assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
            (logging.INFO, "merchant versions report"),
            (logging.INFO, "first records: 300 initial extract, 850 onboarding"),
            (logging.INFO, "closures: 728 (expected 751, range 690 to 812) ok"),
            (
                logging.WARNING,
                "tier reviews: 900 (expected 430, range 347 to 513) OUT OF RANGE",
            ),
        ]
