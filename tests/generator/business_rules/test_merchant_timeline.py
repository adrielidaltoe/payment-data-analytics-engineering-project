import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, Row, SparkSession

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    FIRST_RECORD_KINDS,
    ChangeKind,
    TierMove,
)
from corvella.generator.business_rules.merchant_timeline import (
    MerchantTimeline,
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

ATTRIBUTE_COLUMNS = (
    "legal_name",
    "mcc",
    "segment",
    "risk_tier",
    "status",
    "account_manager_id",
    "contact_email",
    "onboarding_date",
)
"""The attributes a first record sets."""

SET_COLUMNS = {
    ChangeKind.TIER_REVIEW: {"tier_move", "tier_move_draw"},
    ChangeKind.CATEGORY_CHANGE: {"mcc", "segment"},
    ChangeKind.NAME_CORRECTION: {"legal_name"},
    ChangeKind.CLOSURE: {"status"},
}
"""The columns each kind of change other than a first record sets."""

CHANGE_ORDER = {
    change_kind.value: position for position, change_kind in enumerate(ChangeKind)
}


@pytest.fixture(scope="module")
def merchant_categories(repository_root: Path) -> tuple[MerchantCategory, ...]:
    """Return the real merchant categories seed."""
    return SeedReader(repository_root / "dbt" / "seeds").get_merchant_categories()


def build_changes(
    spark: SparkSession,
    scenario: GenerationScenario,
    merchant_categories: tuple[MerchantCategory, ...],
) -> DataFrame:
    """Build a scenario's merchants, their plans, then their changes."""
    merchants = MerchantPopulation(scenario, merchant_categories).build_merchants(spark)
    timeline = MerchantTimeline(scenario, BusinessCalendar(spark), merchant_categories)
    return timeline.build_changes(timeline.build_merchant_plans(merchants))


def collect_change_rows(changes: DataFrame) -> set[tuple[object, ...]]:
    """Collect every column of the changes, with `updated_at` as UTC text."""
    return {
        tuple(row)
        for row in changes.select(
            *[
                F.date_format(column_name, "yyyy-MM-dd HH:mm:ss").alias(column_name)
                if column_name == "updated_at"
                else F.col(column_name)
                for column_name in CHANGE_COLUMN_TYPES
            ]
        ).collect()
    }


def get_live_from(onboarding_date: date) -> date:
    """Return the day a merchant's history starts: payments start, or its onboarding."""
    return max(onboarding_date, SPEC_SCENARIO.payments_start)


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


@pytest.fixture(scope="module")
def timeline(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> MerchantTimeline:
    """Return the timeline of the spec scenario."""
    return MerchantTimeline(SPEC_SCENARIO, BusinessCalendar(spark), merchant_categories)


@pytest.fixture(scope="module")
def merchant_plans(
    spark: SparkSession,
    merchant_categories: tuple[MerchantCategory, ...],
    timeline: MerchantTimeline,
) -> Iterator[DataFrame]:
    """Build the spec scenario's merchant plans once, kept in memory for the module."""
    merchants = MerchantPopulation(SPEC_SCENARIO, merchant_categories).build_merchants(
        spark
    )
    built_plans = timeline.build_merchant_plans(merchants).cache()
    yield built_plans
    built_plans.unpersist()


@pytest.fixture(scope="module")
def changes(timeline: MerchantTimeline, merchant_plans: DataFrame) -> Iterator[DataFrame]:
    """Build the spec scenario's changes once, kept in memory for the module."""
    built_changes = timeline.build_changes(merchant_plans).cache()
    yield built_changes
    built_changes.unpersist()


@pytest.fixture(scope="module")
def changes_by_merchant(spark: SparkSession, changes: DataFrame) -> dict[str, list[Row]]:
    """Collect the spec scenario's changes, each merchant's in time order.

    Each row also holds its US Eastern date, weekday (1 is Sunday, 2 Monday)
    and whether it falls in working hours.
    """
    calendar = BusinessCalendar(spark)
    eastern_date = calendar.get_eastern_date(F.col("updated_at"))
    rows = changes.select(
        *CHANGE_COLUMN_TYPES,
        F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("updated_at_text"),
        eastern_date.alias("eastern_date"),
        F.dayofweek(eastern_date).alias("eastern_weekday"),
        calendar.is_in_working_hours(F.col("updated_at")).alias("is_in_working_hours"),
    ).collect()
    grouped: dict[str, list[Row]] = defaultdict(list)
    for change in rows:
        grouped[change.merchant_id].append(change)
    for merchant_changes in grouped.values():
        merchant_changes.sort(
            key=lambda change: (change.updated_at_text, CHANGE_ORDER[change.change_kind])
        )
    return dict(grouped)


def list_changes(
    changes_by_merchant: dict[str, list[Row]], change_kind: ChangeKind
) -> list[Row]:
    """List the changes of `change_kind`."""
    return [
        change
        for merchant_changes in changes_by_merchant.values()
        for change in merchant_changes
        if change.change_kind == change_kind.value
    ]


class TestMerchantTimeline:
    """Tests of MerchantTimeline, on the spec's scenario at 1%."""

    def test_build_changes_first_record_per_merchant(
        self, changes_by_merchant: dict[str, list[Row]], merchants: dict[str, Row]
    ) -> None:
        """SRC-9.7, SRC-9.9: each merchant's first record is an initial extract
        if it was live when payments start, otherwise an onboarding, with the
        onboarding time as updated_at and all its starting attributes."""
        payments_start = SPEC_SCENARIO.payments_start
        first_records = [changes[0] for changes in changes_by_merchant.values()]

        assert set(changes_by_merchant) == set(merchants)
        assert Counter(record.change_kind for record in first_records) == {
            "initial_extract": 300,
            "onboarding": 850,
        }
        assert all(
            change.change_kind not in FIRST_RECORD_KINDS
            for changes in changes_by_merchant.values()
            for change in changes[1:]
        )
        for record in first_records:
            merchant = merchants[record.merchant_id]
            assert all(
                getattr(record, column_name) is not None
                for column_name in ATTRIBUTE_COLUMNS
            )
            assert record.eastern_date == record.onboarding_date
            assert record.status == "active"
            assert record.risk_tier == merchant.starting_risk_tier
            assert (record.mcc, record.segment) == (merchant.mcc, merchant.segment)
            if record.change_kind == ChangeKind.INITIAL_EXTRACT:
                assert record.onboarding_date < payments_start
            else:
                assert record.onboarding_date >= payments_start

    def test_build_changes_set_only_their_columns(
        self, changes: DataFrame, changes_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.1: the changes have the changes format, and each change other
        than a first record sets only what its kind sets."""
        assert {field.name: field.dataType for field in changes.schema.fields} == (
            CHANGE_COLUMN_TYPES
        )
        for merchant_changes in changes_by_merchant.values():
            for change in merchant_changes[1:]:
                set_columns = {
                    column_name
                    for column_name in CHANGE_COLUMN_TYPES
                    if getattr(change, column_name) is not None
                } - {"merchant_id", "updated_at", "change_kind"}
                assert set_columns == SET_COLUMNS[ChangeKind(change.change_kind)]

    def test_build_changes_tier_reviews_on_mondays(
        self, changes_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.5: reviews on Mondays in working hours, about 1% of merchants a
        week, each a review move with its direction draw."""
        reviews = list_changes(changes_by_merchant, ChangeKind.TIER_REVIEW)
        review_weeks = (SPEC_SCENARIO.end_date - SPEC_SCENARIO.payments_start).days / 7

        assert 2 <= len(reviews) / review_weeks <= 7
        for review in reviews:
            assert review.eastern_weekday == 2
            assert review.is_in_working_hours
            assert review.tier_move == TierMove.REVIEW
            assert 0 <= review.tier_move_draw < 1
        draws_below_half = sum(review.tier_move_draw < 0.5 for review in reviews)
        assert 0.4 <= draws_below_half / len(reviews) <= 0.6

    def test_build_changes_closures_match_portfolio(
        self, changes_by_merchant: dict[str, list[Row]]
    ) -> None:
        """SRC-9.3: about 750 closures, so about 400 merchants are active at the
        end; a closed merchant has no later change."""
        closures = list_changes(changes_by_merchant, ChangeKind.CLOSURE)

        assert 650 <= len(closures) <= 850
        assert 350 <= len(changes_by_merchant) - len(closures) <= 450
        for merchant_changes in changes_by_merchant.values():
            kinds = [change.change_kind for change in merchant_changes]
            if ChangeKind.CLOSURE in kinds:
                assert kinds.count(ChangeKind.CLOSURE) == 1
                assert kinds[-1] == ChangeKind.CLOSURE

    def test_build_changes_category_changes(
        self,
        changes_by_merchant: dict[str, list[Row]],
        merchants: dict[str, Row],
        merchant_categories: tuple[MerchantCategory, ...],
    ) -> None:
        """SRC-9.5: 5 merchants move to an MCC of another segment, on a business
        day in working hours, at least 90 days into their history and while
        active, the segment following."""
        segment_by_mcc = {
            category.mcc: category.segment for category in merchant_categories
        }
        category_changes = list_changes(changes_by_merchant, ChangeKind.CATEGORY_CHANGE)

        assert len(category_changes) == 5
        for change in category_changes:
            merchant = merchants[change.merchant_id]
            assert change.segment != merchant.segment
            assert segment_by_mcc[change.mcc] == change.segment
            assert change.is_in_working_hours
            assert change.eastern_date >= get_live_from(
                merchant.onboarding_date
            ) + timedelta(days=90)

    def test_build_changes_name_corrections(
        self, changes_by_merchant: dict[str, list[Row]], merchants: dict[str, Row]
    ) -> None:
        """SRC-9.6: 10 merchants start with two adjacent letters of their name
        swapped, and a fix 30 to 180 days into their history (moved off a
        weekend) restores task 12's name."""
        corrections = list_changes(changes_by_merchant, ChangeKind.NAME_CORRECTION)

        assert len(corrections) == 10
        for correction in corrections:
            merchant = merchants[correction.merchant_id]
            first_record = changes_by_merchant[correction.merchant_id][0]
            assert correction.legal_name == merchant.legal_name
            assert (
                first_record.legal_name.split(" ")[1:]
                == (correction.legal_name.split(" ")[1:])
            )
            first_word = first_record.legal_name.split(" ")[0]
            assert first_word in list_typo_words(correction.legal_name.split(" ")[0])
            assert correction.is_in_working_hours
            days_into_history = (
                correction.eastern_date - get_live_from(merchant.onboarding_date)
            ).days
            assert 30 <= days_into_history <= 182
        corrected_merchant_ids = {correction.merchant_id for correction in corrections}
        assert all(
            changes[0].legal_name == merchants[merchant_id].legal_name
            for merchant_id, changes in changes_by_merchant.items()
            if merchant_id not in corrected_merchant_ids
        )

    def test_build_changes_same_seed_same_rows(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        changes: DataFrame,
    ) -> None:
        """SRC-C.4: the same seed gives the same changes, every column alike;
        another seed, other ones."""
        original = collect_change_rows(changes)
        other_seed_scenario = GenerationScenario(
            start_date=SPEC_SCENARIO.start_date,
            end_date=SPEC_SCENARIO.end_date,
            scale=SPEC_SCENARIO.scale,
            seed=43,
            dispute_window_days=SPEC_SCENARIO.dispute_window_days,
        )

        rebuilt = collect_change_rows(
            build_changes(spark, SPEC_SCENARIO, merchant_categories)
        )
        other_seed = collect_change_rows(
            build_changes(spark, other_seed_scenario, merchant_categories)
        )

        assert rebuilt == original
        assert len(original & other_seed) / len(original) <= 0.01

    def test_summarize_changes_counts_match_changes(
        self,
        timeline: MerchantTimeline,
        changes: DataFrame,
        changes_by_merchant: dict[str, list[Row]],
    ) -> None:
        """SRC-9.3, SRC-9.5, SRC-9.6: the report counts what the changes hold,
        and every count of the spec's run is in its range."""
        report = timeline.summarize_changes(changes)
        checks = {check.name: check for check in report.count_checks}
        kinds = Counter(
            change.change_kind
            for merchant_changes in changes_by_merchant.values()
            for change in merchant_changes
        )

        assert report.title == "merchant changes report"
        assert report.info_lines == (
            "first records: 300 initial extract, 850 onboarding",
        )
        assert checks["closures"].actual_count == kinds["closure"]
        assert checks["active at end"].actual_count == 1150 - kinds["closure"]
        assert checks["tier reviews"].actual_count == kinds["tier_review"]
        assert checks["category changes"].actual_count == 5
        assert checks["name corrections"].actual_count == 10
        assert checks["closures"].expected_count == pytest.approx(750, abs=50)
        assert all(check.is_in_range() for check in report.count_checks)
        assert report.list_lines()[-1] == "name corrections: 10 (expected 10) ok"

    def test_summarize_changes_too_few_picks_raises_error(
        self, timeline: MerchantTimeline, changes: DataFrame
    ) -> None:
        """Fewer category changes than asked for stop the report."""
        without_category_changes = changes.where(
            F.col("change_kind") != ChangeKind.CATEGORY_CHANGE.value
        )

        with pytest.raises(
            ValueError,
            match=re.escape(
                "the changes have 0 category changes, expected 5; "
                "too few merchants qualify"
            ),
        ):
            timeline.summarize_changes(without_category_changes)

    def test_summarize_changes_missing_column_raises_error(
        self, timeline: MerchantTimeline, changes: DataFrame
    ) -> None:
        """The report rejects changes without a column it reads."""
        with pytest.raises(KeyError, match="the table has no change_kind column"):
            timeline.summarize_changes(changes.drop("change_kind"))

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
    def test_build_merchant_plans_invalid_merchants_raises_error(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        timeline: MerchantTimeline,
        broken_merchants: Callable[[DataFrame], DataFrame],
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        """Merchants without a column of task 12's table, or with another type,
        are rejected."""
        merchants = MerchantPopulation(
            SPEC_SCENARIO, merchant_categories
        ).build_merchants(spark)

        with pytest.raises(expected_error, match=re.escape(expected_message)):
            timeline.build_merchant_plans(broken_merchants(merchants))

    def test_build_changes_missing_column_raises_error(
        self, timeline: MerchantTimeline, merchant_plans: DataFrame
    ) -> None:
        """Merchant plans without a column of the plans are rejected."""
        with pytest.raises(KeyError, match="the table has no closure_date column"):
            timeline.build_changes(merchant_plans.drop("closure_date"))

    def test_build_changes_unknown_name_word_raises_error(
        self, spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
    ) -> None:
        """A legal name whose first word has no typos stops the job."""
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
            timeline.build_changes(
                timeline.build_merchant_plans(renamed_merchants)
            ).collect()


class TestListTypoWords:
    """Tests of list_typo_words."""

    def test_list_typo_words_swaps_adjacent_different_letters(self) -> None:
        """SRC-9.6: each typo swaps two adjacent, different letters, never the first."""
        assert list_typo_words("Summit") == ["Smumit", "Sumimt", "Summti"]

    def test_list_typo_words_no_letters_to_swap_raises_error(self) -> None:
        """A word with no two adjacent, different letters is rejected."""
        with pytest.raises(
            ValueError, match="word 'Aoo' has no two adjacent letters to swap"
        ):
            list_typo_words("Aoo")
