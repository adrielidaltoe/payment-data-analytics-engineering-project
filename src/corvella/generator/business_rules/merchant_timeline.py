"""The ordinary life of every merchant, as changes (SRC-9.3, SRC-9.5 to SRC-9.7, SRC-9.9).

`MerchantTimeline` takes the merchants as they go live (task 12's table) and
plans what happens to them afterwards: when each closes, which Mondays Risk
moves its tier, who gets a category change or a typo fix. It delivers the
merchant plans, then the changes, one row per event holding only what it sets
(`merchant_changes.py`). The version builder turns the changes into versions.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DataType, DateType, StringType, TimestampType

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    ChangeKind,
    TierMove,
)
from corvella.generator.business_rules.merchants import (
    MERCHANT_COLUMN_TYPES,
    NAME_WORDS,
    group_mccs_by_segment,
    pick_merchants,
)
from corvella.generator.core.calendar import (
    WORKING_HOURS_END_SECONDS,
    WORKING_HOURS_START_SECONDS,
    BusinessCalendar,
)
from corvella.generator.core.checks import check_column_type
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_random_count_check,
    build_share_count_check,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.reference.seed_reader import MerchantCategory
from corvella.generator.scenario import GenerationScenario

DAILY_CLOSURE_CHANCE = 0.0024
"""Chance that a live merchant closes on a given day. With 300 merchants at the
start and one new a day, it gives about 0.9 closures a day and 400 merchants
live at the end of the spec's window (SRC-9.3)."""

WEEKLY_REVIEW_SHARE = 0.01
"""Share of live merchants whose tier moves at each Monday review (SRC-9.5)."""

FULL_SCALE_CATEGORY_CHANGES = 500
"""Merchants changing segment and MCC over the history at full scale (5 at 1%)."""

CATEGORY_CHANGE_MIN_DAYS_LIVE = 90
"""A merchant changes category only after this many days of history."""

FULL_SCALE_NAME_CORRECTIONS = 1000
"""Legal names with a typo fixed over the history at full scale (10 at 1%)."""

NAME_CORRECTION_FIRST_DAY = 30
"""The earliest day, after the merchant's history starts, a typo is fixed."""

NAME_CORRECTION_LAST_DAY = 180
"""The latest day, after the merchant's history starts, a typo is fixed."""

MERCHANT_PLAN_COLUMN_TYPES: dict[str, DataType] = {
    **MERCHANT_COLUMN_TYPES,
    "live_from": DateType(),
    "closure_date": DateType(),
    "active_until": DateType(),
    "category_change_date": DateType(),
    "name_correction_date": DateType(),
}
"""The columns of the merchant plans: task 12's, then each merchant's live
period and the days of its picked changes."""

_REPORT_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "onboarding_date": DateType(),
    "updated_at": TimestampType(),
    "change_kind": StringType(),
}
"""The columns of the changes table that the report reads, with their types."""


@dataclass(frozen=True)
class _ChangeTotals:
    """The totals the changes report is built from, over all merchants.

    Attributes:
        change_counts: The number of changes of each `ChangeKind` value.
        merchant_count: The number of merchants.
        reviewable_monday_count: Mondays on which a merchant could be reviewed,
            summed over merchants.
        expected_closure_count: The sum of each merchant's chance of closing.
        closure_variance: The variance of the number of closures.
    """

    change_counts: dict[str, int]
    merchant_count: int
    reviewable_monday_count: int
    expected_closure_count: float
    closure_variance: float


class MerchantTimeline:
    """Plans the ordinary life of every merchant, and builds its changes.

    Example:
        timeline = MerchantTimeline(scenario, calendar, seeds.get_merchant_categories())
        merchant_plans = timeline.build_merchant_plans(merchants)
        changes = timeline.build_changes(merchant_plans)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        merchant_categories: Sequence[MerchantCategory],
    ) -> None:
        """Create the timeline of one run.

        Args:
            scenario: The run's settings: its window, scale and seed.
            calendar: The business calendar, to place changes in US Eastern time.
            merchant_categories: The `merchant_categories` seed's rows, for the
                category changes.

        Raises:
            ValueError: If a category's segment is not a known segment, or a
                segment has no category.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._mccs_by_segment = group_mccs_by_segment(merchant_categories)
        self._random_values = RandomValueGenerator(scenario)

    def count_category_changes(self) -> int:
        """Count the merchants that change segment and MCC (5 at 1%)."""
        return self._scenario.scale_count(FULL_SCALE_CATEGORY_CHANGES)

    def count_name_corrections(self) -> int:
        """Count the legal names with a typo fixed (10 at 1%)."""
        return self._scenario.scale_count(FULL_SCALE_NAME_CORRECTIONS)

    def build_merchant_plans(self, merchants: DataFrame) -> DataFrame:
        """Plan each merchant's live period and its rare changes.

        Args:
            merchants: Task 12's table, one row per merchant as it goes live.

        Returns:
            One row per merchant, with the columns of
            `MERCHANT_PLAN_COLUMN_TYPES`. Spark computes nothing yet.

        Raises:
            KeyError: If `merchants` lacks a column of task 12's table.
            TypeError: If one of its columns has another type.
        """
        self._check_merchants(merchants)
        return (
            merchants.transform(self._add_live_period)
            .transform(self._add_category_change_dates)
            .transform(self._add_name_correction_dates)
        )

    def build_changes(self, merchant_plans: DataFrame) -> DataFrame:
        """Build one row per change of each merchant, from its plan.

        Args:
            merchant_plans: The table `build_merchant_plans` returned.

        Returns:
            The changes, in the `CHANGE_COLUMN_TYPES` format: first records,
            tier reviews, category changes, name corrections and closures.
            Spark computes nothing yet.

        Raises:
            KeyError: If `merchant_plans` lacks a column of
                `MERCHANT_PLAN_COLUMN_TYPES`.
            TypeError: If one of its columns has another type.
        """
        for column_name, column_type in MERCHANT_PLAN_COLUMN_TYPES.items():
            check_column_type(merchant_plans, column_name, column_type)
        change_tables = [
            self._build_first_records(merchant_plans),
            self._build_tier_reviews(merchant_plans),
            self._build_category_changes(merchant_plans),
            self._build_name_corrections(merchant_plans),
            self._build_closures(merchant_plans),
        ]
        changes = reduce(
            lambda all_changes, more_changes: all_changes.unionByName(
                more_changes, allowMissingColumns=True
            ),
            change_tables,
        )
        return changes.select(
            *[
                F.col(column_name).cast(column_type).alias(column_name)
                for column_name, column_type in CHANGE_COLUMN_TYPES.items()
            ]
        )

    def summarize_changes(self, changes: DataFrame) -> CountReport:
        """Count what the changes hold, next to what the scenario expects.

        It runs one Spark job, which computes the changes, and the plans they
        come from, unless they are cached or saved: cache or save them before
        calling it and `build_versions`, so they are computed once.

        Args:
            changes: The table `build_changes` returned.

        Returns:
            The "merchant changes report". Random counts out of their range are
            only flagged in it.

        Raises:
            KeyError: If `changes` lacks a column the report needs.
            TypeError: If one of those columns has another type.
            ValueError: If there are fewer category changes or name corrections
                than asked for, because too few merchants qualify.
        """
        for column_name, column_type in _REPORT_COLUMN_TYPES.items():
            check_column_type(changes, column_name, column_type)
        totals = self._count_changes(changes)
        exact_checks = (
            build_exact_count_check(
                "category changes",
                totals.change_counts[ChangeKind.CATEGORY_CHANGE.value],
                self.count_category_changes(),
            ),
            build_exact_count_check(
                "name corrections",
                totals.change_counts[ChangeKind.NAME_CORRECTION.value],
                self.count_name_corrections(),
            ),
        )
        for exact_check in exact_checks:
            if exact_check.actual_count < exact_check.expected_count:
                raise ValueError(
                    f"the changes have {exact_check.actual_count} {exact_check.name}, "
                    f"expected {exact_check.expected_count:.0f}; "
                    f"too few merchants qualify"
                )
        closure_count = totals.change_counts[ChangeKind.CLOSURE.value]
        random_checks = (
            build_random_count_check(
                "closures",
                closure_count,
                totals.expected_closure_count,
                totals.closure_variance,
            ),
            build_random_count_check(
                "active at end",
                totals.merchant_count - closure_count,
                totals.merchant_count - totals.expected_closure_count,
                totals.closure_variance,
            ),
            build_share_count_check(
                "tier reviews",
                totals.change_counts[ChangeKind.TIER_REVIEW.value],
                totals.reviewable_monday_count,
                WEEKLY_REVIEW_SHARE,
            ),
        )
        first_records_line = (
            "first records: "
            f"{totals.change_counts[ChangeKind.INITIAL_EXTRACT.value]} initial extract, "
            f"{totals.change_counts[ChangeKind.ONBOARDING.value]} onboarding"
        )
        return CountReport(
            title="merchant changes report",
            info_lines=(first_records_line,),
            count_checks=random_checks + exact_checks,
        )

    def _count_changes(self, changes: DataFrame) -> _ChangeTotals:
        """Count the changes, and work out the expected closures and reviews.

        Each merchant's chance of closing by `end_date` is
        `1 - e^(-DAILY_CLOSURE_CHANCE * days)`, over the days after its
        history starts; it is reviewable on the Mondays from the day after its
        onboarding while it is active.

        Args:
            changes: The table `build_changes` returned.

        Returns:
            The totals over all merchants.
        """
        change_kind = F.col("change_kind")
        eastern_date = self._calendar.get_eastern_date(F.col("updated_at"))
        per_merchant = changes.groupBy("merchant_id").agg(
            F.min("onboarding_date").alias("onboarding_date"),
            F.max(F.when(change_kind == ChangeKind.CLOSURE.value, eastern_date)).alias(
                "closure_date"
            ),
            *[
                F.count(F.when(change_kind == kind.value, True)).alias(kind.value)
                for kind in ChangeKind
            ],
        )
        end_date = self._scenario.end_date
        closable_days = F.datediff(F.lit(end_date), self._build_live_from())
        closure_chance = 1 - F.exp(-DAILY_CLOSURE_CHANCE * closable_days)
        per_merchant = (
            per_merchant.withColumn(
                "active_until",
                F.coalesce(F.col("closure_date"), F.lit(end_date + timedelta(days=1))),
            )
            .withColumn(
                "reviewable_mondays",
                F.size(F.filter(self._build_mondays(), _is_reviewable)),
            )
            .withColumn("closure_chance", closure_chance)
        )
        summed_columns = [
            *[kind.value for kind in ChangeKind],
            "reviewable_mondays",
        ]
        totals = per_merchant.agg(
            F.count("merchant_id").alias("merchant_count"),
            *[F.sum(column_name).alias(column_name) for column_name in summed_columns],
            F.sum("closure_chance").alias("expected_closures"),
            F.sum(F.col("closure_chance") * (1 - F.col("closure_chance"))).alias(
                "closure_variance"
            ),
        ).collect()[0]
        return _ChangeTotals(
            change_counts={
                kind.value: int(totals[kind.value] or 0) for kind in ChangeKind
            },
            merchant_count=int(totals["merchant_count"]),
            reviewable_monday_count=int(totals["reviewable_mondays"] or 0),
            expected_closure_count=float(totals["expected_closures"] or 0.0),
            closure_variance=float(totals["closure_variance"] or 0.0),
        )

    def _check_merchants(self, merchants: DataFrame) -> None:
        """Check that `merchants` has every column of task 12's table, with its type.

        Args:
            merchants: The table passed to `build_merchant_plans`.

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
        """
        for column_name, column_type in MERCHANT_COLUMN_TYPES.items():
            check_column_type(merchants, column_name, column_type)

    def _add_live_period(self, merchants: DataFrame) -> DataFrame:
        """Add when each merchant's history starts and when it closes (decision A).

        The history starts on `payments_start`, or on the onboarding date if
        later. From the next day, the merchant has a `DAILY_CLOSURE_CHANCE` of
        closing each day, so its days until closing are drawn once, as an
        exponential waiting time.

        Args:
            merchants: Task 12's merchants.

        Returns:
            `merchants` with `live_from`, `closure_date` (null if it closes after
            `end_date`) and `active_until`, the first day it is no longer active.
        """
        end_date = self._scenario.end_date
        live_from = self._build_live_from()
        closure_draw = self._random_values.draw_uniform("merchant_id", "merchant_closure")
        days_until_closure = 1 + F.floor(-F.log(1 - closure_draw) / DAILY_CLOSURE_CHANCE)
        drawn_closure_date = F.date_add(
            F.col("live_from"), days_until_closure.cast("int")
        )
        return (
            merchants.withColumn("live_from", live_from)
            .withColumn(
                "closure_date",
                F.when(drawn_closure_date <= F.lit(end_date), drawn_closure_date),
            )
            .withColumn(
                "active_until",
                F.coalesce(F.col("closure_date"), F.lit(end_date + timedelta(days=1))),
            )
        )

    def _add_category_change_dates(self, merchant_plans: DataFrame) -> DataFrame:
        """Pick the merchants that change category, and the business day they do.

        A merchant can change only after `CATEGORY_CHANGE_MIN_DAYS_LIVE` days of
        history and while it is active. The day is drawn in that period, then
        moved off a weekend; the period ends 3 days before `active_until`, so
        the move keeps it inside.

        Args:
            merchant_plans: The merchants with their live period.

        Returns:
            `merchant_plans` with `category_change_date`, null for merchants not
            picked.
        """
        first_day = F.date_add(F.col("live_from"), CATEGORY_CHANGE_MIN_DAYS_LIVE)
        last_day = F.date_sub(F.col("active_until"), 3)
        period_days = F.datediff(last_day, first_day) + 1
        day_offset = F.floor(
            self._random_values.draw_uniform("merchant_id", "merchant_category_day")
            * period_days
        )
        change_date = self._calendar.roll_to_business_day(
            F.date_add(first_day, day_offset.cast("int"))
        )
        return pick_merchants(
            merchant_plans,
            self._random_values,
            change_date,
            period_days > 0,
            "category_change_date",
            self.count_category_changes(),
        )

    def _add_name_correction_dates(self, merchant_plans: DataFrame) -> DataFrame:
        """Pick the merchants whose legal name has a typo, and the day it is fixed.

        The fix comes `NAME_CORRECTION_FIRST_DAY` to `NAME_CORRECTION_LAST_DAY`
        days after the merchant's history starts, on a business day while it is
        active.

        Args:
            merchant_plans: The merchants with their live period.

        Returns:
            `merchant_plans` with `name_correction_date`, null for merchants not
            picked.
        """
        day_offset = self._random_values.draw_integer(
            "merchant_id",
            "merchant_name_correction_day",
            NAME_CORRECTION_FIRST_DAY,
            NAME_CORRECTION_LAST_DAY,
        )
        correction_date = self._calendar.roll_to_business_day(
            F.date_add(F.col("live_from"), day_offset.cast("int"))
        )
        return pick_merchants(
            merchant_plans,
            self._random_values,
            correction_date,
            correction_date < F.col("active_until"),
            "name_correction_date",
            self.count_name_corrections(),
        )

    def _build_first_records(self, merchant_plans: DataFrame) -> DataFrame:
        """Build each merchant's first record (SRC-9.7, SRC-9.9).

        Merchants onboarded before payments start come in the initial extract,
        the others on their onboarding day. Either way `updated_at` is the
        onboarding time, from 8:00 to 20:00 US Eastern on any day. A merchant
        picked for a typo fix starts with the typo in its legal name.

        Args:
            merchant_plans: The merchants with their picked changes.

        Returns:
            One change per merchant, with all its starting attributes.
        """
        onboarding_seconds = self._random_values.draw_integer(
            "merchant_id",
            "merchant_onboarding_time",
            WORKING_HOURS_START_SECONDS,
            WORKING_HOURS_END_SECONDS - 1,
        )
        is_initial_extract = F.col("onboarding_date") < F.lit(
            self._scenario.payments_start
        )
        change_kind = F.when(is_initial_extract, F.lit(ChangeKind.INITIAL_EXTRACT.value))
        change_kind = change_kind.otherwise(F.lit(ChangeKind.ONBOARDING.value))
        legal_name = F.when(
            F.col("name_correction_date").isNotNull(), self._build_typo_name()
        ).otherwise(F.col("legal_name"))
        return merchant_plans.select(
            "merchant_id",
            self._calendar.build_utc_timestamp(
                F.col("onboarding_date"), onboarding_seconds
            ).alias("updated_at"),
            change_kind.alias("change_kind"),
            legal_name.alias("legal_name"),
            "mcc",
            "segment",
            F.col("starting_risk_tier").alias("risk_tier"),
            F.lit("active").alias("status"),
            "account_manager_id",
            "contact_email",
            "onboarding_date",
        )

    def _build_tier_reviews(self, merchant_plans: DataFrame) -> DataFrame:
        """Build the tier moves of the Monday reviews (SRC-9.5).

        Every Monday from `payments_start`, each merchant onboarded before it
        and still active has a `WEEKLY_REVIEW_SHARE` chance of moving one tier.
        Which way it moves depends on its tier then, so only the move and its
        draw are kept here; the version builder works out the tier.

        Args:
            merchant_plans: The merchants with their live period.

        Returns:
            One change per tier move, with `tier_move` and its direction draw.
        """
        review_key = ["merchant_id", "review_date"]
        review_time = self._calendar.place_in_working_hours(
            F.col("review_date"),
            self._random_values.draw_uniform(review_key, "merchant_tier_review_time"),
        )
        return (
            merchant_plans.withColumn("review_date", F.explode(self._build_mondays()))
            .where(_is_reviewable(F.col("review_date")))
            .where(
                self._random_values.draw_uniform(review_key, "merchant_tier_review")
                < WEEKLY_REVIEW_SHARE
            )
            .select(
                "merchant_id",
                review_time.alias("updated_at"),
                F.lit(ChangeKind.TIER_REVIEW.value).alias("change_kind"),
                F.lit(TierMove.REVIEW.value).alias("tier_move"),
                self._random_values.draw_uniform(
                    review_key, "merchant_tier_direction"
                ).alias("tier_move_draw"),
            )
        )

    def _build_live_from(self) -> Column:
        """Build the day a merchant's history starts: payments start, or its onboarding.

        Returns:
            A `date` column expression, from the `onboarding_date` column.
        """
        return F.greatest(F.col("onboarding_date"), F.lit(self._scenario.payments_start))

    def _build_mondays(self) -> Column:
        """Build the list of review Mondays, from `payments_start` to `end_date`.

        Returns:
            An `array<date>` column expression.
        """
        payments_start = self._scenario.payments_start
        first_monday = payments_start + timedelta(days=(7 - payments_start.weekday()) % 7)
        return F.sequence(
            F.lit(first_monday),
            F.lit(self._scenario.end_date),
            F.expr("INTERVAL 7 DAYS"),
        )

    def _build_category_changes(self, merchant_plans: DataFrame) -> DataFrame:
        """Build the category changes: an MCC of another segment (SRC-9.5, decision C).

        Args:
            merchant_plans: The merchants with their picked changes.

        Returns:
            One change per picked merchant, with its new `mcc` and `segment`.
        """
        segment = F.col("segment")
        new_mcc = F.lit(None).cast("string")
        for segment_name in self._mccs_by_segment:
            other_mccs = [
                mcc
                for other_segment, segment_mccs in self._mccs_by_segment.items()
                if other_segment != segment_name
                for mcc in segment_mccs
            ]
            position = self._random_values.draw_integer(
                "merchant_id", "merchant_new_mcc", 1, len(other_mccs)
            )
            new_mcc = F.when(
                segment == segment_name,
                F.element_at(
                    F.array(*[F.lit(mcc) for mcc in other_mccs]), position.cast("int")
                ),
            ).otherwise(new_mcc)
        segment_by_mcc = F.create_map(
            *[
                F.lit(value)
                for segment_name, segment_mccs in self._mccs_by_segment.items()
                for mcc in segment_mccs
                for value in (mcc, segment_name)
            ]
        )
        change_time = self._calendar.place_in_working_hours(
            F.col("category_change_date"),
            self._random_values.draw_uniform("merchant_id", "merchant_category_time"),
        )
        return (
            merchant_plans.where(F.col("category_change_date").isNotNull())
            .withColumn("new_mcc", new_mcc)
            .select(
                "merchant_id",
                change_time.alias("updated_at"),
                F.lit(ChangeKind.CATEGORY_CHANGE.value).alias("change_kind"),
                F.col("new_mcc").alias("mcc"),
                F.element_at(segment_by_mcc, F.col("new_mcc")).alias("segment"),
            )
        )

    def _build_name_corrections(self, merchant_plans: DataFrame) -> DataFrame:
        """Build the typo fixes: task 12's legal name restored (SRC-9.6).

        Args:
            merchant_plans: The merchants with their picked changes.

        Returns:
            One change per picked merchant, with its correct `legal_name`.
        """
        change_time = self._calendar.place_in_working_hours(
            F.col("name_correction_date"),
            self._random_values.draw_uniform(
                "merchant_id", "merchant_name_correction_time"
            ),
        )
        return merchant_plans.where(F.col("name_correction_date").isNotNull()).select(
            "merchant_id",
            change_time.alias("updated_at"),
            F.lit(ChangeKind.NAME_CORRECTION.value).alias("change_kind"),
            "legal_name",
        )

    def _build_closures(self, merchant_plans: DataFrame) -> DataFrame:
        """Build the closures, at 8:00 to 20:00 US Eastern on any day (SRC-9.3).

        Args:
            merchant_plans: The merchants with their live period.

        Returns:
            One change per merchant closing by `end_date`, with `status` closed.
        """
        closure_seconds = self._random_values.draw_integer(
            "merchant_id",
            "merchant_closure_time",
            WORKING_HOURS_START_SECONDS,
            WORKING_HOURS_END_SECONDS - 1,
        )
        return merchant_plans.where(F.col("closure_date").isNotNull()).select(
            "merchant_id",
            self._calendar.build_utc_timestamp(
                F.col("closure_date"), closure_seconds
            ).alias("updated_at"),
            F.lit(ChangeKind.CLOSURE.value).alias("change_kind"),
            F.lit("closed").alias("status"),
        )

    def _build_typo_name(self) -> Column:
        """Build the legal name with two adjacent letters of its first word swapped.

        The first letter is never moved, and only two different letters are
        swapped, so the name always changes.

        Returns:
            A `string` column expression, such as `Summit Makret LLC`.
        """
        typo_words_by_word = F.create_map(
            *[
                value
                for word in NAME_WORDS
                for value in (
                    F.lit(word),
                    F.array(*[F.lit(typo) for typo in list_typo_words(word)]),
                )
            ]
        )
        first_word = F.substring_index(F.col("legal_name"), " ", 1)
        rest_of_name = F.regexp_extract(F.col("legal_name"), r"^\S+(.*)$", 1)
        typo_words = F.try_element_at(typo_words_by_word, first_word)
        typo_position = F.floor(
            self._random_values.draw_uniform("merchant_id", "merchant_typo")
            * F.size(typo_words)
        ) + F.lit(1)
        unknown_word_message = F.concat(
            F.lit("legal name does not start with a known word: "),
            F.col("legal_name"),
        )
        return F.when(typo_words.isNull(), F.raise_error(unknown_word_message)).otherwise(
            F.concat(F.element_at(typo_words, typo_position.cast("int")), rest_of_name)
        )


def list_typo_words(word: str) -> list[str]:
    """List the typos of a word: two adjacent, different letters swapped.

    The first letter stays in place.

    Args:
        word: A word of `NAME_WORDS`, such as `Summit`.

    Returns:
        Each typo, such as `Smumit` or `Sumimt`, in the order of the swapped
        position.

    Raises:
        ValueError: If the word has no two adjacent, different letters after
            the first.
    """
    typos = [
        word[:position] + word[position + 1] + word[position] + word[position + 2 :]
        for position in range(1, len(word) - 1)
        if word[position] != word[position + 1]
    ]
    if not typos:
        raise ValueError(f"word {word!r} has no two adjacent letters to swap")
    return typos


def _is_reviewable(review_date: Column) -> Column:
    """Check whether a merchant is reviewed on a Monday: onboarded before, still active.

    Args:
        review_date: Column of Mondays.

    Returns:
        A `boolean` column expression, from the `onboarding_date` and
        `active_until` columns.
    """
    return (review_date > F.col("onboarding_date")) & (
        review_date < F.col("active_until")
    )
