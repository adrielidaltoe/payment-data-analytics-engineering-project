"""The version history of every merchant (SRC-9.1, SRC-9.3 to SRC-9.9).

`MerchantTimeline` takes the merchants as they go live (task 12's table) and
builds what happens to them afterwards: Monday tier reviews, closures, category
changes and typo fixes. It first builds one row per change, holding only what
that change sets, then turns the changes into versions: one row per merchant
and change, with all the merchant's attributes at that moment, as the KYC
system's daily extract delivers them.
"""

import logging
import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import DataType, DateType, StringType, TimestampType

from corvella.generator.business_rules.merchants import (
    MERCHANT_COLUMN_TYPES,
    NAME_WORDS,
    RESERVE_RATE_BY_TIER,
    build_reserve_rate,
    group_mccs_by_segment,
)
from corvella.generator.core.calendar import (
    WORKING_HOURS_END_SECONDS,
    WORKING_HOURS_START_SECONDS,
    BusinessCalendar,
)
from corvella.generator.core.checks import check_column_type
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.reference.seed_reader import MerchantCategory
from corvella.generator.scenario import GenerationScenario


class ChangeKind(StrEnum):
    """What a version changes, in the order changes at the same time are applied."""

    INITIAL_EXTRACT = "initial_extract"
    ONBOARDING = "onboarding"
    TIER_REVIEW = "tier_review"
    CATEGORY_CHANGE = "category_change"
    NAME_CORRECTION = "name_correction"
    CLOSURE = "closure"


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

BACKDATED_SHARE = 0.02
"""Share of changes that reach the extract after their `updated_at` (SRC-9.8)."""

BACKDATED_FIRST_DAY = 1
"""The fewest days a backdated change is late (SRC-9.8)."""

BACKDATED_LAST_DAY = 3
"""The most days a backdated change is late (SRC-9.8)."""

# RESERVE_RATE_BY_TIER lists the tiers from lowest to highest; the walk relies
# on that order.
RISK_TIERS = tuple(RESERVE_RATE_BY_TIER)
"""The risk tiers from lowest to highest; a review moves one step (SRC-9.4)."""

REPORT_RANGE_STANDARD_DEVIATIONS = 4
"""Half the width of a random count's range in the report, in standard
deviations: a correct run falls outside it about 1 time in 15,000."""

VERSION_COLUMNS = (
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
    "extract_date",
    "change_kind",
)
"""The columns of the versions table: SRC-9.2's columns, then the day whose
extract holds the row and the hidden kind of change."""

_CARRIED_COLUMNS = (
    "legal_name",
    "mcc",
    "segment",
    "status",
    "account_manager_id",
    "contact_email",
    "onboarding_date",
)
"""Attributes that keep their value until a change sets a new one."""

_MEDIUM_TIER_LEVEL = RISK_TIERS.index("medium")

_CHANGE_ORDER_COLUMN = "change_order"
"""Temporary column ordering changes of one merchant at the same time."""

_STARTING_TIER_LEVEL_COLUMN = "starting_tier_level"
"""Temporary column of a first record's tier, as its position in `RISK_TIERS`."""

_TIER_DIRECTION_DRAW_COLUMN = "tier_direction_draw"
"""Temporary column of a review's draw: below 0.5 a medium merchant moves up."""

_TIER_LEVEL_COLUMN = "tier_level"
"""Temporary column of a version's tier, as its position in `RISK_TIERS`."""

_REPORT_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "onboarding_date": DateType(),
    "updated_at": TimestampType(),
    "extract_date": DateType(),
    "change_kind": StringType(),
}
"""The columns of the versions table that the report reads, with their types."""

_PICK_DRAW_COLUMN = "pick_draw"
"""Temporary column of the draw that picks merchants for a rare change."""


@dataclass(frozen=True)
class _VersionTotals:
    """The totals the report is built from, over all merchants.

    Attributes:
        change_counts: The number of changes of each `ChangeKind` value.
        merchant_count: The number of merchants.
        later_change_count: Changes other than first records.
        backdated_change_count: Those of them whose extract date is late.
        reviewable_monday_count: Mondays on which a merchant could be reviewed,
            summed over merchants.
        expected_closure_count: The sum of each merchant's chance of closing.
        closure_variance: The variance of the number of closures.
    """

    change_counts: dict[str, int]
    merchant_count: int
    later_change_count: int
    backdated_change_count: int
    reviewable_monday_count: int
    expected_closure_count: float
    closure_variance: float


@dataclass(frozen=True)
class CountCheck:
    """One count of the versions, next to what the run's scenario expects.

    Attributes:
        name: What is counted, such as `closures`.
        actual_count: How many the versions hold.
        expected_count: How many the scenario expects on average.
        lowest_count: The lowest count still in range.
        highest_count: The highest count still in range; equal to
            `lowest_count` for an exact count.
    """

    name: str
    actual_count: int
    expected_count: float
    lowest_count: float
    highest_count: float

    def is_in_range(self) -> bool:
        """Check whether the actual count is in its range."""
        return self.lowest_count <= self.actual_count <= self.highest_count

    def format_line(self) -> str:
        """Format the check as one log line.

        Returns:
            A line such as `closures: 728 (expected 751, range 690 to 812) ok`.
        """
        verdict = "ok" if self.is_in_range() else "OUT OF RANGE"
        if self.lowest_count == self.highest_count:
            expected_text = f"expected {self.expected_count:.0f}"
        else:
            expected_text = (
                f"expected {self.expected_count:.0f}, "
                f"range {self.lowest_count:.0f} to {self.highest_count:.0f}"
            )
        return f"{self.name}: {self.actual_count} ({expected_text}) {verdict}"


@dataclass(frozen=True)
class MerchantTimelineReport:
    """What a run generated in the merchant versions, for the job's log.

    Attributes:
        initial_extract_count: First records in the initial extract.
        onboarding_count: First records on their onboarding day.
        count_checks: The other counts, each with its expected value and range.
    """

    initial_extract_count: int
    onboarding_count: int
    count_checks: tuple[CountCheck, ...]

    def list_lines(self) -> list[str]:
        """List the report's lines: the first records, then one line per count."""
        first_records_line = (
            f"first records: {self.initial_extract_count} initial extract, "
            f"{self.onboarding_count} onboarding"
        )
        return [first_records_line] + [
            count_check.format_line() for count_check in self.count_checks
        ]

    def write_to_log(self, logger: logging.Logger) -> None:
        """Write the report to a log: a count out of its range as a warning.

        Args:
            logger: The log to write to, such as the job's.
        """
        logger.info("merchant versions report")
        logger.info(self.list_lines()[0])
        for count_check in self.count_checks:
            if count_check.is_in_range():
                logger.info(count_check.format_line())
                continue
            logger.warning(count_check.format_line())


class MerchantTimeline:
    """Builds every version of every merchant, from its first record to its last change.

    Example:
        timeline = MerchantTimeline(scenario, calendar, seeds.get_merchant_categories())
        versions = timeline.build_versions(merchants)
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

    def build_versions(self, merchants: DataFrame) -> DataFrame:
        """Build one row per version of each merchant.

        Args:
            merchants: Task 12's table, one row per merchant as it goes live.

        Returns:
            The columns of `VERSION_COLUMNS`. Spark computes nothing yet.

        Raises:
            KeyError: If `merchants` lacks a column of task 12's table.
            TypeError: If one of its columns has another type.
        """
        self._check_merchants(merchants)
        merchant_plans = (
            merchants.transform(self._add_live_period)
            .transform(self._add_category_change_dates)
            .transform(self._add_name_correction_dates)
        )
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
        return (
            self._build_versions(changes)
            .transform(self._add_extract_dates)
            .select(*VERSION_COLUMNS)
        )

    def summarize_versions(self, versions: DataFrame) -> MerchantTimelineReport:
        """Count what the versions hold, next to what the scenario expects.

        It runs one Spark job: call it on the saved versions table, so the
        versions are not built again.

        Args:
            versions: The table `build_versions` returned.

        Returns:
            The report. Random counts out of their range are only flagged in it.

        Raises:
            KeyError: If `versions` lacks a column the report needs.
            TypeError: If one of those columns has another type.
            ValueError: If there are fewer category changes or name corrections
                than asked for, because too few merchants qualify.
        """
        for column_name, column_type in _REPORT_COLUMN_TYPES.items():
            check_column_type(versions, column_name, column_type)
        totals = self._count_versions(versions)
        exact_checks = (
            _build_exact_count_check(
                "category changes",
                totals.change_counts[ChangeKind.CATEGORY_CHANGE.value],
                self.count_category_changes(),
            ),
            _build_exact_count_check(
                "name corrections",
                totals.change_counts[ChangeKind.NAME_CORRECTION.value],
                self.count_name_corrections(),
            ),
        )
        for exact_check in exact_checks:
            if exact_check.actual_count < exact_check.expected_count:
                raise ValueError(
                    f"the versions have {exact_check.actual_count} {exact_check.name}, "
                    f"expected {exact_check.expected_count:.0f}; "
                    f"too few merchants qualify"
                )
        closure_count = totals.change_counts[ChangeKind.CLOSURE.value]
        random_checks = (
            _build_random_count_check(
                "closures",
                closure_count,
                totals.expected_closure_count,
                totals.closure_variance,
            ),
            _build_random_count_check(
                "active at end",
                totals.merchant_count - closure_count,
                totals.merchant_count - totals.expected_closure_count,
                totals.closure_variance,
            ),
            _build_share_count_check(
                "tier reviews",
                totals.change_counts[ChangeKind.TIER_REVIEW.value],
                totals.reviewable_monday_count,
                WEEKLY_REVIEW_SHARE,
            ),
            _build_share_count_check(
                "backdated changes",
                totals.backdated_change_count,
                totals.later_change_count,
                BACKDATED_SHARE,
            ),
        )
        return MerchantTimelineReport(
            initial_extract_count=totals.change_counts[ChangeKind.INITIAL_EXTRACT.value],
            onboarding_count=totals.change_counts[ChangeKind.ONBOARDING.value],
            count_checks=random_checks + exact_checks,
        )

    def _count_versions(self, versions: DataFrame) -> _VersionTotals:
        """Count the versions, and work out the expected closures and reviews.

        Each merchant's chance of closing by `end_date` is
        `1 - e^(-DAILY_CLOSURE_CHANCE * days)`, over the days after its
        history starts; it is reviewable on the Mondays from the day after its
        onboarding while it is active.

        Args:
            versions: The table `build_versions` returned.

        Returns:
            The totals over all merchants.
        """
        change_kind = F.col("change_kind")
        eastern_date = self._calendar.get_eastern_date(F.col("updated_at"))
        is_first_record = change_kind.isin(
            ChangeKind.INITIAL_EXTRACT.value, ChangeKind.ONBOARDING.value
        )
        is_backdated = ~is_first_record & (F.col("extract_date") != eastern_date)
        per_merchant = versions.groupBy("merchant_id").agg(
            F.min("onboarding_date").alias("onboarding_date"),
            F.max(F.when(change_kind == ChangeKind.CLOSURE.value, eastern_date)).alias(
                "closure_date"
            ),
            *[
                F.count(F.when(change_kind == kind.value, True)).alias(kind.value)
                for kind in ChangeKind
            ],
            F.count(F.when(~is_first_record, True)).alias("later_changes"),
            F.count(F.when(is_backdated, True)).alias("backdated_changes"),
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
            "later_changes",
            "backdated_changes",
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
        return _VersionTotals(
            change_counts={
                kind.value: int(totals[kind.value] or 0) for kind in ChangeKind
            },
            merchant_count=int(totals["merchant_count"]),
            later_change_count=int(totals["later_changes"] or 0),
            backdated_change_count=int(totals["backdated_changes"] or 0),
            reviewable_monday_count=int(totals["reviewable_mondays"] or 0),
            expected_closure_count=float(totals["expected_closures"] or 0.0),
            closure_variance=float(totals["closure_variance"] or 0.0),
        )

    def _check_merchants(self, merchants: DataFrame) -> None:
        """Check that `merchants` has every column of task 12's table, with its type.

        Args:
            merchants: The table passed to `build_versions`.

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
        return self._pick_merchants(
            merchant_plans,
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
        return self._pick_merchants(
            merchant_plans,
            correction_date,
            correction_date < F.col("active_until"),
            "name_correction_date",
            self.count_name_corrections(),
        )

    def _pick_merchants(
        self,
        merchant_plans: DataFrame,
        change_date: Column,
        is_eligible: Column,
        date_column: str,
        merchant_count: int,
    ) -> DataFrame:
        """Pick `merchant_count` eligible merchants for a rare change, by lowest draw.

        Args:
            merchant_plans: The merchants with their live period.
            change_date: The day each merchant would change.
            is_eligible: Whether each merchant can have the change.
            date_column: The name of the column to add.
            merchant_count: How many merchants to pick.

        Returns:
            `merchant_plans` with `date_column`: `change_date` for the picked
            merchants, null for the others.
        """
        # The draw and the merchant ID give one total order, so the pick is the
        # same on every run.
        picked = (
            merchant_plans.where(is_eligible)
            .withColumn(date_column, change_date)
            .withColumn(
                _PICK_DRAW_COLUMN,
                self._random_values.draw_uniform("merchant_id", f"pick_{date_column}"),
            )
            .orderBy(_PICK_DRAW_COLUMN, "merchant_id")
            .limit(merchant_count)
            .select("merchant_id", date_column)
        )
        return merchant_plans.join(picked, "merchant_id", "left")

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
        starting_tier_level = F.array_position(
            F.array(*[F.lit(tier) for tier in RISK_TIERS]), F.col("starting_risk_tier")
        ) - F.lit(1)
        return merchant_plans.select(
            "merchant_id",
            self._calendar.build_utc_timestamp(
                F.col("onboarding_date"), onboarding_seconds
            ).alias("updated_at"),
            change_kind.alias("change_kind"),
            legal_name.alias("legal_name"),
            "mcc",
            "segment",
            starting_tier_level.cast("int").alias(_STARTING_TIER_LEVEL_COLUMN),
            F.lit("active").alias("status"),
            "account_manager_id",
            "contact_email",
            "onboarding_date",
        )

    def _build_tier_reviews(self, merchant_plans: DataFrame) -> DataFrame:
        """Build the tier moves of the Monday reviews (SRC-9.5).

        Every Monday from `payments_start`, each merchant onboarded before it
        and still active has a `WEEKLY_REVIEW_SHARE` chance of moving one tier.
        Which way it moves depends on its tier then, so only the draw is kept
        here; `_build_versions` works out the tier.

        Args:
            merchant_plans: The merchants with their live period.

        Returns:
            One change per tier move, with its direction draw.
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
                self._random_values.draw_uniform(
                    review_key, "merchant_tier_direction"
                ).alias(_TIER_DIRECTION_DRAW_COLUMN),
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

    def _build_versions(self, changes: DataFrame) -> DataFrame:
        """Turn the changes into versions, carrying every attribute forward.

        Each merchant's changes are sorted by `updated_at`. An attribute keeps
        its last value set. The tier is a walk (decision D): it starts at the
        first record's tier, and each review moves it one step, up from low,
        down from high, and either way from medium, by its direction draw.

        Args:
            changes: One row per change, holding only what it sets.

        Returns:
            One row per change, with all the merchant's attributes.
        """
        change_order = F.lit(len(ChangeKind))
        for position, change_kind in reversed(list(enumerate(ChangeKind))):
            change_order = F.when(
                F.col("change_kind") == change_kind.value, F.lit(position)
            ).otherwise(change_order)
        history = (
            Window.partitionBy("merchant_id")
            .orderBy("updated_at", _CHANGE_ORDER_COLUMN)
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        tier_level = F.aggregate(
            F.collect_list(_TIER_DIRECTION_DRAW_COLUMN).over(history),
            F.last(_STARTING_TIER_LEVEL_COLUMN, ignorenulls=True).over(history),
            _move_tier_level,
        )
        return (
            changes.withColumn(_CHANGE_ORDER_COLUMN, change_order)
            .select(
                "merchant_id",
                "updated_at",
                "change_kind",
                *[
                    F.last(column_name, ignorenulls=True).over(history).alias(column_name)
                    for column_name in _CARRIED_COLUMNS
                ],
                tier_level.alias(_TIER_LEVEL_COLUMN),
            )
            .withColumn(
                "risk_tier",
                F.element_at(
                    F.array(*[F.lit(tier) for tier in RISK_TIERS]),
                    F.col(_TIER_LEVEL_COLUMN) + 1,
                ),
            )
            .withColumn("reserve_rate", build_reserve_rate(F.col("risk_tier")))
            .drop(_TIER_LEVEL_COLUMN)
        )

    def _add_extract_dates(self, versions: DataFrame) -> DataFrame:
        """Add the day whose extract holds each version (SRC-9.7 to SRC-9.9).

        It is the US Eastern date of `updated_at` (decision 7); the day before
        payments start for the initial extract; and 1 to 3 days later for the
        `BACKDATED_SHARE` of the other changes that are backdated.

        Args:
            versions: The versions, with `updated_at` and `change_kind`.

        Returns:
            `versions` with `extract_date`.
        """
        change_key = ["merchant_id", "change_kind", "updated_at"]
        is_first_record = F.col("change_kind").isin(
            ChangeKind.INITIAL_EXTRACT.value, ChangeKind.ONBOARDING.value
        )
        is_backdated = ~is_first_record & (
            self._random_values.draw_uniform(change_key, "merchant_backdated")
            < BACKDATED_SHARE
        )
        days_late = self._random_values.draw_integer(
            change_key, "merchant_days_late", BACKDATED_FIRST_DAY, BACKDATED_LAST_DAY
        )
        eastern_date = self._calendar.get_eastern_date(F.col("updated_at"))
        extract_date = (
            F.when(
                F.col("change_kind") == ChangeKind.INITIAL_EXTRACT.value,
                F.lit(self._scenario.payments_start - timedelta(days=1)),
            )
            .when(is_backdated, F.date_add(eastern_date, days_late.cast("int")))
            .otherwise(eastern_date)
        )
        return versions.withColumn("extract_date", extract_date)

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


def _move_tier_level(tier_level: Column, direction_draw: Column) -> Column:
    """Move a tier level one step at a review (decision D).

    Args:
        tier_level: The tier's position in `RISK_TIERS`.
        direction_draw: The review's draw, from 0 up to 1.

    Returns:
        Medium from low or high; from medium, high if the draw is below 0.5,
        low otherwise.
    """
    medium = F.lit(_MEDIUM_TIER_LEVEL)
    return (
        F.when(tier_level != medium, medium)
        .when(direction_draw < 0.5, F.lit(_MEDIUM_TIER_LEVEL + 1))
        .otherwise(F.lit(_MEDIUM_TIER_LEVEL - 1))
    )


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


def _build_exact_count_check(
    name: str, actual_count: int, expected_count: int
) -> CountCheck:
    """Build the check of a count that must be exact.

    Args:
        name: What is counted.
        actual_count: How many the versions hold.
        expected_count: How many there must be.

    Returns:
        A check whose range is the expected count alone.
    """
    return CountCheck(name, actual_count, expected_count, expected_count, expected_count)


def _build_random_count_check(
    name: str, actual_count: int, expected_count: float, variance: float
) -> CountCheck:
    """Build the check of a random count, its range ± `REPORT_RANGE_STANDARD_DEVIATIONS`.

    Args:
        name: What is counted.
        actual_count: How many the versions hold.
        expected_count: The count's average over many runs.
        variance: The count's variance over many runs.

    Returns:
        A check whose range never goes below 0.
    """
    spread = REPORT_RANGE_STANDARD_DEVIATIONS * math.sqrt(variance)
    return CountCheck(
        name,
        actual_count,
        expected_count,
        max(expected_count - spread, 0.0),
        expected_count + spread,
    )


def _build_share_count_check(
    name: str, actual_count: int, chance_count: float, share: float
) -> CountCheck:
    """Build the check of a count drawn as a share of chances, each on its own.

    Args:
        name: What is counted.
        actual_count: How many the versions hold.
        chance_count: How many chances there were, such as reviewable Mondays.
        share: The chance of each, such as `WEEKLY_REVIEW_SHARE`.

    Returns:
        A check expecting `chance_count * share`.
    """
    return _build_random_count_check(
        name, actual_count, chance_count * share, chance_count * share * (1 - share)
    )
