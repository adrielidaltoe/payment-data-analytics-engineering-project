"""The merchants drifting toward Visa's dispute limit, and Risk's reaction (SRC-B.2).

`MerchantDrift` picks about 5% of the merchants, among the larger ones, and
plans each one's drift as a **planned dispute rate**: a straight line from
0.40% up to a peak, then back down for the two thirds that recover, or held
until closure for the third that goes past Visa's 1.5% limit. Risk's reaction
(a tier raise, and for the third past the limit a suspension then a closure) is
scheduled from the planned rate, shifted by `DISPUTE_DELAY_DAYS`, because a
dispute arrives some weeks after its sale.

The plans are a hidden table: task 23 makes each merchant's disputes follow
its planned rate. `apply_drifts` adds Risk's reactions to the timeline's
changes and removes the ordinary changes a drift replaces.
"""

import math
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from statistics import NormalDist

import pyspark.sql.functions as F
from dateutil.relativedelta import relativedelta
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DataType, DateType, DecimalType, DoubleType, StringType

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    FIRST_RECORD_KINDS,
    ChangeKind,
    TierMove,
    format_change_counts,
)
from corvella.generator.business_rules.merchants import SIZE_SPREAD, pick_merchants
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_type
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_not_below_expected,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario, round_half_up

DRIFTING_SHARE = Decimal("0.05")
"""Share of the merchants that drift (SRC-B.2): 58 of 1,150 at 1%."""

TOP_SIZE_SHARE = 0.20
"""Drifting merchants are picked among this share of merchants with the largest
size weight, so they have 200 or more settled sales per 30 days (decision A)."""

MIN_DRIFTING_SIZE_WEIGHT = math.exp(
    NormalDist().inv_cdf(1 - TOP_SIZE_SHARE) * SIZE_SPREAD
)
"""The smallest size weight in the top `TOP_SIZE_SHARE`, about 2.94: the size
weight is `e^(SIZE_SPREAD × z)` with z a standard normal draw."""

MIN_DAYS_LIVE_BEFORE_DRIFT = 30
"""A drifting merchant has at least this many days of history before its drift."""

FIRST_DRIFT_START_DAY = 30
"""The earliest drift starts this many days after payments start."""

DRIFT_START_RATE = Decimal("0.0040")
"""The planned dispute rate where a drift starts and a recovery ends, about the
portfolio's rate."""

RAMP_FIRST_DAY = 60
"""The fewest days from the drift start to the peak."""

RAMP_LAST_DAY = 120
"""The most days from the drift start to the peak."""

PAST_LIMIT_SHARE = 1 / 3
"""Share of the drifting merchants whose rate goes past Visa's limit (decision D)."""

PEAK_RATE_RANGE = (Decimal("0.0090"), Decimal("0.0140"))
"""The peak planned dispute rate of a merchant that recovers."""

PAST_LIMIT_PEAK_RATE_RANGE = (Decimal("0.0160"), Decimal("0.0240"))
"""The peak planned dispute rate of a merchant past the limit."""

DISPUTE_DELAY_DAYS = 30
"""Typical days from a sale to its dispute; Risk's reactions are shifted by it
(decision 1). Task 23 must keep to it."""

TIER_RAISE_FIRST_DAY = 30
"""The fewest days, after the watch line plus the delay, Risk raises the tier."""

TIER_RAISE_LAST_DAY = 60
"""The most days, after the watch line plus the delay, Risk raises the tier."""

SUSPENSION_FIRST_DAY = 14
"""The fewest days from the later of the raise and the limit plus the delay to
the suspension."""

SUSPENSION_LAST_DAY = 30
"""The most days from the later of the raise and the limit plus the delay to
the suspension."""

DRIFT_CLOSURE_FIRST_DAY = 30
"""The fewest days from the suspension to the closure."""

DRIFT_CLOSURE_LAST_DAY = 60
"""The most days from the suspension to the closure."""

RECOVERY_FIRST_DAY = 60
"""The fewest days a recovering merchant's rate takes to fall back."""

RECOVERY_LAST_DAY = 120
"""The most days a recovering merchant's rate takes to fall back."""

LAST_QUARTER_MONTHS = 3
"""The months at the end of the window the limit target counts crossings in."""

FULL_SCALE_WATCH_BAND_TARGET = 1000
"""SRC-B.2's target of merchants in the watch band at the end, at full scale
(10 at 1%)."""

FULL_SCALE_LAST_QUARTER_LIMIT_TARGET = 300
"""SRC-B.2's target of merchants crossing the limit in the last quarter, at
full scale (3 at 1%)."""

DRIFT_PLAN_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "drift_start_date": DateType(),
    "peak_date": DateType(),
    "peak_dispute_rate": DecimalType(5, 4),
    "watch_line_date": DateType(),
    "limit_date": DateType(),
    "tier_raise_date": DateType(),
    "suspension_date": DateType(),
    "drift_closure_date": DateType(),
    "recovery_end_date": DateType(),
}
"""The columns of the drift plans, one row per drifting merchant."""

_MERCHANT_PLAN_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "size_weight": DoubleType(),
    "live_from": DateType(),
    "closure_date": DateType(),
}
"""The columns of the merchant plans that `build_drift_plans` reads."""

_CANDIDATE_START_COLUMN = "candidate_start_date"
"""Temporary column of the drift start every merchant would have if picked."""

_DRIFT_END_COLUMN = "drift_end_date"
"""Temporary column of the day a drift ends: its closure, or its recovery end."""

_DRIFT_END_BOUND_COLUMN = "drift_end_bound"
"""Temporary column of a day on or after the drift's end, worked out without
the business-day rolls (see `_build_drift_end_bound`)."""

_MAX_ROLL_DAYS = 2
"""The most days a business-day roll moves a date: Saturday to Monday."""

_SUSPENSION_TIME_COLUMN = "suspension_time"
"""Temporary column of the suspension's timestamp, in working hours."""

_IS_REMOVED_COLUMN = "is_removed"
"""Temporary column telling whether the drift removes an ordinary change."""


@dataclass(frozen=True)
class _DriftTotals:
    """The totals the drift report is built from.

    Attributes:
        drifting_count: Drifting merchants.
        past_limit_count: Those whose peak is past the limit.
        watch_band_count: Those whose planned rate is in the watch band on
            `end_date`, not suspended by then.
        last_quarter_limit_count: Those crossing the limit in the last quarter.
    """

    drifting_count: int
    past_limit_count: int
    watch_band_count: int
    last_quarter_limit_count: int


class MerchantDrift:
    """Plans the drifting merchants and applies Risk's reactions to the changes.

    Example:
        drift = MerchantDrift(scenario, calendar, merchant_count, watch_line, limit)
        drift_plans = drift.build_drift_plans(merchant_plans)
        changes = drift.apply_drifts(ordinary_changes, drift_plans)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        merchant_count: int,
        watch_line_rate: Decimal,
        network_limit_rate: Decimal,
    ) -> None:
        """Create the drift planner of one run.

        Args:
            scenario: The run's settings: its window, scale and seed.
            calendar: The business calendar, to place reactions on business
                days in working hours.
            merchant_count: The merchants the population plans
                (`count_merchants_at_start` + `count_new_merchants`).
            watch_line_rate: The `watch_line` policy threshold, 0.0075.
            network_limit_rate: The `network_merchant_limit` policy threshold,
                0.0150.

        Raises:
            ValueError: If `merchant_count` is negative, or the thresholds don't
                fit the drift: the watch line must be above the start rate and
                below the lowest peak, the limit above the highest peak of a
                recovering merchant and below the lowest peak past the limit.
        """
        if merchant_count < 0:
            raise ValueError(f"merchant_count must be 0 or more, got {merchant_count}")
        if not DRIFT_START_RATE < watch_line_rate < PEAK_RATE_RANGE[0]:
            raise ValueError(
                f"watch_line_rate must be above {DRIFT_START_RATE} and below "
                f"{PEAK_RATE_RANGE[0]}, got {watch_line_rate}"
            )
        if not PEAK_RATE_RANGE[1] < network_limit_rate < PAST_LIMIT_PEAK_RATE_RANGE[0]:
            raise ValueError(
                f"network_limit_rate must be above {PEAK_RATE_RANGE[1]} and below "
                f"{PAST_LIMIT_PEAK_RATE_RANGE[0]}, got {network_limit_rate}"
            )
        self._scenario = scenario
        self._calendar = calendar
        self._merchant_count = merchant_count
        self._watch_line_rate = watch_line_rate
        self._network_limit_rate = network_limit_rate
        self._random_values = RandomValueGenerator(scenario)

    def count_drifting_merchants(self) -> int:
        """Count the drifting merchants: `DRIFTING_SHARE` of them, 58 of 1,150."""
        return round_half_up(DRIFTING_SHARE * self._merchant_count)

    def build_drift_plans(self, merchant_plans: DataFrame) -> DataFrame:
        """Pick the drifting merchants and plan each one's drift.

        Args:
            merchant_plans: The timeline's merchant plans.

        Returns:
            One row per drifting merchant, with the columns of
            `DRIFT_PLAN_COLUMN_TYPES`. Spark computes nothing yet.

        Raises:
            KeyError: If `merchant_plans` lacks a column it reads.
            TypeError: If one of those columns has another type.
        """
        for column_name, column_type in _MERCHANT_PLAN_COLUMN_TYPES.items():
            check_column_type(merchant_plans, column_name, column_type)
        return (
            merchant_plans.select(*_MERCHANT_PLAN_COLUMN_TYPES)
            .transform(self._add_drift_dates)
            .transform(self._pick_drifting_merchants)
            .select(*DRIFT_PLAN_COLUMN_TYPES)
        )

    def apply_drifts(
        self, ordinary_changes: DataFrame, drift_plans: DataFrame
    ) -> DataFrame:
        """Apply the drifts to the timeline's changes (decision F).

        It removes the ordinary tier reviews from each drift's start to its
        end, and every ordinary change of a suspended merchant from the time
        of its suspension on. It adds Risk's reactions up to `end_date`: the tier
        raise, and the suspension and closure when planned.

        Args:
            ordinary_changes: The timeline's changes.
            drift_plans: The table `build_drift_plans` returned.

        Returns:
            All the changes, in the `CHANGE_COLUMN_TYPES` format. Spark
            computes nothing yet.

        Raises:
            KeyError: If either table lacks a column of its format.
            TypeError: If one of those columns has another type.
        """
        kept_changes = (
            self._mark_removed_changes(ordinary_changes, drift_plans)
            .where(~F.col(_IS_REMOVED_COLUMN))
            .select(*CHANGE_COLUMN_TYPES)
        )
        reactions = (
            self._build_reactions(
                drift_plans,
                "tier_raise_date",
                ChangeKind.DRIFT_TIER_RAISE,
                F.lit(TierMove.RAISE.value).alias("tier_move"),
            )
            .unionByName(
                self._build_reactions(
                    drift_plans,
                    "suspension_date",
                    ChangeKind.SUSPENSION,
                    F.lit("suspended").alias("status"),
                ),
                allowMissingColumns=True,
            )
            .unionByName(
                self._build_reactions(
                    drift_plans,
                    "drift_closure_date",
                    ChangeKind.CLOSURE,
                    F.lit("closed").alias("status"),
                ),
                allowMissingColumns=True,
            )
        )
        return kept_changes.unionByName(reactions, allowMissingColumns=True).select(
            *[
                F.col(column_name).cast(column_type).alias(column_name)
                for column_name, column_type in CHANGE_COLUMN_TYPES.items()
            ]
        )

    @staticmethod
    def build_planned_dispute_rate(on_date: Column) -> Column:
        """Build a drifting merchant's planned dispute rate on a day (decision B).

        It reads only the drift plan's columns, so it needs no planner: the
        disputes call it on the class.

        The rate climbs in a straight line from `DRIFT_START_RATE` at the drift
        start to the peak, and stays there. A merchant past the limit holds it
        until its closure. The others hold it until the later of the peak and
        the tier raise, then fall back in a straight line to
        `DRIFT_START_RATE` at the recovery end.

        Args:
            on_date: The day, a `date` column expression.

        Returns:
            A `double` column expression, from the drift plan's columns: the
            planned rate, or null before the drift starts, from the closure on,
            and after the recovery ends, when the merchant has its normal rate.
        """
        start_rate = F.lit(float(DRIFT_START_RATE))
        peak_rate = F.col("peak_dispute_rate").cast("double")
        drift_start = F.col("drift_start_date")
        peak_date = F.col("peak_date")
        drift_closure = F.col("drift_closure_date")
        recovery_start = F.greatest(peak_date, F.col("tier_raise_date"))
        recovery_end = F.col("recovery_end_date")
        climbed_share = F.datediff(on_date, drift_start) / F.datediff(
            peak_date, drift_start
        )
        recovered_share = F.datediff(on_date, recovery_start) / F.datediff(
            recovery_end, recovery_start
        )
        return (
            F.when(on_date < drift_start, F.lit(None).cast("double"))
            .when(drift_closure.isNotNull() & (on_date >= drift_closure), F.lit(None))
            .when(
                on_date < peak_date, start_rate + (peak_rate - start_rate) * climbed_share
            )
            .when(drift_closure.isNotNull() | (on_date < recovery_start), peak_rate)
            .when(
                on_date < recovery_end,
                peak_rate - (peak_rate - start_rate) * recovered_share,
            )
            .cast("double")
        )

    def summarize_drift_plans(
        self, drift_plans: DataFrame, ordinary_changes: DataFrame
    ) -> CountReport:
        """Count what the drift plans hold, next to what the scenario expects.

        The two SRC-B.2 targets are shown as information: they hold for the
        spec's window, and task 31 measures them on the generated disputes. A
        third information line counts, by kind, the ordinary changes
        `apply_drifts` removes, which the timeline's report still counts.

        Args:
            drift_plans: The table `build_drift_plans` returned.
            ordinary_changes: The timeline's changes, before `apply_drifts`.

        Returns:
            The "merchant drift report". A count out of its range is only
            flagged in it.

        Raises:
            KeyError: If either table lacks a column of its format.
            TypeError: If one of their columns has another type.
            ValueError: If there are fewer drifting merchants than asked for,
                because too few merchants qualify.
        """
        removed_counts = self._count_removed_changes(ordinary_changes, drift_plans)
        totals = self._count_drift_plans(drift_plans)
        drifting_check = build_exact_count_check(
            "drifting merchants", totals.drifting_count, self.count_drifting_merchants()
        )
        check_count_not_below_expected(drifting_check, "plans")
        return CountReport(
            title="merchant drift report",
            info_lines=(
                f"planned watch band on end_date: {totals.watch_band_count} "
                f"(SRC-B.2 target about "
                f"{self._scenario.scale_count(FULL_SCALE_WATCH_BAND_TARGET)})",
                f"crossing the limit in the last {LAST_QUARTER_MONTHS} months: "
                f"{totals.last_quarter_limit_count} (SRC-B.2 target about "
                f"{self._scenario.scale_count(FULL_SCALE_LAST_QUARTER_LIMIT_TARGET)})",
                format_change_counts("ordinary changes removed", removed_counts),
            ),
            count_checks=(
                drifting_check,
                build_share_count_check(
                    "past the limit",
                    totals.past_limit_count,
                    totals.drifting_count,
                    PAST_LIMIT_SHARE,
                ),
            ),
        )

    def _mark_removed_changes(
        self, ordinary_changes: DataFrame, drift_plans: DataFrame
    ) -> DataFrame:
        """Mark the ordinary changes a drift removes (decision F).

        A drift removes the ordinary tier reviews from its start to its end,
        and every ordinary change other than a first record from its
        suspension's time on, so a change earlier on the suspension's day
        stays.

        Args:
            ordinary_changes: The timeline's changes.
            drift_plans: The table `build_drift_plans` returned.

        Returns:
            `ordinary_changes` with the `CHANGE_COLUMN_TYPES` columns and the
            temporary `is_removed` column.

        Raises:
            KeyError: If either table lacks a column of its format.
            TypeError: If one of their columns has another type.
        """
        for column_name, column_type in CHANGE_COLUMN_TYPES.items():
            check_column_type(ordinary_changes, column_name, column_type)
        self._check_drift_plans(drift_plans)
        drift_periods = drift_plans.select(
            "merchant_id",
            "drift_start_date",
            F.coalesce("drift_closure_date", "recovery_end_date").alias(
                _DRIFT_END_COLUMN
            ),
            F.when(
                F.col("suspension_date").isNotNull(),
                self._build_reaction_time("suspension_date", ChangeKind.SUSPENSION),
            ).alias(_SUSPENSION_TIME_COLUMN),
        )
        change_date = self._calendar.get_eastern_date(F.col("updated_at"))
        is_paused_review = (F.col("change_kind") == ChangeKind.TIER_REVIEW.value) & (
            change_date.between(F.col("drift_start_date"), F.col(_DRIFT_END_COLUMN))
        )
        is_after_suspension = (
            F.col("updated_at") >= F.col(_SUSPENSION_TIME_COLUMN)
        ) & ~F.col("change_kind").isin(*[kind.value for kind in FIRST_RECORD_KINDS])
        is_removed = F.coalesce(is_paused_review, F.lit(False)) | F.coalesce(
            is_after_suspension, F.lit(False)
        )
        return ordinary_changes.join(drift_periods, "merchant_id", "left").select(
            *CHANGE_COLUMN_TYPES, is_removed.alias(_IS_REMOVED_COLUMN)
        )

    def _count_removed_changes(
        self, ordinary_changes: DataFrame, drift_plans: DataFrame
    ) -> dict[str, int]:
        """Count the ordinary changes the drifts remove, by kind.

        Args:
            ordinary_changes: The timeline's changes.
            drift_plans: The table `build_drift_plans` returned.

        Returns:
            The removed changes by `change_kind`, only the kinds with some.
        """
        removed_rows = (
            self._mark_removed_changes(ordinary_changes, drift_plans)
            .where(F.col(_IS_REMOVED_COLUMN))
            .groupBy("change_kind")
            .count()
            .collect()
        )
        return {row["change_kind"]: int(row["count"]) for row in removed_rows}

    def _count_drift_plans(self, drift_plans: DataFrame) -> _DriftTotals:
        """Count the drifting merchants, those past the limit, and the two targets.

        Args:
            drift_plans: The table `build_drift_plans` returned.

        Returns:
            The totals over the drifting merchants.
        """
        end_date = self._scenario.end_date
        last_quarter_start = (
            end_date - relativedelta(months=LAST_QUARTER_MONTHS) + timedelta(days=1)
        )
        rate_at_end = self.build_planned_dispute_rate(F.lit(end_date))
        is_suspended_by_end = F.col("suspension_date") <= F.lit(end_date)
        is_in_watch_band = (
            (rate_at_end >= float(self._watch_line_rate))
            & (rate_at_end < float(self._network_limit_rate))
            & ~F.coalesce(is_suspended_by_end, F.lit(False))
        )
        is_past_limit = F.col("peak_dispute_rate") >= F.lit(self._network_limit_rate)
        totals = drift_plans.agg(
            F.count(F.lit(1)).alias("drifting"),
            F.count(F.when(is_past_limit, True)).alias("past_limit"),
            F.count(F.when(is_in_watch_band, True)).alias("watch_band"),
            F.count(
                F.when(
                    F.col("limit_date").between(
                        F.lit(last_quarter_start), F.lit(end_date)
                    ),
                    True,
                )
            ).alias("last_quarter_limit"),
        ).collect()[0]
        return _DriftTotals(
            drifting_count=int(totals["drifting"]),
            past_limit_count=int(totals["past_limit"]),
            watch_band_count=int(totals["watch_band"]),
            last_quarter_limit_count=int(totals["last_quarter_limit"]),
        )

    def _check_drift_plans(self, drift_plans: DataFrame) -> None:
        """Check that `drift_plans` has every column of `DRIFT_PLAN_COLUMN_TYPES`.

        Args:
            drift_plans: The drift plans passed in.

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
        """
        for column_name, column_type in DRIFT_PLAN_COLUMN_TYPES.items():
            check_column_type(drift_plans, column_name, column_type)

    def _add_drift_dates(self, merchant_plans: DataFrame) -> DataFrame:
        """Draw every merchant's drift, as if it were picked (decisions C and D).

        The start is drawn evenly within the merchant's own period: from
        `MIN_DAYS_LIVE_BEFORE_DRIFT` days after its history starts, but not
        before `payments_start` + `FIRST_DRIFT_START_DAY`, to `end_date`. The
        crossings come from the straight line up to the peak. Risk's reactions
        fall on business days.

        Args:
            merchant_plans: The merchants with their live period.

        Returns:
            `merchant_plans` with the candidate start, every other column of
            `DRIFT_PLAN_COLUMN_TYPES`, a bound on the drift's end, and the draws.
        """
        # Each draw gets its own column first: a business-day roll repeats its
        # input, and repeating the draws' hashes would make Spark's generated
        # code too large.
        draws = self._build_drift_draws()
        roll = self._calendar.roll_to_business_day
        start = F.col(_CANDIDATE_START_COLUMN)
        peak_rate = F.when(
            F.col("is_past_limit"),
            _scale_draw(F.col("peak_draw"), PAST_LIMIT_PEAK_RATE_RANGE),
        ).otherwise(_scale_draw(F.col("peak_draw"), PEAK_RATE_RANGE))
        return (
            merchant_plans.withColumns(draws)
            .withColumn(_CANDIDATE_START_COLUMN, self._build_candidate_start())
            .withColumn("peak_date", F.date_add(start, F.col("ramp_days")))
            .withColumn(
                "peak_dispute_rate", F.round(peak_rate, 4).cast(DecimalType(5, 4))
            )
            .withColumn(
                "watch_line_date",
                F.date_add(start, self._build_crossing_days(self._watch_line_rate)),
            )
            .withColumn(
                "limit_date",
                F.when(
                    F.col("peak_dispute_rate") >= F.lit(self._network_limit_rate),
                    F.date_add(
                        start, self._build_crossing_days(self._network_limit_rate)
                    ),
                ),
            )
            .withColumn(
                "tier_raise_date",
                roll(
                    F.date_add(
                        F.col("watch_line_date"),
                        DISPUTE_DELAY_DAYS + F.col("tier_raise_days"),
                    )
                ),
            )
            .withColumn(
                "suspension_date",
                F.when(
                    F.col("limit_date").isNotNull(),
                    roll(
                        F.date_add(
                            F.greatest(
                                F.col("tier_raise_date"),
                                F.date_add(F.col("limit_date"), DISPUTE_DELAY_DAYS),
                            ),
                            F.col("suspension_days"),
                        )
                    ),
                ),
            )
            .withColumn(
                "drift_closure_date",
                F.when(
                    F.col("suspension_date").isNotNull(),
                    roll(F.date_add(F.col("suspension_date"), F.col("closure_days"))),
                ),
            )
            .withColumn(
                "recovery_end_date",
                F.when(
                    F.col("suspension_date").isNull(),
                    F.date_add(
                        F.greatest(F.col("peak_date"), F.col("tier_raise_date")),
                        F.col("recovery_days"),
                    ),
                ),
            )
            .withColumn(_DRIFT_END_BOUND_COLUMN, self._build_drift_end_bound())
        )

    def _build_drift_end_bound(self) -> Column:
        """Build a day on or after the drift's end, without the business-day rolls.

        It follows the drift's dates, adding `_MAX_ROLL_DAYS` where a date is
        rolled. The pick filters on it: Spark copies a filtered column's whole
        expression into the filter, and each roll repeats its input, so the
        nested rolls of the real end would make the generated code too large.

        Returns:
            A `date` column expression, from the draws and the crossing dates.
        """
        tier_raise_bound = F.date_add(
            F.col("watch_line_date"),
            DISPUTE_DELAY_DAYS + F.col("tier_raise_days") + _MAX_ROLL_DAYS,
        )
        suspension_bound = F.date_add(
            F.greatest(
                tier_raise_bound, F.date_add(F.col("limit_date"), DISPUTE_DELAY_DAYS)
            ),
            F.col("suspension_days") + _MAX_ROLL_DAYS,
        )
        closure_bound = F.date_add(
            suspension_bound, F.col("closure_days") + _MAX_ROLL_DAYS
        )
        recovery_end_bound = F.date_add(
            F.greatest(F.col("peak_date"), tier_raise_bound), F.col("recovery_days")
        )
        return F.when(F.col("limit_date").isNotNull(), closure_bound).otherwise(
            recovery_end_bound
        )

    def _build_drift_draws(self) -> dict[str, Column]:
        """Build every random draw of a merchant's drift, by the column to hold it.

        Returns:
            The start draw, the ramp days, whether the peak is past the limit,
            the peak draw, and the days before each reaction and to recover.
        """
        draw_integer = self._random_values.draw_integer
        draw_uniform = self._random_values.draw_uniform
        return {
            "start_draw": draw_uniform("merchant_id", "drift_start"),
            "ramp_days": draw_integer(
                "merchant_id", "drift_ramp_days", RAMP_FIRST_DAY, RAMP_LAST_DAY
            ).cast("int"),
            "is_past_limit": draw_uniform("merchant_id", "drift_past_limit")
            < PAST_LIMIT_SHARE,
            "peak_draw": draw_uniform("merchant_id", "drift_peak_rate"),
            "tier_raise_days": draw_integer(
                "merchant_id",
                "drift_tier_raise_days",
                TIER_RAISE_FIRST_DAY,
                TIER_RAISE_LAST_DAY,
            ).cast("int"),
            "suspension_days": draw_integer(
                "merchant_id",
                "drift_suspension_days",
                SUSPENSION_FIRST_DAY,
                SUSPENSION_LAST_DAY,
            ).cast("int"),
            "closure_days": draw_integer(
                "merchant_id",
                "drift_closure_days",
                DRIFT_CLOSURE_FIRST_DAY,
                DRIFT_CLOSURE_LAST_DAY,
            ).cast("int"),
            "recovery_days": draw_integer(
                "merchant_id",
                "drift_recovery_days",
                RECOVERY_FIRST_DAY,
                RECOVERY_LAST_DAY,
            ).cast("int"),
        }

    def _build_candidate_start(self) -> Column:
        """Build the day a merchant's drift would start, from its `start_draw`.

        The start is even over the merchant's own period: from
        `MIN_DAYS_LIVE_BEFORE_DRIFT` days after its history starts, but not
        before `payments_start` + `FIRST_DRIFT_START_DAY`, to `end_date`.

        Returns:
            A `date` column expression, after `end_date` if the merchant's
            period starts after it.
        """
        first_start = self._scenario.payments_start + timedelta(
            days=FIRST_DRIFT_START_DAY
        )
        earliest_start = F.greatest(
            F.lit(first_start),
            F.date_add(F.col("live_from"), MIN_DAYS_LIVE_BEFORE_DRIFT),
        )
        period_days = F.greatest(
            F.datediff(F.lit(self._scenario.end_date), earliest_start) + 1,
            F.lit(0),
        )
        start_offset = F.floor(F.col("start_draw") * period_days)
        return F.date_add(earliest_start, start_offset.cast("int"))

    def _pick_drifting_merchants(self, merchant_plans: DataFrame) -> DataFrame:
        """Pick the drifting merchants among the eligible ones (decisions A and F).

        A merchant is eligible if its size weight is in the top
        `TOP_SIZE_SHARE`, it has `MIN_DAYS_LIVE_BEFORE_DRIFT` days of history
        before its drift starts, and its ordinary closure, if any, comes after
        its drift ends (after `drift_end_bound`, so a few merchants closing
        just after their drift are left out too).

        Args:
            merchant_plans: The merchants with their candidate drift.

        Returns:
            The picked merchants only, with `drift_start_date`.
        """
        is_eligible = (
            (F.col("size_weight") >= MIN_DRIFTING_SIZE_WEIGHT)
            & (F.col(_CANDIDATE_START_COLUMN) <= F.lit(self._scenario.end_date))
            & (
                F.col(_CANDIDATE_START_COLUMN)
                >= F.date_add(F.col("live_from"), MIN_DAYS_LIVE_BEFORE_DRIFT)
            )
            & (
                F.col("closure_date").isNull()
                | (F.col("closure_date") > F.col(_DRIFT_END_BOUND_COLUMN))
            )
        )
        return pick_merchants(
            merchant_plans,
            self._random_values,
            F.col(_CANDIDATE_START_COLUMN),
            is_eligible,
            "drift_start_date",
            self.count_drifting_merchants(),
        ).where(F.col("drift_start_date").isNotNull())

    def _build_crossing_days(self, threshold_rate: Decimal) -> Column:
        """Build the days from the drift start to the first day at a threshold rate.

        Args:
            threshold_rate: The rate to reach, below the peak.

        It is worked out in decimals, so a crossing that falls exactly on a
        day is not rounded up to the next one by a floating-point error.

        Returns:
            An `int` column expression, from `ramp_days` and `peak_dispute_rate`.
        """
        climbed_rate = F.col("ramp_days").cast(DecimalType(10, 0)) * F.lit(
            threshold_rate - DRIFT_START_RATE
        )
        peak_climb = F.col("peak_dispute_rate") - F.lit(DRIFT_START_RATE)
        return F.ceil(climbed_rate / peak_climb).cast("int")

    def _build_reactions(
        self,
        drift_plans: DataFrame,
        date_column: str,
        change_kind: ChangeKind,
        set_column: Column,
    ) -> DataFrame:
        """Build one kind of Risk's reaction, in working hours, up to `end_date`.

        Args:
            drift_plans: The drift plans.
            date_column: The plan's column of the reaction's day.
            change_kind: The kind of change.
            set_column: What the change sets, such as the status `suspended`.

        Returns:
            One change per plan with the reaction by `end_date`.
        """
        reaction_time = self._build_reaction_time(date_column, change_kind)
        return drift_plans.where(
            F.col(date_column) <= F.lit(self._scenario.end_date)
        ).select(
            "merchant_id",
            reaction_time.alias("updated_at"),
            F.lit(change_kind.value).alias("change_kind"),
            set_column,
        )

    def _build_reaction_time(self, date_column: str, change_kind: ChangeKind) -> Column:
        """Build the time of one of Risk's reactions, in working hours on its day.

        Args:
            date_column: The plan's column of the reaction's day, not null.
            change_kind: The kind of change, which seeds the time's draw.

        Returns:
            A UTC `timestamp` column expression, from `merchant_id` and
            `date_column`.
        """
        return self._calendar.place_in_working_hours(
            F.col(date_column),
            self._random_values.draw_uniform("merchant_id", f"{change_kind.value}_time"),
        )


def _scale_draw(draw: Column, rate_range: tuple[Decimal, Decimal]) -> Column:
    """Scale a draw from 0 up to 1 into a rate range.

    Args:
        draw: A uniform draw.
        rate_range: The lowest and highest rate.

    Returns:
        A `double` column expression.
    """
    lowest_rate, highest_rate = (float(rate) for rate in rate_range)
    return F.lit(lowest_rate) + draw * (highest_rate - lowest_rate)
