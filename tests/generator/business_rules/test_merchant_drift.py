import math
import re
from collections.abc import Iterator
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    FIRST_RECORD_KINDS,
    ChangeKind,
    TierMove,
    format_change_counts,
)
from corvella.generator.business_rules.merchant_drift import (
    DRIFT_PLAN_COLUMN_TYPES,
    MIN_DRIFTING_SIZE_WEIGHT,
    MerchantDrift,
)
from corvella.generator.business_rules.merchant_timeline import MerchantTimeline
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

WATCH_LINE_RATE = Decimal("0.0075")
"""The `watch_line` policy threshold."""

NETWORK_LIMIT_RATE = Decimal("0.0150")
"""The `network_merchant_limit` policy threshold."""

SPEC_MERCHANT_COUNT = 1150
"""The merchants task 12 plans for the spec's run: 300 at the start, 850 new."""

SPEC_DRIFTING_COUNT = 58
"""5% of `SPEC_MERCHANT_COUNT`, rounded half up."""

LAST_QUARTER_START = date(2026, 8, 1)
"""The first day of the spec's last 3 months."""


def make_drift(
    calendar: BusinessCalendar, scenario: GenerationScenario = SPEC_SCENARIO
) -> MerchantDrift:
    """Make the drift planner with the policy thresholds and the spec's count."""
    return MerchantDrift(
        scenario, calendar, SPEC_MERCHANT_COUNT, WATCH_LINE_RATE, NETWORK_LIMIT_RATE
    )


def make_drift_plans(spark: SparkSession, plans: list[dict[str, object]]) -> DataFrame:
    """Make a drift plans table from a few plans; a column a plan leaves out is null."""
    schema = StructType(
        [
            StructField(column_name, column_type)
            for column_name, column_type in DRIFT_PLAN_COLUMN_TYPES.items()
        ]
    )
    rows = [
        tuple(plan.get(column_name) for column_name in DRIFT_PLAN_COLUMN_TYPES)
        for plan in plans
    ]
    return spark.createDataFrame(rows, schema)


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


def get_drift_end_date(plan: Row) -> date:
    """Return the day a drift ends: its closure, or its recovery end."""
    drift_end_date: date = plan.drift_closure_date or plan.recovery_end_date
    return drift_end_date


@pytest.fixture(scope="module")
def merchant_categories(repository_root: Path) -> tuple[MerchantCategory, ...]:
    """Return the real merchant categories seed."""
    return SeedReader(repository_root / "dbt" / "seeds").get_merchant_categories()


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return the business calendar."""
    return BusinessCalendar(spark)


@pytest.fixture(scope="module")
def drift(calendar: BusinessCalendar) -> MerchantDrift:
    """Return the drift planner of the spec scenario."""
    return make_drift(calendar)


def build_merchant_plans(
    spark: SparkSession,
    scenario: GenerationScenario,
    merchant_categories: tuple[MerchantCategory, ...],
) -> DataFrame:
    """Build a scenario's merchants, then their plans."""
    merchants = MerchantPopulation(scenario, merchant_categories).build_merchants(spark)
    timeline = MerchantTimeline(scenario, BusinessCalendar(spark), merchant_categories)
    return timeline.build_merchant_plans(merchants)


@pytest.fixture(scope="module")
def merchant_plans(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> Iterator[DataFrame]:
    """Build the spec scenario's merchant plans once, kept in memory."""
    plans = build_merchant_plans(spark, SPEC_SCENARIO, merchant_categories).cache()
    yield plans
    plans.unpersist()


@pytest.fixture(scope="module")
def ordinary_changes(
    spark: SparkSession,
    merchant_categories: tuple[MerchantCategory, ...],
    merchant_plans: DataFrame,
) -> Iterator[DataFrame]:
    """Build the spec scenario's ordinary changes once, kept in memory."""
    timeline = MerchantTimeline(
        SPEC_SCENARIO, BusinessCalendar(spark), merchant_categories
    )
    changes = timeline.build_changes(merchant_plans).cache()
    yield changes
    changes.unpersist()


@pytest.fixture(scope="module")
def drift_plans(drift: MerchantDrift, merchant_plans: DataFrame) -> Iterator[DataFrame]:
    """Build the spec scenario's drift plans once, kept in memory."""
    plans = drift.build_drift_plans(merchant_plans).cache()
    yield plans
    plans.unpersist()


@pytest.fixture(scope="module")
def plan_rows(drift_plans: DataFrame) -> list[Row]:
    """Collect the spec scenario's drift plans."""
    return drift_plans.collect()


@pytest.fixture(scope="module")
def changes(
    drift: MerchantDrift, ordinary_changes: DataFrame, drift_plans: DataFrame
) -> Iterator[DataFrame]:
    """Apply the spec scenario's drifts to its ordinary changes, kept in memory."""
    applied_changes = drift.apply_drifts(ordinary_changes, drift_plans).cache()
    yield applied_changes
    applied_changes.unpersist()


def collect_change_rows(changes: DataFrame, calendar: BusinessCalendar) -> list[Row]:
    """Collect the changes, with each one's US Eastern date and whether it falls
    in working hours on a business day."""
    eastern_date = calendar.get_eastern_date(F.col("updated_at"))
    return changes.select(
        *CHANGE_COLUMN_TYPES,
        eastern_date.alias("eastern_date"),
        calendar.is_business_day(eastern_date).alias("is_business_day"),
        calendar.is_in_working_hours(F.col("updated_at")).alias("is_in_working_hours"),
    ).collect()


class TestMerchantDrift:
    """Tests of MerchantDrift: hand-made values, then the spec's run at 1%."""

    @pytest.mark.parametrize(
        ("merchant_count", "watch_line_rate", "network_limit_rate", "expected_message"),
        [
            (-1, WATCH_LINE_RATE, NETWORK_LIMIT_RATE,
             "merchant_count must be 0 or more, got -1"),
            (1150, Decimal("0.0100"), NETWORK_LIMIT_RATE,
             "watch_line_rate must be above 0.0040 and below 0.0090, got 0.0100"),
            (1150, Decimal("0.0040"), NETWORK_LIMIT_RATE,
             "watch_line_rate must be above 0.0040 and below 0.0090, got 0.0040"),
            (1150, WATCH_LINE_RATE, Decimal("0.0130"),
             "network_limit_rate must be above 0.0140 and below 0.0160, got 0.0130"),
        ],
    )  # fmt: skip
    def test_init_invalid_values_raise_error(
        self,
        calendar: BusinessCalendar,
        merchant_count: int,
        watch_line_rate: Decimal,
        network_limit_rate: Decimal,
        expected_message: str,
    ) -> None:
        """A negative merchant count, or thresholds the drift's peaks can't
        cross, are rejected."""
        with pytest.raises(ValueError, match=re.escape(expected_message)):
            MerchantDrift(
                SPEC_SCENARIO,
                calendar,
                merchant_count,
                watch_line_rate,
                network_limit_rate,
            )

    @pytest.mark.parametrize(
        ("merchant_count", "expected_count"), [(1150, 58), (10, 1), (0, 0)]
    )
    def test_count_drifting_merchants_five_percent(
        self, calendar: BusinessCalendar, merchant_count: int, expected_count: int
    ) -> None:
        """SRC-B.2: 5% of the merchants drift, rounded half up (0.5 gives 1)."""
        drift = MerchantDrift(
            SPEC_SCENARIO, calendar, merchant_count, WATCH_LINE_RATE, NETWORK_LIMIT_RATE
        )

        assert drift.count_drifting_merchants() == expected_count

    def test_build_drift_plans_picks_large_merchants(
        self, merchant_plans: DataFrame, plan_rows: list[Row]
    ) -> None:
        """SRC-B.2: 58 merchants drift, all in the top 20% by size weight, each
        live for 30 days before its drift, which starts in the window, and
        with no ordinary closure before the drift ends."""
        merchants_by_id = {
            merchant.merchant_id: merchant for merchant in merchant_plans.collect()
        }
        first_start = SPEC_SCENARIO.payments_start + timedelta(days=30)

        assert len(plan_rows) == SPEC_DRIFTING_COUNT
        assert len({plan.merchant_id for plan in plan_rows}) == SPEC_DRIFTING_COUNT
        for plan in plan_rows:
            merchant = merchants_by_id[plan.merchant_id]
            assert merchant.size_weight >= MIN_DRIFTING_SIZE_WEIGHT
            assert plan.drift_start_date >= merchant.live_from + timedelta(days=30)
            assert first_start <= plan.drift_start_date <= SPEC_SCENARIO.end_date
            assert (
                merchant.closure_date is None
                or merchant.closure_date > get_drift_end_date(plan)
            )

    def test_build_drift_plans_dates_in_order(
        self, spark: SparkSession, calendar: BusinessCalendar, drift_plans: DataFrame
    ) -> None:
        """SRC-B.2: the rate climbs for 60 to 120 days; it crosses the watch
        line and the limit on the straight line; Risk raises the tier 30 to
        60 days after the watch line plus the dispute delay; the suspension,
        closure and recovery follow their gaps; reactions fall on business
        days."""
        reaction_columns = ("tier_raise_date", "suspension_date", "drift_closure_date")
        plans = drift_plans.select(
            "*",
            *[
                F.when(
                    F.col(column_name).isNotNull(),
                    calendar.is_business_day(
                        F.coalesce(F.col(column_name), F.lit(date(2026, 1, 5)))
                    ),
                ).alias(f"{column_name}_is_business_day")
                for column_name in reaction_columns
            ],
        ).collect()

        for plan in plans:
            ramp_days = (plan.peak_date - plan.drift_start_date).days
            peak_climb = plan.peak_dispute_rate - Decimal("0.0040")
            assert 60 <= ramp_days <= 120
            assert plan.watch_line_date == plan.drift_start_date + timedelta(
                days=math.ceil(ramp_days * Decimal("0.0035") / peak_climb)
            )
            assert plan.watch_line_date < plan.peak_date
            if plan.limit_date is not None:
                assert plan.limit_date == plan.drift_start_date + timedelta(
                    days=math.ceil(ramp_days * Decimal("0.0110") / peak_climb)
                )
                assert plan.watch_line_date < plan.limit_date < plan.peak_date
            raise_days = (plan.tier_raise_date - plan.watch_line_date).days
            assert 30 + 30 <= raise_days <= 30 + 60 + 2
            assert plan.tier_raise_date_is_business_day
            if plan.suspension_date is not None:
                suspension_from = max(
                    plan.tier_raise_date, plan.limit_date + timedelta(days=30)
                )
                assert 14 <= (plan.suspension_date - suspension_from).days <= 30 + 2
                closure_days = (plan.drift_closure_date - plan.suspension_date).days
                assert 30 <= closure_days <= 60 + 2
                assert plan.suspension_date_is_business_day
                assert plan.drift_closure_date_is_business_day
            else:
                recovery_from = max(plan.peak_date, plan.tier_raise_date)
                assert 60 <= (plan.recovery_end_date - recovery_from).days <= 120

    def test_build_drift_plans_third_past_limit(self, plan_rows: list[Row]) -> None:
        """SRC-B.2: about a third of the drifting merchants peak past the limit,
        at 1.6% to 2.4%, and are suspended then closed; the others peak at 0.9%
        to 1.4% and recover."""
        past_limit_plans = [plan for plan in plan_rows if plan.limit_date is not None]

        # A third of 58, ± 2 standard deviations; the seed is fixed.
        assert 12 <= len(past_limit_plans) <= 27
        for plan in plan_rows:
            is_past_limit = plan.limit_date is not None
            peak_range = (
                (Decimal("0.0160"), Decimal("0.0240"))
                if is_past_limit
                else (Decimal("0.0090"), Decimal("0.0140"))
            )
            assert peak_range[0] <= plan.peak_dispute_rate <= peak_range[1]
            assert (plan.suspension_date is not None) == is_past_limit
            assert (plan.drift_closure_date is not None) == is_past_limit
            assert (plan.recovery_end_date is None) == is_past_limit

    def test_build_drift_plans_spec_run_near_src_b2_targets(
        self, drift: MerchantDrift, drift_plans: DataFrame, ordinary_changes: DataFrame
    ) -> None:
        """SRC-B.2: on the spec's run, the planned watch band on end_date is near
        its target of 10, and the crossings of the limit in the last quarter
        near 3."""
        info_lines = drift.summarize_drift_plans(drift_plans, ordinary_changes).info_lines
        watch_band_count, last_quarter_count = (
            int(re.match(r"[^:]+: (\d+)", line).group(1))  # type: ignore[union-attr]
            for line in info_lines[:2]
        )

        assert 4 <= watch_band_count <= 17
        assert 1 <= last_quarter_count <= 8

    def test_build_drift_plans_same_seed_same_rows(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        calendar: BusinessCalendar,
        plan_rows: list[Row],
    ) -> None:
        """SRC-C.4: the same seed gives the same drift plans; another seed, other
        ones."""
        other_seed_scenario = GenerationScenario(
            start_date=SPEC_SCENARIO.start_date,
            end_date=SPEC_SCENARIO.end_date,
            scale=SPEC_SCENARIO.scale,
            seed=43,
            dispute_window_days=SPEC_SCENARIO.dispute_window_days,
        )

        rebuilt = make_drift(calendar).build_drift_plans(
            build_merchant_plans(spark, SPEC_SCENARIO, merchant_categories)
        )
        other_seed = make_drift(calendar, other_seed_scenario).build_drift_plans(
            build_merchant_plans(spark, other_seed_scenario, merchant_categories)
        )

        original = {tuple(plan) for plan in plan_rows}
        assert {tuple(plan) for plan in rebuilt.collect()} == original
        assert len(original & {tuple(plan) for plan in other_seed.collect()}) == 0

    def test_build_drift_plans_missing_column_raises_error(
        self, drift: MerchantDrift, merchant_plans: DataFrame
    ) -> None:
        """The merchant plans must have every column the drift reads."""
        with pytest.raises(KeyError, match="the table has no size_weight column"):
            drift.build_drift_plans(merchant_plans.drop("size_weight"))

    def test_build_planned_dispute_rate_follows_plan(
        self, spark: SparkSession, drift: MerchantDrift
    ) -> None:
        """SRC-B.2: the planned rate climbs in a straight line from 0.40% to the
        peak; a merchant past the limit holds it until its closure; the others
        hold it until the later of the peak and the raise, then fall back to
        0.40% at the recovery end. Outside the drift it is null."""
        drift_plans = make_drift_plans(
            spark,
            [
                {
                    "merchant_id": "mer_00001",
                    "drift_start_date": date(2026, 1, 1),
                    "peak_date": date(2026, 3, 2),
                    "peak_dispute_rate": Decimal("0.0100"),
                    "tier_raise_date": date(2026, 4, 1),
                    "recovery_end_date": date(2026, 5, 31),
                },
                {
                    "merchant_id": "mer_00002",
                    "drift_start_date": date(2026, 1, 1),
                    "peak_date": date(2026, 3, 2),
                    "peak_dispute_rate": Decimal("0.0200"),
                    "tier_raise_date": date(2026, 2, 20),
                    "limit_date": date(2026, 2, 12),
                    "suspension_date": date(2026, 4, 1),
                    "drift_closure_date": date(2026, 6, 15),
                },
            ],
        )
        days = [
            date(2025, 12, 31),
            date(2026, 1, 1),
            date(2026, 1, 31),
            date(2026, 3, 2),
            date(2026, 3, 20),
            date(2026, 5, 1),
            date(2026, 5, 31),
            date(2026, 6, 14),
            date(2026, 6, 15),
        ]
        rates = drift_plans.select(
            "merchant_id",
            *[
                drift.build_planned_dispute_rate(F.lit(on_date)).alias(str(on_date))
                for on_date in days
            ],
        ).collect()
        rates_by_merchant = {row.merchant_id: list(row)[1:] for row in rates}

        assert rates_by_merchant["mer_00001"] == pytest.approx(
            [None, 0.004, 0.007, 0.01, 0.01, 0.007, None, None, None]
        )
        assert rates_by_merchant["mer_00002"] == pytest.approx(
            [None, 0.004, 0.012, 0.02, 0.02, 0.02, 0.02, 0.02, None]
        )

    def test_apply_drifts_adds_reactions(
        self, calendar: BusinessCalendar, changes: DataFrame, plan_rows: list[Row]
    ) -> None:
        """SRC-B.2, SRC-B.6, SRC-9.5: each drifting merchant gets its tier raise, and its
        suspension and closure when planned, on the planned business day in
        working hours, up to end_date."""
        reactions_by_key = {
            (change.merchant_id, change.change_kind): change
            for change in collect_change_rows(changes, calendar)
            if change.change_kind
            in (ChangeKind.DRIFT_TIER_RAISE.value, ChangeKind.SUSPENSION.value)
        }
        closures_by_merchant = {
            change.merchant_id: change
            for change in collect_change_rows(
                changes.where(F.col("change_kind") == ChangeKind.CLOSURE.value),
                calendar,
            )
        }
        end_date = SPEC_SCENARIO.end_date

        for plan in plan_rows:
            planned_reactions = [
                (ChangeKind.DRIFT_TIER_RAISE, plan.tier_raise_date),
                (ChangeKind.SUSPENSION, plan.suspension_date),
            ]
            for change_kind, planned_date in planned_reactions:
                reaction = reactions_by_key.get((plan.merchant_id, change_kind.value))
                if planned_date is None or planned_date > end_date:
                    assert reaction is None
                    continue
                assert reaction.eastern_date == planned_date
                assert reaction.is_business_day
                assert reaction.is_in_working_hours
            if (
                plan.drift_closure_date is not None
                and plan.drift_closure_date <= end_date
            ):
                closure = closures_by_merchant[plan.merchant_id]
                assert closure.eastern_date == plan.drift_closure_date
                assert closure.is_in_working_hours
        tier_raises = [
            reaction
            for (_, change_kind), reaction in reactions_by_key.items()
            if change_kind == ChangeKind.DRIFT_TIER_RAISE.value
        ]
        suspensions = [
            reaction
            for (_, change_kind), reaction in reactions_by_key.items()
            if change_kind == ChangeKind.SUSPENSION.value
        ]
        assert tier_raises
        assert all(raise_.tier_move == TierMove.RAISE.value for raise_ in tier_raises)
        assert suspensions
        assert all(suspension.status == "suspended" for suspension in suspensions)

    def test_apply_drifts_pauses_ordinary_changes(
        self,
        calendar: BusinessCalendar,
        ordinary_changes: DataFrame,
        changes: DataFrame,
        plan_rows: list[Row],
    ) -> None:
        """SRC-B.2: no ordinary tier review during a drift; from its suspension
        on, a suspended merchant has only its drift's suspension and closure;
        every other ordinary change stays as it was."""
        plans_by_merchant = {plan.merchant_id: plan for plan in plan_rows}
        reaction_kinds = {ChangeKind.DRIFT_TIER_RAISE.value, ChangeKind.SUSPENSION.value}
        first_record_kinds = {kind.value for kind in FIRST_RECORD_KINDS}
        applied = collect_change_rows(changes, calendar)
        suspension_times = {
            change.merchant_id: change.updated_at
            for change in applied
            if change.change_kind == ChangeKind.SUSPENSION.value
        }

        def is_paused(change: Row) -> bool:
            """Tell whether the drift removes an ordinary change."""
            plan = plans_by_merchant.get(change.merchant_id)
            if plan is None or change.change_kind in first_record_kinds:
                return False
            suspension_time = suspension_times.get(change.merchant_id)
            if suspension_time and change.updated_at >= suspension_time:
                return True
            return change.change_kind == ChangeKind.TIER_REVIEW.value and (
                plan.drift_start_date <= change.eastern_date <= get_drift_end_date(plan)
            )

        expected_kept = {
            tuple(change[: len(CHANGE_COLUMN_TYPES)])
            for change in collect_change_rows(ordinary_changes, calendar)
            if not is_paused(change)
        }
        kept = {
            tuple(change[: len(CHANGE_COLUMN_TYPES)])
            for change in applied
            if change.change_kind not in reaction_kinds
            and not (
                change.change_kind == ChangeKind.CLOSURE.value
                and change.merchant_id in plans_by_merchant
                and plans_by_merchant[change.merchant_id].drift_closure_date
                == change.eastern_date
            )
        }

        assert kept == expected_kept
        assert len(expected_kept) < ordinary_changes.count()
        assert suspension_times
        for change in applied:
            suspension_time = suspension_times.get(change.merchant_id)
            if suspension_time and change.updated_at >= suspension_time:
                assert change.change_kind in (
                    ChangeKind.SUSPENSION.value,
                    ChangeKind.CLOSURE.value,
                )

    def test_apply_drifts_suspension_day_keeps_earlier_changes(
        self, spark: SparkSession, drift: MerchantDrift
    ) -> None:
        """SRC-B.2: an ordinary change earlier on the suspension's day, before
        working hours, stays; one later that day, after working hours, and one
        the day after are removed."""
        drift_plans = make_drift_plans(
            spark,
            [
                {
                    "merchant_id": "mer_00002",
                    "drift_start_date": date(2026, 1, 1),
                    "peak_date": date(2026, 3, 2),
                    "peak_dispute_rate": Decimal("0.0200"),
                    "watch_line_date": date(2026, 1, 12),
                    "limit_date": date(2026, 2, 12),
                    "tier_raise_date": date(2026, 3, 16),
                    "suspension_date": date(2026, 4, 1),
                    "drift_closure_date": date(2026, 5, 15),
                },
            ],
        )
        category_change = {
            "merchant_id": "mer_00002",
            "change_kind": ChangeKind.CATEGORY_CHANGE.value,
            "mcc": "5999",
        }
        ordinary_changes = make_changes(
            spark,
            [
                # 07:30 and 21:30 US Eastern on the suspension's day, then the next day.
                {**category_change, "updated_at": "2026-04-01 11:30:00"},
                {**category_change, "updated_at": "2026-04-02 01:30:00"},
                {**category_change, "updated_at": "2026-04-02 15:00:00"},
            ],
        )

        changes = drift.apply_drifts(ordinary_changes, drift_plans)
        kept_times = [
            str(change.updated_at)
            for change in changes.where(
                F.col("change_kind") == ChangeKind.CATEGORY_CHANGE.value
            )
            .select(
                F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("updated_at")
            )
            .collect()
        ]

        assert kept_times == ["2026-04-01 11:30:00"]

    def test_apply_drifts_missing_column_raises_error(
        self,
        drift: MerchantDrift,
        ordinary_changes: DataFrame,
        drift_plans: DataFrame,
    ) -> None:
        """The drift plans must have every column of their format."""
        with pytest.raises(KeyError, match="the table has no tier_raise_date column"):
            drift.apply_drifts(ordinary_changes, drift_plans.drop("tier_raise_date"))

    def test_summarize_drift_plans_counts_match_plans(
        self,
        drift: MerchantDrift,
        drift_plans: DataFrame,
        plan_rows: list[Row],
        ordinary_changes: DataFrame,
        changes: DataFrame,
    ) -> None:
        """SRC-B.2: the report counts the drifting merchants, those past the
        limit, the planned watch band on end_date, the limit crossings in the
        last quarter, and the ordinary changes the drifts remove, as the plans
        and changes hold them; the two checks pass."""
        end_date = SPEC_SCENARIO.end_date
        watch_band_count = (
            drift_plans.withColumn(
                "rate_at_end", drift.build_planned_dispute_rate(F.lit(end_date))
            )
            .where(
                (F.col("rate_at_end") >= 0.0075)
                & (F.col("rate_at_end") < 0.015)
                & (
                    F.col("suspension_date").isNull()
                    | (F.col("suspension_date") > F.lit(end_date))
                )
            )
            .count()
        )
        last_quarter_count = sum(
            plan.limit_date is not None
            and LAST_QUARTER_START <= plan.limit_date <= end_date
            for plan in plan_rows
        )
        past_limit_count = sum(plan.limit_date is not None for plan in plan_rows)
        removed_counts = {
            row.change_kind: row["count"]
            for row in ordinary_changes.exceptAll(changes)
            .groupBy("change_kind")
            .count()
            .collect()
        }

        report = drift.summarize_drift_plans(drift_plans, ordinary_changes)

        assert report.title == "merchant drift report"
        assert report.info_lines == (
            f"planned watch band on end_date: {watch_band_count} "
            "(SRC-B.2 target about 10)",
            f"crossing the limit in the last 3 months: {last_quarter_count} "
            "(SRC-B.2 target about 3)",
            format_change_counts("ordinary changes removed", removed_counts),
        )
        assert removed_counts.get(ChangeKind.TIER_REVIEW.value, 0) > 0
        assert [(check.name, check.actual_count) for check in report.count_checks] == [
            ("drifting merchants", SPEC_DRIFTING_COUNT),
            ("past the limit", past_limit_count),
        ]
        assert all(check.is_in_range() for check in report.count_checks)

    def test_summarize_drift_plans_too_few_merchants_raises_error(
        self, drift: MerchantDrift, drift_plans: DataFrame, ordinary_changes: DataFrame
    ) -> None:
        """SRC-B.2: fewer drifting merchants than 5% stops the job."""
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the plans have 55 drifting merchants, expected 58; "
                "too few merchants qualify"
            ),
        ):
            drift.summarize_drift_plans(drift_plans.limit(55), ordinary_changes)
