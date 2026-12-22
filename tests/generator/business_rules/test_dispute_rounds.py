import math
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import Column, DataFrame, SparkSession

from corvella.generator.business_rules.dispute_rounds import (
    AUTO_ACCEPTED_OUTCOME,
    DISPUTE_ROUND_COLUMN_TYPES,
    EXPIRED_OUTCOME,
    FIRST_CHARGEBACK_STAGE,
    FIRST_ROUND_OUTCOME_SHARES,
    LATE_EVIDENCE_STEP,
    LOST_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    NEVER_NOTIFIED_STEP,
    STALL_STEP_SHARES,
    WIN_RATE_BY_CATEGORY,
    WON_OUTCOME,
    DisputeRoundBuilder,
)
from corvella.generator.business_rules.disputes import DISPUTE_BATCH_HOURS
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

EASTERN_TIME_ZONE = "America/New_York"

TIMESTAMP_COLUMNS = (
    "opened_ts",
    "case_opened_ts",
    "auto_accepted_ts",
    "merchant_notified_ts",
    "evidence_received_ts",
    "evidence_submitted_ts",
    "merchant_accepted_ts",
    "ruling_ts",
)

WORKING_STEPS = (
    "merchant_notified_ts",
    "evidence_received_ts",
    "evidence_submitted_ts",
    "merchant_accepted_ts",
)

FIRST_RECEIVED_DATE = date(2026, 2, 23)
"""A Monday: the hand-made notices run over 8 weeks across the March daylight
saving change."""

CATEGORIES = tuple(sorted(WIN_RATE_BY_CATEGORY))


def list_business_days(first_date: date, day_count: int) -> list[date]:
    """List `day_count` business days from `first_date` on."""
    business_days: list[date] = []
    on_date = first_date
    while len(business_days) < day_count:
        if on_date.weekday() < 5:
            business_days.append(on_date)
        on_date += timedelta(days=1)
    return business_days


def count_business_days(start_date: date, end_date: date) -> int:
    """Count the business days after `start_date`, up to and including `end_date`."""
    return sum(
        1
        for offset in range(1, (end_date - start_date).days + 1)
        if (start_date + timedelta(days=offset)).weekday() < 5
    )


def make_disputes(
    spark: SparkSession,
    dispute_count: int,
    amount: str = "100.00",
    categories: tuple[str, ...] = CATEGORIES,
) -> DataFrame:
    """Make hand-made disputes: notices on 40 business days at the four batch
    hours, the categories in turn."""
    received_dates = list_business_days(FIRST_RECEIVED_DATE, 40)
    batch_seconds = F.array(
        *[
            F.lit(
                int(datetime.combine(received_date, datetime.min.time(), UTC).timestamp())
                + hour * 3600
            )
            for received_date in received_dates
            for hour in DISPUTE_BATCH_HOURS
        ]
    )
    batch_count = len(received_dates) * len(DISPUTE_BATCH_HOURS)
    category_array = F.array(*[F.lit(category) for category in categories])
    return spark.range(dispute_count).select(
        F.concat(F.lit("dsp_"), F.col("id").cast("string")).alias("dispute_id"),
        F.concat(F.lit("pay_"), F.col("id").cast("string")).alias("payment_id"),
        F.lit(Decimal(amount)).cast("decimal(18,2)").alias("dispute_amount"),
        F.element_at(
            category_array, (F.pmod(F.col("id"), F.lit(len(categories))) + 1).cast("int")
        ).alias("reason_category"),
        F.timestamp_seconds(
            F.element_at(
                batch_seconds, (F.pmod(F.col("id"), F.lit(batch_count)) + 1).cast("int")
            )
        ).alias("received_ts"),
    )


def to_eastern_text(timestamp: Column) -> Column:
    """Write a UTC timestamp as US Eastern wall-clock text."""
    return F.date_format(
        F.from_utc_timestamp(timestamp, EASTERN_TIME_ZONE), "yyyy-MM-dd HH:mm:ss"
    )


def collect_rounds(rounds: DataFrame) -> list[dict[str, Any]]:
    """Collect the rounds, each timestamp as a naive US Eastern datetime and, as
    `<column>_utc`, a UTC-aware one."""
    columns = [
        column_name
        for column_name in DISPUTE_ROUND_COLUMN_TYPES
        if column_name not in TIMESTAMP_COLUMNS
    ]
    selected = rounds.select(
        *columns,
        *[
            to_eastern_text(F.col(column_name)).alias(column_name)
            for column_name in TIMESTAMP_COLUMNS
        ],
        *[
            F.date_format(F.col(column_name), "yyyy-MM-dd HH:mm:ss").alias(
                f"{column_name}_utc"
            )
            for column_name in TIMESTAMP_COLUMNS
        ],
    )
    collected = []
    for row in selected.collect():
        values = row.asDict()
        for column_name in TIMESTAMP_COLUMNS:
            for key in (column_name, f"{column_name}_utc"):
                text = values[key]
                values[key] = None if text is None else datetime.fromisoformat(text)
            if values[f"{column_name}_utc"] is not None:
                values[f"{column_name}_utc"] = values[f"{column_name}_utc"].replace(
                    tzinfo=UTC
                )
        collected.append(values)
    return collected


def assert_share(actual_count: int, chance_count: int, share: float) -> None:
    """Assert a count is within 4 standard deviations of `chance_count × share`."""
    expected_count = chance_count * share
    spread = 4 * math.sqrt(chance_count * share * (1 - share))
    assert abs(actual_count - expected_count) <= spread, (
        f"{actual_count} of {chance_count}, expected {expected_count:.0f} ± {spread:.0f}"
    )


@pytest.fixture(scope="module")
def many_rounds(
    spark: SparkSession, month_round_builder: DisputeRoundBuilder
) -> list[dict[str, Any]]:
    """Return the first rounds of 40,000 hand-made disputes of $100."""
    return collect_rounds(
        month_round_builder.build_first_rounds(make_disputes(spark, 40_000))
    )


class TestDisputeRoundBuilder:
    """Tests of DisputeRoundBuilder: outcomes, deadlines and case timing."""

    def test_build_first_rounds_respond_by_thirty_days_after_notice(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-6.8: respond_by is the notice's date + 30 days, for notices on
        every weekday, before and after the March daylight saving change."""
        received_weekdays = {row["opened_ts"].weekday() for row in many_rounds}

        assert received_weekdays == {0, 1, 2, 3, 4}
        assert all(
            row["respond_by"] == row["opened_ts"].date() + timedelta(days=30)
            for row in many_rounds
        )
        assert {row["stage"] for row in many_rounds} == {FIRST_CHARGEBACK_STAGE}

    def test_build_first_rounds_under_limit_auto_accepted(
        self, spark: SparkSession, month_round_builder: DisputeRoundBuilder
    ) -> None:
        """SRC-6.9, SRC-8.3: $24.99 is auto-accepted and $25.00 is not; an
        auto-accepted case opens within an hour of the notice, is accepted at
        the same time, and has no other step."""
        disputes = make_disputes(spark, 200, "24.99").unionByName(
            make_disputes(spark, 200, "25.00").withColumn(
                "dispute_id", F.concat(F.col("dispute_id"), F.lit("_25"))
            )
        )

        rows = collect_rounds(month_round_builder.build_first_rounds(disputes))
        under_limit = [row for row in rows if row["round_amount"] == Decimal("24.99")]
        at_limit = [row for row in rows if row["round_amount"] == Decimal("25.00")]

        assert {row["outcome"] for row in under_limit} == {AUTO_ACCEPTED_OUTCOME}
        assert AUTO_ACCEPTED_OUTCOME not in {row["outcome"] for row in at_limit}
        for row in under_limit:
            delay = row["case_opened_ts_utc"] - row["opened_ts_utc"]
            assert timedelta(0) <= delay < timedelta(hours=1)
            assert row["auto_accepted_ts"] == row["case_opened_ts"]
            assert row["analyst_id"] is None
            assert all(row[step] is None for step in (*WORKING_STEPS, "ruling_ts"))

    def test_build_first_rounds_outcome_shares(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-6.9, SRC-8.9, SRC-B.4: disputes of $25 or more are merchant
        accepted, expired or fought in the shares 13, 18 and 57 out of 88, and
        the expired ones stall 55% with no evidence, 30% with late evidence and
        15% never notified, each within 4 standard deviations."""
        outcome_total = sum(FIRST_ROUND_OUTCOME_SHARES.values())
        fought_count = sum(
            1 for row in many_rounds if row["outcome"] in (WON_OUTCOME, LOST_OUTCOME)
        )
        expired = [row for row in many_rounds if row["outcome"] == EXPIRED_OUTCOME]
        accepted_count = sum(
            1 for row in many_rounds if row["outcome"] == MERCHANT_ACCEPTED_OUTCOME
        )

        assert_share(accepted_count, len(many_rounds), 13 / outcome_total)
        assert_share(len(expired), len(many_rounds), 18 / outcome_total)
        assert_share(fought_count, len(many_rounds), 57 / outcome_total)
        for step, share in STALL_STEP_SHARES.items():
            step_count = sum(1 for row in expired if row["stall_step"] == step)
            assert_share(step_count, len(expired), share / 100)
        assert all(
            row["stall_step"] is None
            for row in many_rounds
            if row["outcome"] != EXPIRED_OUTCOME
        )

    def test_build_first_rounds_win_rate_by_category(
        self, spark: SparkSession, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-6.10: each category's fought disputes (about 4,500 each) are won
        at its rate."""
        categories = {
            row["dispute_id"]: row["reason_category"]
            for row in make_disputes(spark, 40_000).collect()
        }

        for category, win_rate in WIN_RATE_BY_CATEGORY.items():
            fought = [
                row
                for row in many_rounds
                if row["outcome"] in (WON_OUTCOME, LOST_OUTCOME)
                and categories[row["dispute_id"]] == category
            ]
            won_count = sum(1 for row in fought if row["outcome"] == WON_OUTCOME)
            assert_share(won_count, len(fought), win_rate)

    def test_build_first_rounds_notified_delay(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-8.4: the merchant is notified 0 to 3 business days after the case
        opens, with a median of 1, or 4 to 10 for about 5% of cases; the
        never-notified and auto-accepted cases have no notification."""
        delays = [
            count_business_days(
                row["case_opened_ts"].date(), row["merchant_notified_ts"].date()
            )
            for row in many_rounds
            if row["merchant_notified_ts"] is not None
        ]
        never_notified = [
            row for row in many_rounds if row["stall_step"] == NEVER_NOTIFIED_STEP
        ]

        assert min(delays) == 0
        assert max(delays) == 10
        assert sorted(delays)[len(delays) // 2] == 1
        assert_share(sum(1 for delay in delays if delay >= 4), len(delays), 0.05)
        assert all(row["merchant_notified_ts"] is None for row in never_notified)
        assert len(delays) == len(many_rounds) - len(never_notified)

    def test_build_first_rounds_notified_same_day_after_opening(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-8.4, SRC-8.3: a notification on the day the case opens comes after it."""
        same_day = [
            row
            for row in many_rounds
            if row["merchant_notified_ts"] is not None
            and row["merchant_notified_ts"].date() == row["case_opened_ts"].date()
        ]

        assert len(same_day) > 1000
        assert all(
            row["merchant_notified_ts"] > row["case_opened_ts"] for row in same_day
        )

    def test_build_first_rounds_fought_evidence_timing(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-8.5, SRC-8.6: a fought dispute's evidence arrives 3 to 25 days
        after notification, 20% of them after day 20 from the chargeback; it is
        submitted 1 to 5 business days later, on or before respond_by."""
        fought = [
            row for row in many_rounds if row["outcome"] in (WON_OUTCOME, LOST_OUTCOME)
        ]
        evidence_dates = [row["evidence_received_ts"].date() for row in fought]

        for row, evidence_date in zip(fought, evidence_dates, strict=True):
            days_after_notified = (
                evidence_date - row["merchant_notified_ts"].date()
            ).days
            submit_days = count_business_days(
                evidence_date, row["evidence_submitted_ts"].date()
            )
            assert 3 <= days_after_notified <= 25
            assert 1 <= submit_days <= 5
            assert row["evidence_submitted_ts"].date() <= row["respond_by"]
        after_limit_count = sum(
            1
            for row, evidence_date in zip(fought, evidence_dates, strict=True)
            if (evidence_date - row["opened_ts"].date()).days > 20
        )
        assert_share(after_limit_count, len(fought), 0.20)

    def test_build_first_rounds_late_evidence_not_submitted(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-8.9, SRC-8.6: late evidence arrives from day 24 after the
        chargeback, with at most 4 business days left before respond_by, fewer
        than the analyst's 1 to 5, and is never submitted. It comes within 25
        days of notification, or 26 when days 24 and 25 fall on a weekend
        (decision B1)."""
        late = [row for row in many_rounds if row["stall_step"] == LATE_EVIDENCE_STEP]

        for row in late:
            evidence_date = row["evidence_received_ts"].date()
            assert (evidence_date - row["opened_ts"].date()).days >= 24
            assert count_business_days(evidence_date, row["respond_by"]) <= 4
            assert (evidence_date - row["merchant_notified_ts"].date()).days <= 26
            assert row["evidence_submitted_ts"] is None
            assert row["ruling_ts"] is None
        assert len(late) > 500

    def test_build_first_rounds_merchant_accepted_timing(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-8.7: the merchant accepts 2 to 15 days after notification, on or
        before respond_by, and nothing follows."""
        accepted = [
            row for row in many_rounds if row["outcome"] == MERCHANT_ACCEPTED_OUTCOME
        ]

        for row in accepted:
            accepted_date = row["merchant_accepted_ts"].date()
            assert 2 <= (accepted_date - row["merchant_notified_ts"].date()).days <= 15
            assert accepted_date <= row["respond_by"]
            assert row["evidence_received_ts"] is None
        assert all(
            row["merchant_accepted_ts"] is None
            for row in many_rounds
            if row["outcome"] != MERCHANT_ACCEPTED_OUTCOME
        )

    def test_build_first_rounds_ruling_timing_and_amount(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-6.9, SRC-6.10: the ruling's notice comes 20 to 45 days after the
        submission (47 when rolled from a weekend), in a business-day batch; a
        won dispute returns its amount, a lost one 0, any other none."""
        fought = [
            row for row in many_rounds if row["outcome"] in (WON_OUTCOME, LOST_OUTCOME)
        ]

        for row in fought:
            ruling_utc = row["ruling_ts_utc"]
            days_after_submit = (
                ruling_utc.date() - row["evidence_submitted_ts"].date()
            ).days
            assert 20 <= days_after_submit <= 47
            assert ruling_utc.weekday() < 5
            assert ruling_utc.hour in DISPUTE_BATCH_HOURS
            assert (ruling_utc.minute, ruling_utc.second) == (0, 0)
            expected_amount = (
                row["round_amount"] if row["outcome"] == WON_OUTCOME else Decimal("0.00")
            )
            assert row["returned_amount"] == expected_amount
        assert all(
            row["returned_amount"] is None and row["ruling_ts"] is None
            for row in many_rounds
            if row["outcome"] not in (WON_OUTCOME, LOST_OUTCOME)
        )

    def test_build_first_rounds_actions_in_working_hours(
        self, many_rounds: list[dict[str, Any]]
    ) -> None:
        """SRC-8.10, SRC-8.3: every analyst and merchant step falls from 8:00 to
        20:00 US Eastern on a business day, and comes after the step before."""
        order = (
            "case_opened_ts",
            "merchant_notified_ts",
            "evidence_received_ts",
            "evidence_submitted_ts",
        )

        for row in many_rounds:
            for step in WORKING_STEPS:
                if row[step] is None:
                    continue
                assert row[step].weekday() < 5
                assert 8 <= row[step].hour < 20
            steps_taken = [row[step] for step in order if row[step] is not None]
            assert steps_taken == sorted(steps_taken)
            assert len(set(steps_taken)) == len(steps_taken)

    def test_build_first_rounds_same_inputs_same_rounds(
        self, spark: SparkSession, month_round_builder: DisputeRoundBuilder
    ) -> None:
        """SRC-C.4: two builds of the same disputes, one repartitioned, are equal."""
        disputes = make_disputes(spark, 2_000)

        first_build = month_round_builder.build_first_rounds(disputes)
        second_build = month_round_builder.build_first_rounds(disputes.repartition(7))

        assert sorted(first_build.collect()) == sorted(second_build.collect())

    def test_build_first_rounds_unknown_category_stops_the_job(
        self, spark: SparkSession, month_round_builder: DisputeRoundBuilder
    ) -> None:
        disputes = make_disputes(spark, 50, categories=("travel",))

        with pytest.raises(
            SparkRuntimeException,
            match="no win rate for reason_category travel of payment",
        ):
            month_round_builder.build_first_rounds(disputes).collect()

    @pytest.mark.parametrize("limit", [Decimal("0"), Decimal("-1")])
    def test_init_limit_not_positive_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        limit: Decimal,
    ) -> None:
        with pytest.raises(
            ValueError, match=f"auto_accept_limit must be above 0, got {limit}"
        ):
            DisputeRoundBuilder(month_scenario, month_calendar, limit)

    def test_build_first_rounds_missing_column_raises_error(
        self, spark: SparkSession, month_round_builder: DisputeRoundBuilder
    ) -> None:
        disputes = make_disputes(spark, 10).drop("dispute_amount")

        with pytest.raises(KeyError, match="dispute_amount"):
            month_round_builder.build_first_rounds(disputes)

    def test_summarize_first_rounds_counts(
        self,
        month_round_builder: DisputeRoundBuilder,
        month_first_rounds: DataFrame,
        month_disputes: DataFrame,
    ) -> None:
        """SRC-6.9: the report on the hand-made month."""
        report = month_round_builder.summarize_first_rounds(
            month_first_rounds, month_disputes
        )

        assert report.title == "first round report"
        assert report.list_lines() == [
            "rounds: 51",
            "expired by stall step: 2 never notified, 4 no evidence, 3 late evidence",
            "won of fought by category: fraud 2/4, merchandise_not_received 3/6, "
            "not_as_described 0/3, subscription_cancelled 0/6, processing_error 5/7",
            "respond_by 30 days after the notice: 51 (expected 51) ok",
            "auto-accepted: 7 (expected 7) ok",
            "merchant accepted: 9 (expected 6, range 0 to 16) ok",
            "expired: 9 (expected 9, range 0 to 20) ok",
            "fought: 26 (expected 28, range 16 to 41) ok",
            "expired, no evidence: 4 (expected 5, range 0 to 11) ok",
            "expired, late evidence: 3 (expected 3, range 0 to 8) ok",
            "expired, never notified: 2 (expected 1, range 0 to 6) ok",
            "won: 10 (expected 12, range 2 to 22) ok",
            "fought evidence after the 20-day limit: 5 (expected 5, range 0 to 13) ok",
        ]

    def test_summarize_first_rounds_action_out_of_order_raises_error(
        self,
        spark: SparkSession,
        month_round_builder: DisputeRoundBuilder,
        save_table: Callable[[DataFrame], DataFrame],
    ) -> None:
        """SRC-8.6: a round whose evidence is submitted before it arrived stops
        the run."""
        disputes = save_table(make_disputes(spark, 200))
        rounds = save_table(month_round_builder.build_first_rounds(disputes))
        broken_id = (
            rounds.where(F.col("evidence_submitted_ts").isNotNull())
            .orderBy("dispute_id")
            .first()["dispute_id"]
        )
        broken_rounds = rounds.withColumn(
            "evidence_submitted_ts",
            F.when(
                F.col("dispute_id") == broken_id,
                F.col("evidence_received_ts") - F.expr("INTERVAL 1 HOUR"),
            ).otherwise(F.col("evidence_submitted_ts")),
        )

        with pytest.raises(ValueError, match="steps out of order: 1, expected 0"):
            month_round_builder.summarize_first_rounds(broken_rounds, disputes)

    def test_summarize_first_rounds_missing_round_raises_error(
        self,
        spark: SparkSession,
        month_round_builder: DisputeRoundBuilder,
        save_table: Callable[[DataFrame], DataFrame],
    ) -> None:
        disputes = save_table(make_disputes(spark, 20))
        rounds = month_round_builder.build_first_rounds(disputes).where(
            F.col("dispute_id") != "dsp_0"
        )

        with pytest.raises(ValueError, match="rounds: 19, expected 20"):
            month_round_builder.summarize_first_rounds(rounds, disputes)
