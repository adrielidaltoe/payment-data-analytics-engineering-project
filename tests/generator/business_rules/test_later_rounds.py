import math
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.sql import Column, DataFrame, SparkSession

from corvella.generator.business_rules.dispute_rounds import (
    AUTO_ACCEPTED_OUTCOME,
    DISPUTE_ROUND_COLUMN_TYPES,
    EXPIRED_OUTCOME,
    FIRST_CHARGEBACK_STAGE,
    LOST_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    WON_OUTCOME,
)
from corvella.generator.business_rules.disputes import DISPUTE_BATCH_HOURS
from corvella.generator.business_rules.later_rounds import (
    ARBITRATION_SHARE,
    ARBITRATION_STAGE,
    LATER_ROUND_WIN_RATE,
    PRE_ARBITRATION_ACCEPT_SHARE,
    PRE_ARBITRATION_SHARE,
    PRE_ARBITRATION_STAGE,
    ArbitrationBuilder,
    PreArbitrationBuilder,
)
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

FIRST_RULING_DATE = date(2026, 2, 23)
"""A Monday: the hand-made wins run over 8 weeks across the March daylight
saving change."""

SMALL_AMOUNT = Decimal("50.00")
LARGE_AMOUNT = Decimal("500.00")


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


def make_first_rounds(
    spark: SparkSession,
    round_count: int,
    amounts: tuple[Decimal, ...] = (Decimal("100.00"),),
    outcome: str = WON_OUTCOME,
) -> DataFrame:
    """Make hand-made first rounds with one outcome: rulings on 40 business days
    at the four batch hours, the amounts in turn, analysts ops_001 to ops_012."""
    ruling_dates = list_business_days(FIRST_RULING_DATE, 40)
    batch_seconds = F.array(
        *[
            F.lit(
                int(datetime.combine(ruling_date, datetime.min.time(), UTC).timestamp())
                + hour * 3600
            )
            for ruling_date in ruling_dates
            for hour in DISPUTE_BATCH_HOURS
        ]
    )
    batch_count = len(ruling_dates) * len(DISPUTE_BATCH_HOURS)
    amount_array = F.array(*[F.lit(amount).cast("decimal(18,2)") for amount in amounts])
    round_id = F.col("id")
    ruling_ts = F.timestamp_seconds(
        F.element_at(
            batch_seconds, (F.pmod(round_id, F.lit(batch_count)) + 1).cast("int")
        )
    )
    round_amount = F.element_at(
        amount_array, (F.pmod(round_id, F.lit(len(amounts))) + 1).cast("int")
    )
    is_ruled = outcome in (WON_OUTCOME, LOST_OUTCOME)
    values: dict[str, Column] = {
        "dispute_id": F.concat(F.lit("dsp_"), round_id.cast("string")),
        "stage": F.lit(FIRST_CHARGEBACK_STAGE),
        "opened_ts": ruling_ts - F.expr("INTERVAL 40 DAYS"),
        "respond_by": F.to_date(ruling_ts - F.expr("INTERVAL 10 DAYS")),
        "round_amount": round_amount,
        "outcome": F.lit(outcome),
        "analyst_id": F.concat(
            F.lit("ops_"),
            F.lpad((F.pmod(round_id, F.lit(12)) + 1).cast("string"), 3, "0"),
        ),
    }
    if is_ruled:
        values["ruling_ts"] = ruling_ts
        values["returned_amount"] = (
            round_amount if outcome == WON_OUTCOME else F.lit(Decimal("0.00"))
        )
    return spark.range(round_count).select(
        *[
            values.get(column_name, F.lit(None)).cast(column_type).alias(column_name)
            for column_name, column_type in DISPUTE_ROUND_COLUMN_TYPES.items()
        ]
    )


def collect_rounds(rounds: DataFrame) -> list[dict[str, Any]]:
    """Collect the rounds, each timestamp as a naive US Eastern datetime and, as
    `<column>_utc`, a naive UTC one."""
    other_columns = [
        column_name
        for column_name in DISPUTE_ROUND_COLUMN_TYPES
        if column_name not in TIMESTAMP_COLUMNS
    ]
    selected = rounds.select(
        *other_columns,
        *[
            F.date_format(
                F.from_utc_timestamp(F.col(column_name), EASTERN_TIME_ZONE),
                "yyyy-MM-dd HH:mm:ss",
            ).alias(column_name)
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
        collected.append(values)
    return collected


def assert_share(actual_count: int, chance_count: int, share: float) -> None:
    """Assert a count is within 4 standard deviations of `chance_count × share`."""
    expected_count = chance_count * share
    spread = 4 * math.sqrt(chance_count * share * (1 - share))
    assert abs(actual_count - expected_count) <= spread, (
        f"{actual_count} of {chance_count}, expected {expected_count:.0f} ± {spread:.0f}"
    )


def assert_business_batch(timestamp_utc: datetime) -> None:
    """Assert a UTC time is one of a business day's dispute batches."""
    assert timestamp_utc.weekday() < 5
    assert timestamp_utc.hour in DISPUTE_BATCH_HOURS
    assert (timestamp_utc.minute, timestamp_utc.second) == (0, 0)


def assert_steps_in_working_hours(rounds: list[dict[str, Any]]) -> None:
    """Assert every analyst and merchant step falls from 8:00 to 20:00 US Eastern
    on a business day, and each step comes after the one before."""
    order = (
        "opened_ts",
        "merchant_notified_ts",
        "evidence_received_ts",
        "evidence_submitted_ts",
        "ruling_ts",
    )
    for row in rounds:
        for step in WORKING_STEPS:
            if row[step] is None:
                continue
            assert row[step].weekday() < 5
            assert 8 <= row[step].hour < 20
        steps_taken = [row[step] for step in order if row[step] is not None]
        assert steps_taken == sorted(steps_taken)
        assert len(set(steps_taken)) == len(steps_taken)


def assert_case_kept(previous_rounds: DataFrame, rounds: list[dict[str, Any]]) -> None:
    """Assert every round keeps its previous round's analyst and amount, and has
    no case opening, auto-acceptance or stall step."""
    previous_values = {
        row["dispute_id"]: (row["analyst_id"], row["round_amount"])
        for row in previous_rounds.select(
            "dispute_id", "analyst_id", "round_amount"
        ).collect()
    }
    for row in rounds:
        assert (row["analyst_id"], row["round_amount"]) == previous_values[
            row["dispute_id"]
        ]
        assert row["case_opened_ts"] is None
        assert row["auto_accepted_ts"] is None
        assert row["stall_step"] is None


@pytest.fixture(scope="module")
def pre_arbitration_builder(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> PreArbitrationBuilder:
    """Return a builder of pre-arbitrations for the month's scenario."""
    return PreArbitrationBuilder(month_scenario, month_calendar)


@pytest.fixture(scope="module")
def arbitration_builder(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> ArbitrationBuilder:
    """Return a builder of arbitrations for the month's scenario."""
    return ArbitrationBuilder(month_scenario, month_calendar)


@pytest.fixture(scope="module")
def many_first_rounds(spark: SparkSession) -> Iterator[DataFrame]:
    """Return 200,000 hand-made won first rounds of $50 and $500 in turn, cached."""
    first_rounds = make_first_rounds(
        spark, 200_000, amounts=(SMALL_AMOUNT, LARGE_AMOUNT)
    ).cache()
    yield first_rounds
    first_rounds.unpersist()


@pytest.fixture(scope="module")
def many_pre_arbitrations_table(
    pre_arbitration_builder: PreArbitrationBuilder, many_first_rounds: DataFrame
) -> Iterator[DataFrame]:
    """Return the pre-arbitrations of the 200,000 won first rounds, cached."""
    pre_arbitrations = pre_arbitration_builder.build_rounds(many_first_rounds).cache()
    yield pre_arbitrations
    pre_arbitrations.unpersist()


@pytest.fixture(scope="module")
def many_arbitrations_table(
    arbitration_builder: ArbitrationBuilder, many_pre_arbitrations_table: DataFrame
) -> Iterator[DataFrame]:
    """Return the arbitrations of those pre-arbitrations, cached."""
    arbitrations = arbitration_builder.build_rounds(many_pre_arbitrations_table).cache()
    yield arbitrations
    arbitrations.unpersist()


@pytest.fixture(scope="module")
def pre_arbitrations(many_pre_arbitrations_table: DataFrame) -> list[dict[str, Any]]:
    """Return the pre-arbitrations of the 200,000 won first rounds, collected."""
    return collect_rounds(many_pre_arbitrations_table)


@pytest.fixture(scope="module")
def arbitrations(many_arbitrations_table: DataFrame) -> list[dict[str, Any]]:
    """Return the arbitrations of those pre-arbitrations, collected."""
    return collect_rounds(many_arbitrations_table)


@pytest.fixture(scope="module")
def month_pre_arbitrations(
    pre_arbitration_builder: PreArbitrationBuilder, month_first_rounds: DataFrame
) -> Iterator[DataFrame]:
    """Return the pre-arbitrations of the hand-made month, cached."""
    pre_arbitrations = pre_arbitration_builder.build_rounds(month_first_rounds).cache()
    yield pre_arbitrations
    pre_arbitrations.unpersist()


class TestPreArbitrationBuilder:
    """Tests of PreArbitrationBuilder: which wins are challenged, the case's
    steps, and the report."""

    def test_build_rounds_share(
        self,
        spark: SparkSession,
        pre_arbitration_builder: PreArbitrationBuilder,
        pre_arbitrations: list[dict[str, Any]],
    ) -> None:
        """SRC-6.11: 15% of won first rounds get a pre-arbitration; other first
        rounds never do."""
        other_first_rounds = [
            make_first_rounds(spark, 2_000, outcome=outcome)
            for outcome in (
                LOST_OUTCOME,
                MERCHANT_ACCEPTED_OUTCOME,
                EXPIRED_OUTCOME,
                AUTO_ACCEPTED_OUTCOME,
            )
        ]

        assert_share(len(pre_arbitrations), 200_000, PRE_ARBITRATION_SHARE)
        assert len({row["dispute_id"] for row in pre_arbitrations}) == len(
            pre_arbitrations
        )
        assert {row["stage"] for row in pre_arbitrations} == {PRE_ARBITRATION_STAGE}
        for first_rounds in other_first_rounds:
            assert pre_arbitration_builder.build_rounds(first_rounds).count() == 0

    def test_build_rounds_opened_timing(
        self, many_first_rounds: DataFrame, pre_arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-6.11, SRC-6.8, SRC-6.5: the notice comes 10 to 30 days after the
        win, in a business-day batch, and respond_by is 30 days after it."""
        win_dates = {
            row["dispute_id"]: row["ruling_date"]
            for row in many_first_rounds.select(
                "dispute_id", F.to_date("ruling_ts").alias("ruling_date")
            ).collect()
        }

        for row in pre_arbitrations:
            opened_utc = row["opened_ts_utc"]
            assert 10 <= (opened_utc.date() - win_dates[row["dispute_id"]]).days <= 30
            assert_business_batch(opened_utc)
            assert row["respond_by"] == opened_utc.date() + timedelta(days=30)

    def test_build_rounds_outcome_shares(
        self, pre_arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-6.11: the merchant accepts 40% of pre-arbitrations and wins half
        of the others; it keeps the round's amount when won, 0 when lost, and
        nothing is kept on an accepted one (decision B2)."""
        accepted = [
            row for row in pre_arbitrations if row["outcome"] == MERCHANT_ACCEPTED_OUTCOME
        ]
        fought = [
            row
            for row in pre_arbitrations
            if row["outcome"] in (WON_OUTCOME, LOST_OUTCOME)
        ]
        won_count = sum(1 for row in fought if row["outcome"] == WON_OUTCOME)

        assert len(accepted) + len(fought) == len(pre_arbitrations)
        assert_share(len(accepted), len(pre_arbitrations), PRE_ARBITRATION_ACCEPT_SHARE)
        assert_share(won_count, len(fought), LATER_ROUND_WIN_RATE)
        assert all(row["returned_amount"] is None for row in accepted)
        for row in fought:
            expected_amount = (
                row["round_amount"] if row["outcome"] == WON_OUTCOME else Decimal("0.00")
            )
            assert row["returned_amount"] == expected_amount

    def test_build_rounds_steps_timing(
        self, pre_arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-8.11: notified 0 to 3 business days after the notice (median 1,
        5% up to 10), after it when the same day; accepted 2 to 15 days later;
        or evidence from 3 days after notification to day 20, submitted 1 to 5
        business days later by respond_by, and ruled 20 to 45 days later (47
        when rolled from a weekend)."""
        notify_delays = []
        for row in pre_arbitrations:
            opened_date = row["opened_ts"].date()
            notified = row["merchant_notified_ts"]
            notify_delays.append(count_business_days(opened_date, notified.date()))
            assert notified > row["opened_ts"]
            if row["outcome"] == MERCHANT_ACCEPTED_OUTCOME:
                accept_days = (row["merchant_accepted_ts"].date() - notified.date()).days
                assert 2 <= accept_days <= 15
                assert row["merchant_accepted_ts"].date() <= row["respond_by"]
                continue
            evidence_date = row["evidence_received_ts"].date()
            submitted_date = row["evidence_submitted_ts"].date()
            assert (evidence_date - notified.date()).days >= 3
            assert (evidence_date - opened_date).days <= 20
            assert 1 <= count_business_days(evidence_date, submitted_date) <= 5
            assert submitted_date <= row["respond_by"]
            ruling_utc = row["ruling_ts_utc"]
            assert 20 <= (ruling_utc.date() - submitted_date).days <= 47
            assert_business_batch(ruling_utc)

        assert min(notify_delays) == 0
        assert max(notify_delays) == 10
        assert sorted(notify_delays)[len(notify_delays) // 2] == 1
        assert_share(
            sum(1 for delay in notify_delays if delay >= 4), len(notify_delays), 0.05
        )

    def test_build_rounds_case_kept(
        self, many_first_rounds: DataFrame, pre_arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-8.1: every pre-arbitration keeps its case's analyst and amount,
        and has no case opening, auto-acceptance or stall step of its own."""
        assert_case_kept(many_first_rounds, pre_arbitrations)

    def test_build_rounds_actions_in_working_hours(
        self, pre_arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-8.10: every analyst and merchant step falls from 8:00 to 20:00 US
        Eastern on a business day, after the step before."""
        assert_steps_in_working_hours(pre_arbitrations)

    def test_build_rounds_same_inputs_same_rounds(
        self, spark: SparkSession, pre_arbitration_builder: PreArbitrationBuilder
    ) -> None:
        """SRC-C.4: two builds of the same first rounds, one repartitioned, are
        equal."""
        first_rounds = make_first_rounds(
            spark, 20_000, amounts=(SMALL_AMOUNT, LARGE_AMOUNT)
        )

        first_build = pre_arbitration_builder.build_rounds(first_rounds)
        second_build = pre_arbitration_builder.build_rounds(first_rounds.repartition(7))

        assert sorted(first_build.collect()) == sorted(second_build.collect())

    def test_build_rounds_other_stage_raises_error(
        self, spark: SparkSession, pre_arbitration_builder: PreArbitrationBuilder
    ) -> None:
        first_rounds = make_first_rounds(spark, 10).withColumn(
            "stage",
            F.when(
                F.col("dispute_id") == "dsp_3", F.lit(PRE_ARBITRATION_STAGE)
            ).otherwise(F.col("stage")),
        )

        with pytest.raises(
            ValueError,
            match="first_rounds must hold only first_chargeback rounds, got stages "
            "pre_arbitration",
        ):
            pre_arbitration_builder.build_rounds(first_rounds)

    def test_build_rounds_missing_column_raises_error(
        self, spark: SparkSession, pre_arbitration_builder: PreArbitrationBuilder
    ) -> None:
        first_rounds = make_first_rounds(spark, 10).drop("ruling_ts")

        with pytest.raises(KeyError, match="ruling_ts"):
            pre_arbitration_builder.build_rounds(first_rounds)

    def test_summarize_rounds_counts(
        self,
        pre_arbitration_builder: PreArbitrationBuilder,
        month_first_rounds: DataFrame,
        month_pre_arbitrations: DataFrame,
    ) -> None:
        """SRC-6.11: the report on the hand-made month."""
        report = pre_arbitration_builder.summarize_rounds(
            month_pre_arbitrations, month_first_rounds
        )

        assert report.title == "pre-arbitration report"
        assert report.list_lines() == [
            "pre-arbitrations: 1 (0 merchant accepted, 0 won, 1 lost)",
            "pre-arbitrations follow their round: 1 (expected 1) ok",
            "respond_by 30 days after the notice: 1 (expected 1) ok",
            "pre-arbitrations: 1 (expected 2, range 0 to 6) ok",
            "pre-arbitrations accepted: 0 (expected 0, range 0 to 2) ok",
            "pre-arbitrations won: 0 (expected 0, range 0 to 2) ok",
        ]

    def test_summarize_rounds_round_without_win_raises_error(
        self, spark: SparkSession, pre_arbitration_builder: PreArbitrationBuilder
    ) -> None:
        """SRC-6.11: a pre-arbitration on a first round that wasn't won stops the
        run."""
        first_rounds = make_first_rounds(spark, 200)
        rounds = pre_arbitration_builder.build_rounds(first_rounds)
        challenged_id = rounds.orderBy("dispute_id").first()["dispute_id"]
        lost_first_rounds = first_rounds.withColumn(
            "outcome",
            F.when(F.col("dispute_id") == challenged_id, F.lit(LOST_OUTCOME)).otherwise(
                F.col("outcome")
            ),
        )

        with pytest.raises(
            ValueError,
            match=r"the pre-arbitrations's pre-arbitrations follow their round: \d+, "
            "expected",
        ):
            pre_arbitration_builder.summarize_rounds(rounds, lost_first_rounds)


class TestArbitrationBuilder:
    """Tests of ArbitrationBuilder: which lost pre-arbitrations are escalated,
    the submission and ruling, and the report."""

    def test_build_rounds_share_by_amount(
        self, pre_arbitrations: list[dict[str, Any]], arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-6.12: 3% of lost pre-arbitrations are escalated, each with a
        chance growing with its amount, so $500 ones 10 times as often as $50
        ones (decision C1)."""
        lost = [row for row in pre_arbitrations if row["outcome"] == LOST_OUTCOME]
        mean_amount = sum(float(row["round_amount"]) for row in lost) / len(lost)
        escalated_ids = {row["dispute_id"] for row in arbitrations}

        assert {row["dispute_id"] for row in lost} >= escalated_ids
        assert len(escalated_ids) == len(arbitrations)
        assert {row["stage"] for row in arbitrations} == {ARBITRATION_STAGE}
        for amount in (SMALL_AMOUNT, LARGE_AMOUNT):
            lost_at_amount = [row for row in lost if row["round_amount"] == amount]
            escalated_count = sum(
                1 for row in lost_at_amount if row["dispute_id"] in escalated_ids
            )
            assert_share(
                escalated_count,
                len(lost_at_amount),
                ARBITRATION_SHARE * float(amount) / mean_amount,
            )

    def test_build_rounds_timing(
        self, pre_arbitrations: list[dict[str, Any]], arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-6.12, SRC-8.8: the notice comes 5 to 15 days after the lost
        pre-arbitration, in a business-day batch; the analyst only submits, 1
        to 5 business days later, by respond_by; the ruling comes 30 to 60 days
        after that (62 when rolled from a weekend), won half the time; a win
        returns the round's amount, a loss 0 (decision B3)."""
        losses = {
            row["dispute_id"]: row["ruling_ts_utc"].date()
            for row in pre_arbitrations
            if row["outcome"] == LOST_OUTCOME
        }

        assert len(arbitrations) > 100
        for row in arbitrations:
            opened_utc = row["opened_ts_utc"]
            submitted_date = row["evidence_submitted_ts"].date()
            ruling_utc = row["ruling_ts_utc"]
            assert 5 <= (opened_utc.date() - losses[row["dispute_id"]]).days <= 15
            assert_business_batch(opened_utc)
            assert row["respond_by"] == opened_utc.date() + timedelta(days=30)
            assert row["merchant_notified_ts"] is None
            assert row["evidence_received_ts"] is None
            assert row["merchant_accepted_ts"] is None
            assert 1 <= count_business_days(opened_utc.date(), submitted_date) <= 5
            assert submitted_date <= row["respond_by"]
            assert 30 <= (ruling_utc.date() - submitted_date).days <= 62
            assert_business_batch(ruling_utc)
            assert row["outcome"] in (WON_OUTCOME, LOST_OUTCOME)
            expected_amount = (
                row["round_amount"] if row["outcome"] == WON_OUTCOME else Decimal("0.00")
            )
            assert row["returned_amount"] == expected_amount
        won_count = sum(1 for row in arbitrations if row["outcome"] == WON_OUTCOME)
        assert_share(won_count, len(arbitrations), LATER_ROUND_WIN_RATE)

    def test_build_rounds_case_kept(
        self,
        many_pre_arbitrations_table: DataFrame,
        arbitrations: list[dict[str, Any]],
    ) -> None:
        """SRC-8.1: every arbitration keeps its case's analyst and amount, and
        has no case opening, auto-acceptance or stall step of its own."""
        assert_case_kept(many_pre_arbitrations_table, arbitrations)

    def test_build_rounds_actions_in_working_hours(
        self, arbitrations: list[dict[str, Any]]
    ) -> None:
        """SRC-8.10: the analyst's submission falls from 8:00 to 20:00 US Eastern
        on a business day, after the notice and before the ruling."""
        assert_steps_in_working_hours(arbitrations)

    def test_build_rounds_same_inputs_same_rounds(
        self,
        arbitration_builder: ArbitrationBuilder,
        many_pre_arbitrations_table: DataFrame,
    ) -> None:
        """SRC-C.4: two builds of the same pre-arbitrations, one repartitioned,
        are equal."""
        first_build = arbitration_builder.build_rounds(many_pre_arbitrations_table)
        second_build = arbitration_builder.build_rounds(
            many_pre_arbitrations_table.repartition(7)
        )

        assert sorted(first_build.collect()) == sorted(second_build.collect())

    def test_build_rounds_other_stage_raises_error(
        self, spark: SparkSession, arbitration_builder: ArbitrationBuilder
    ) -> None:
        first_rounds = make_first_rounds(spark, 10, outcome=LOST_OUTCOME)

        with pytest.raises(
            ValueError,
            match="pre_arbitrations must hold only pre_arbitration rounds, got "
            "stages first_chargeback",
        ):
            arbitration_builder.build_rounds(first_rounds)

    def test_summarize_rounds_counts(
        self,
        arbitration_builder: ArbitrationBuilder,
        month_pre_arbitrations: DataFrame,
    ) -> None:
        """SRC-6.12: the report on the hand-made month."""
        arbitrations = arbitration_builder.build_rounds(month_pre_arbitrations)

        report = arbitration_builder.summarize_rounds(
            arbitrations, month_pre_arbitrations
        )

        assert report.title == "arbitration report"
        assert report.list_lines() == [
            "arbitrations: 0 (0 won)",
            "arbitrations follow their round: 0 (expected 0) ok",
            "respond_by 30 days after the notice: 0 (expected 0) ok",
            "arbitrations: 0 (expected 0, range 0 to 1) ok",
        ]

    def test_summarize_rounds_step_out_of_order_raises_error(
        self,
        arbitration_builder: ArbitrationBuilder,
        many_pre_arbitrations_table: DataFrame,
        many_arbitrations_table: DataFrame,
    ) -> None:
        """SRC-6.12: an arbitration ruled before its submission stops the run."""
        broken_id = many_arbitrations_table.orderBy("dispute_id").first()["dispute_id"]
        broken_rounds = many_arbitrations_table.withColumn(
            "ruling_ts",
            F.when(
                F.col("dispute_id") == broken_id,
                F.col("evidence_submitted_ts") - F.expr("INTERVAL 1 DAY"),
            ).otherwise(F.col("ruling_ts")),
        )

        with pytest.raises(
            ValueError,
            match="the arbitrations's steps out of order: 1, expected 0",
        ):
            arbitration_builder.summarize_rounds(
                broken_rounds, many_pre_arbitrations_table
            )
