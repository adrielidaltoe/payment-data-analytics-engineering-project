"""The rounds of each dispute: deadlines, outcomes and the steps of its case.

`DisputeRoundBuilder` decides, for each dispute of one sale month, how its
first round ends (SRC-6.9, SRC-6.10) and when each step of its case happens
(SRC-8.3 to SRC-8.10): the deadline (SRC-6.8), the case opening, the
merchant's notification, the evidence and its submission, the merchant's
acceptance and the network's ruling. Each outcome is drawn first and its
timing fitted to it (task 24's decision B1), so the shares of SRC-6.9 and
SRC-8.9 hold. Pre-arbitration and arbitration are task 25; the notices and
case actions files, tasks 26 and 27.
"""

from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DataType, DateType, DecimalType, StringType, TimestampType

from corvella.generator.business_rules.dispute_probability import look_up_value
from corvella.generator.business_rules.disputes import (
    DISPUTE_BATCH_HOURS,
    DISPUTE_COLUMN_TYPES,
    build_dispute_batch_ts,
)
from corvella.generator.core.calendar import (
    EASTERN_TIME_ZONE,
    WORKING_HOURS_END_SECONDS,
    WORKING_HOURS_START_SECONDS,
    BusinessCalendar,
)
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_random_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import IdFactory, NumberedPrefix
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.reference.seed_reader import REASON_CATEGORIES
from corvella.generator.scenario import GenerationScenario

FIRST_CHARGEBACK_STAGE = "first_chargeback"
"""The `stage` of a dispute's first round (SRC-8.2)."""

RESPONSE_DAYS = 30
"""Days from a round's notice to its `respond_by` deadline (SRC-6.8)."""

AUTO_ACCEPTED_OUTCOME = "auto_accepted"
MERCHANT_ACCEPTED_OUTCOME = "merchant_accepted"
EXPIRED_OUTCOME = "expired"
FOUGHT_PATH = "fought"
WON_OUTCOME = "won"
LOST_OUTCOME = "lost"
"""A round's outcomes; a fought round ends `won` or `lost`."""

FIRST_ROUND_OUTCOME_SHARES = {
    MERCHANT_ACCEPTED_OUTCOME: 13,
    EXPIRED_OUTCOME: 18,
    FOUGHT_PATH: 57,
}
"""The shares, in percent of all disputes, of the outcomes drawn for the
disputes that are not auto-accepted (SRC-6.9, decision B1)."""

NEVER_NOTIFIED_STEP = "never_notified"
NO_EVIDENCE_STEP = "no_evidence"
LATE_EVIDENCE_STEP = "late_evidence"
"""Where an expired dispute stalled (SRC-8.9)."""

STALL_STEP_SHARES = {
    NO_EVIDENCE_STEP: 55,
    LATE_EVIDENCE_STEP: 30,
    NEVER_NOTIFIED_STEP: 15,
}
"""The shares, in percent of expired disputes, of each stall step (SRC-8.9)."""

WIN_RATE_BY_CATEGORY = {
    "processing_error": 0.60,
    "merchandise_not_received": 0.55,
    "not_as_described": 0.40,
    "subscription_cancelled": 0.35,
    "fraud": 0.30,
}
"""The chance a fought dispute is won, by reason category (SRC-6.10, decision C1)."""

CASE_OPENED_MAX_SECONDS = 3599
"""The case opens up to this many seconds after the notice (SRC-8.3)."""

NOTIFY_DELAY_SHARES = {"0": 20, "1": 40, "2": 25, "3": 15}
"""Business days from opening to notification, with their shares in percent:
median 1 (SRC-8.4)."""

NOTIFY_TAIL_SHARE = 0.05
"""The share of cases notified late, when the queue is backed up (SRC-8.4,
decision F1)."""

NOTIFY_TAIL_FIRST_DAY = 4
NOTIFY_TAIL_LAST_DAY = 10
"""The late notifications' business days after opening (SRC-8.4)."""

SAME_DAY_NOTIFY_GAP_SECONDS = 60
"""A notification on the opening day comes at least this long after the case
opened, so it always follows it."""

ACCEPT_FIRST_DAY = 2
ACCEPT_LAST_DAY = 15
"""Days from notification to the merchant's acceptance (SRC-8.7)."""

EVIDENCE_FIRST_DAY = 3
EVIDENCE_LAST_DAY = 25
"""Days from notification to the merchant's evidence (SRC-8.5)."""

EVIDENCE_LIMIT_DAYS = 20
"""The internal limit for the merchant's evidence, in days after the chargeback
(SRC-8.5)."""

LATE_FOUGHT_EVIDENCE_SHARE = 0.20
"""The share of fought disputes whose evidence comes after the limit (SRC-8.5)."""

LATE_FOUGHT_EVIDENCE_LAST_DAY = 25
"""The last day after the chargeback that fought evidence can arrive, so the
analyst always has business days left before the deadline."""

LATE_EVIDENCE_FIRST_DAY = 24
"""The first day after the chargeback that late evidence arrives: from there,
at most 4 business days remain before the deadline, too few for the analyst's
1 to 5 (SRC-8.9)."""

SUBMIT_LAST_BUSINESS_DAY = 5
"""The analyst submits 1 to this many business days after the evidence (SRC-8.6)."""

RULING_FIRST_DAY = 20
RULING_LAST_DAY = 45
"""Days from the submission to the network's ruling (SRC-6.9)."""

ANALYST_COUNT = 12
"""The Disputes Operations analysts, `ops_001` to `ops_012` (SRC-8.2)."""

DISPUTE_ROUND_COLUMN_TYPES: dict[str, DataType] = {
    "dispute_id": StringType(),
    "stage": StringType(),
    "opened_ts": TimestampType(),
    "respond_by": DateType(),
    "round_amount": DecimalType(18, 2),
    "outcome": StringType(),
    "stall_step": StringType(),
    "analyst_id": StringType(),
    "case_opened_ts": TimestampType(),
    "auto_accepted_ts": TimestampType(),
    "merchant_notified_ts": TimestampType(),
    "evidence_received_ts": TimestampType(),
    "evidence_submitted_ts": TimestampType(),
    "merchant_accepted_ts": TimestampType(),
    "ruling_ts": TimestampType(),
    "returned_amount": DecimalType(18, 2),
}
"""The columns of the `dispute_rounds` table, one row per dispute and round
(decision D1)."""

_DISPUTE_INPUT_COLUMN_TYPES = {
    column_name: DISPUTE_COLUMN_TYPES[column_name]
    for column_name in (
        "dispute_id",
        "payment_id",
        "dispute_amount",
        "reason_category",
        "received_ts",
    )
}
"""The columns of the disputes that the builder and its report read."""

_PATH_COLUMN = "round_path"
_RECEIVED_DATE_COLUMN = "received_date"
_NOTIFIED_DATE_COLUMN = "notified_date"
_EVIDENCE_DATE_COLUMN = "evidence_date"
_SUBMITTED_DATE_COLUMN = "submitted_date"
"""Temporary columns of the steps."""

_WORKING_DAY_SECONDS = WORKING_HOURS_END_SECONDS - WORKING_HOURS_START_SECONDS


class DisputeRoundBuilder:
    """Builds the rounds of the disputes of one sale month.

    Example:
        auto_accept_limit = seed_reader.get_threshold_value(
            "auto_accept_limit", scenario.start_date
        )
        round_builder = DisputeRoundBuilder(scenario, calendar, auto_accept_limit)
        first_rounds = round_builder.build_first_rounds(disputes)
        round_builder.summarize_first_rounds(first_rounds, disputes).write_to_log(logger)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        auto_accept_limit: Decimal,
    ) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed.
            calendar: The calendar, for Eastern dates, business days and hours.
            auto_accept_limit: The `auto_accept_limit` policy threshold: disputes
                under it are accepted automatically.

        Raises:
            ValueError: If `auto_accept_limit` is not above 0.
        """
        if auto_accept_limit <= 0:
            raise ValueError(
                f"auto_accept_limit must be above 0, got {auto_accept_limit}"
            )
        self._auto_accept_limit = auto_accept_limit
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    def build_first_rounds(self, disputes: DataFrame) -> DataFrame:
        """Build the first round of each dispute, with the steps of its case.

        Args:
            disputes: The disputes of one sale month, as
                `DisputeBuilder.build_disputes` returned them.

        Returns:
            One row per dispute, with the columns of `DISPUTE_ROUND_COLUMN_TYPES`
            in order. A dispute of a category without a win rate stops the job.

        Raises:
            KeyError: If `disputes` lacks a column the builder reads.
            TypeError: If one of those columns has another type.
        """
        check_column_types(disputes, _DISPUTE_INPUT_COLUMN_TYPES)
        return (
            disputes.select(*_DISPUTE_INPUT_COLUMN_TYPES)
            .transform(self._add_deadline)
            .transform(self._add_outcome)
            .transform(self._add_case_opened)
            .transform(self._add_analyst)
            .transform(self._add_notified)
            .transform(self._add_merchant_accepted)
            .transform(self._add_evidence)
            .transform(self._add_ruling)
            .select(*DISPUTE_ROUND_COLUMN_TYPES)
        )

    def summarize_first_rounds(
        self, first_rounds: DataFrame, disputes: DataFrame
    ) -> CountReport:
        """Count the first rounds, and stop the run on a round that breaks a rule.

        A round per dispute, the deadline, the auto-accepted disputes and the
        order and hours of the case's steps can only fail through a bug, so
        they raise. The other counts are random and only flagged. It runs one
        Spark job.

        Args:
            first_rounds: The rounds `build_first_rounds` returned, saved or
                cached.
            disputes: The disputes they were built from, for the amounts and
                reason categories.

        Returns:
            The "first round report".

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
            ValueError: If a dispute hasn't exactly one round, a deadline isn't
                30 days after its notice, the auto-accepted rounds aren't the
                disputes under the limit, or a step comes before the one it
                follows, outside working hours or after the deadline.
        """
        check_column_types(first_rounds, DISPUTE_ROUND_COLUMN_TYPES)
        check_column_types(disputes, _DISPUTE_INPUT_COLUMN_TYPES)
        outcome = F.col("outcome")
        is_fought = outcome.isin(WON_OUTCOME, LOST_OUTCOME)
        win_rate = look_up_value("reason_category", WIN_RATE_BY_CATEGORY, "win rate")
        received_date = _get_eastern_date_or_null(F.col("opened_ts"))
        evidence_days = F.datediff(
            _get_eastern_date_or_null(F.col("evidence_received_ts")), received_date
        )
        totals = (
            disputes.select(*_DISPUTE_INPUT_COLUMN_TYPES)
            .join(first_rounds, "dispute_id", "full")
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.count("payment_id").alias("disputes"),
                F.count("stage").alias("rounds"),
                F.countDistinct("dispute_id").alias("distinct_disputes"),
                F.count(
                    F.when(
                        F.col("respond_by") == F.date_add(received_date, RESPONSE_DAYS),
                        True,
                    )
                ).alias("deadlines"),
                F.count(
                    F.when(F.col("dispute_amount") < F.lit(self._auto_accept_limit), True)
                ).alias("under_limit"),
                *[
                    F.count(F.when(outcome == name, True)).alias(name)
                    for name in (
                        AUTO_ACCEPTED_OUTCOME,
                        MERCHANT_ACCEPTED_OUTCOME,
                        EXPIRED_OUTCOME,
                        WON_OUTCOME,
                    )
                ],
                F.count(F.when(is_fought, True)).alias(FOUGHT_PATH),
                *[
                    F.count(F.when(F.col("stall_step") == step, True)).alias(step)
                    for step in STALL_STEP_SHARES
                ],
                F.sum(F.when(is_fought, win_rate)).alias("expected_won"),
                F.sum(F.when(is_fought, win_rate * (1 - win_rate))).alias("won_variance"),
                F.count(
                    F.when(is_fought & (evidence_days > EVIDENCE_LIMIT_DAYS), True)
                ).alias("late_fought_evidence"),
                F.count(F.when(self._is_out_of_order(), True)).alias("out_of_order"),
                *[
                    F.count(
                        F.when(is_fought & (F.col("reason_category") == category), True)
                    ).alias(f"fought_{category}")
                    for category in REASON_CATEGORIES
                ],
                *[
                    F.count(
                        F.when(
                            (outcome == WON_OUTCOME)
                            & (F.col("reason_category") == category),
                            True,
                        )
                    ).alias(f"won_{category}")
                    for category in REASON_CATEGORIES
                ],
            )
            .collect()[0]
        )
        dispute_count = int(totals["disputes"])
        for name, actual_count in (
            ("rounds", int(totals["rounds"])),
            ("rows", int(totals["rows"])),
            ("disputes with a round", int(totals["distinct_disputes"])),
        ):
            check_count_matches(
                build_exact_count_check(name, actual_count, dispute_count),
                "first rounds",
                "each dispute has exactly one first round",
            )
        deadline_check = build_exact_count_check(
            f"respond_by {RESPONSE_DAYS} days after the notice",
            int(totals["deadlines"]),
            dispute_count,
        )
        check_count_matches(
            deadline_check,
            "first rounds",
            "respond_by is the notice's date + 30 (SRC-6.8)",
        )
        auto_check = build_exact_count_check(
            AUTO_ACCEPTED_OUTCOME.replace("_", "-"),
            int(totals[AUTO_ACCEPTED_OUTCOME]),
            int(totals["under_limit"]),
        )
        check_count_matches(
            auto_check,
            "first rounds",
            f"every dispute under ${self._auto_accept_limit} is auto-accepted (SRC-6.9)",
        )
        check_count_matches(
            build_exact_count_check("steps out of order", int(totals["out_of_order"]), 0),
            "first rounds",
            "each step follows the one before, in working hours and by the deadline "
            "(SRC-8.3 to SRC-8.10)",
        )
        worked_count = dispute_count - int(totals[AUTO_ACCEPTED_OUTCOME])
        outcome_total = sum(FIRST_ROUND_OUTCOME_SHARES.values())
        expired_count = int(totals[EXPIRED_OUTCOME])
        stall_total = sum(STALL_STEP_SHARES.values())
        win_rates = ", ".join(
            f"{category} {int(totals[f'won_{category}'])}/"
            f"{int(totals[f'fought_{category}'])}"
            for category in REASON_CATEGORIES
        )
        return CountReport(
            title="first round report",
            info_lines=(
                f"rounds: {dispute_count}",
                f"expired by stall step: {int(totals[NEVER_NOTIFIED_STEP])} never "
                f"notified, {int(totals[NO_EVIDENCE_STEP])} no evidence, "
                f"{int(totals[LATE_EVIDENCE_STEP])} late evidence",
                f"won of fought by category: {win_rates}",
            ),
            count_checks=(
                deadline_check,
                auto_check,
                *[
                    build_share_count_check(
                        name.replace("_", " "),
                        int(totals[name]),
                        worked_count,
                        share / outcome_total,
                    )
                    for name, share in FIRST_ROUND_OUTCOME_SHARES.items()
                ],
                *[
                    build_share_count_check(
                        f"expired, {step.replace('_', ' ')}",
                        int(totals[step]),
                        expired_count,
                        share / stall_total,
                    )
                    for step, share in STALL_STEP_SHARES.items()
                ],
                build_random_count_check(
                    "won",
                    int(totals[WON_OUTCOME]),
                    float(totals["expected_won"] or 0.0),
                    float(totals["won_variance"] or 0.0),
                ),
                build_share_count_check(
                    f"fought evidence after the {EVIDENCE_LIMIT_DAYS}-day limit",
                    int(totals["late_fought_evidence"]),
                    int(totals[FOUGHT_PATH]),
                    LATE_FOUGHT_EVIDENCE_SHARE,
                ),
            ),
        )

    def _add_deadline(self, disputes: DataFrame) -> DataFrame:
        """Add `respond_by`, the notice's date + 30 days (SRC-6.8).

        The notices arrive from 14:00 to 20:00 UTC, so their UTC and Eastern
        dates agree.

        Args:
            disputes: The disputes, with `received_ts`.

        Returns:
            `disputes` with `respond_by` and the temporary received date.
        """
        received_date = self._calendar.get_eastern_date(F.col("received_ts"))
        return disputes.withColumn(_RECEIVED_DATE_COLUMN, received_date).withColumn(
            "respond_by", F.date_add(F.col(_RECEIVED_DATE_COLUMN), RESPONSE_DAYS)
        )

    def _add_outcome(self, disputes: DataFrame) -> DataFrame:
        """Add how the first round ends, and where an expired dispute stalled.

        A dispute under the limit is auto-accepted (SRC-6.9). The others draw
        merchant accepted, expired or fought with `FIRST_ROUND_OUTCOME_SHARES`,
        and an expired one its stall step (SRC-8.9, decision B1). Whether a
        fought dispute is won is drawn by `_add_ruling`.

        Args:
            disputes: The disputes, with `dispute_id` and `dispute_amount`.

        Returns:
            `disputes` with `stall_step` and the temporary round path.
        """
        drawn_path = self._random_values.choose_weighted(
            "dispute_id", "first_round_outcome", FIRST_ROUND_OUTCOME_SHARES
        )
        path = F.when(
            F.col("dispute_amount") < F.lit(self._auto_accept_limit),
            F.lit(AUTO_ACCEPTED_OUTCOME),
        ).otherwise(drawn_path)
        stall_step = self._random_values.choose_weighted(
            "dispute_id", "first_round_stall", STALL_STEP_SHARES
        )
        return disputes.withColumn(_PATH_COLUMN, path).withColumn(
            "stall_step", F.when(F.col(_PATH_COLUMN) == EXPIRED_OUTCOME, stall_step)
        )

    def _add_case_opened(self, disputes: DataFrame) -> DataFrame:
        """Add when the case opens, and the auto-acceptance at the same time (SRC-8.3).

        Args:
            disputes: The disputes, with `received_ts` and the round path.

        Returns:
            `disputes` with `case_opened_ts` and `auto_accepted_ts`.
        """
        delay_seconds = self._random_values.draw_integer(
            "dispute_id", "case_opened_delay", 0, CASE_OPENED_MAX_SECONDS
        )
        case_opened_ts = F.timestamp_seconds(
            F.unix_seconds(F.col("received_ts")) + delay_seconds
        )
        return disputes.withColumn("case_opened_ts", case_opened_ts).withColumn(
            "auto_accepted_ts",
            F.when(F.col(_PATH_COLUMN) == AUTO_ACCEPTED_OUTCOME, F.col("case_opened_ts")),
        )

    def _add_analyst(self, disputes: DataFrame) -> DataFrame:
        """Add the analyst who handles the case: one for all its steps (decision E1).

        Args:
            disputes: The disputes, with the round path.

        Returns:
            `disputes` with `analyst_id`, null when auto-accepted.
        """
        analyst_number = self._random_values.draw_integer(
            "dispute_id", "case_analyst", 1, ANALYST_COUNT
        )
        return disputes.withColumn(
            "analyst_id",
            F.when(
                F.col(_PATH_COLUMN) != AUTO_ACCEPTED_OUTCOME,
                self._id_factory.build_numbered_id(
                    NumberedPrefix.ANALYST, analyst_number
                ),
            ),
        )

    def _add_notified(self, disputes: DataFrame) -> DataFrame:
        """Add when the analyst notifies the merchant (SRC-8.4, SRC-8.10).

        Every case but the auto-accepted and the never-notified ones is
        notified 0 to 3 business days after opening (median 1), or 4 to 10 for
        `NOTIFY_TAIL_SHARE` of them (decision F1), at a time drawn in working
        hours: on the opening day, after the case opened.

        Args:
            disputes: The disputes, with `case_opened_ts`, the round path and
                `stall_step`.

        Returns:
            `disputes` with `merchant_notified_ts` and the temporary notified date.
        """
        is_notified = (F.col(_PATH_COLUMN) != AUTO_ACCEPTED_OUTCOME) & (
            F.coalesce(F.col("stall_step"), F.lit("")) != NEVER_NOTIFIED_STEP
        )
        usual_delay = self._random_values.choose_weighted(
            "dispute_id", "notify_delay", NOTIFY_DELAY_SHARES
        ).cast("int")
        tail_delay = self._random_values.draw_integer(
            "dispute_id", "notify_tail_delay", NOTIFY_TAIL_FIRST_DAY, NOTIFY_TAIL_LAST_DAY
        )
        is_tail = (
            self._random_values.draw_uniform("dispute_id", "notify_tail")
            < NOTIFY_TAIL_SHARE
        )
        delay_days = F.when(is_tail, tail_delay).otherwise(usual_delay)
        opened_date = self._calendar.get_eastern_date(F.col("case_opened_ts"))
        notified_date = self._calendar.add_business_days(opened_date, delay_days)
        opened_seconds = self._calendar.get_eastern_seconds_after_midnight(
            F.col("case_opened_ts")
        )
        earliest_share = (
            opened_seconds + SAME_DAY_NOTIFY_GAP_SECONDS - WORKING_HOURS_START_SECONDS
        ) / _WORKING_DAY_SECONDS
        time_share = self._random_values.draw_uniform("dispute_id", "notify_time")
        day_share = F.when(
            notified_date == opened_date,
            earliest_share + (1 - earliest_share) * time_share,
        ).otherwise(time_share)
        return disputes.withColumn(
            _NOTIFIED_DATE_COLUMN, F.when(is_notified, notified_date)
        ).withColumn(
            "merchant_notified_ts",
            F.when(
                is_notified,
                self._calendar.place_in_working_hours(notified_date, day_share),
            ),
        )

    def _add_merchant_accepted(self, disputes: DataFrame) -> DataFrame:
        """Add when the merchant accepts the dispute (SRC-8.7, SRC-8.10).

        The day is 2 to 15 days after notification and never after
        `respond_by`; a weekend rolls forward to Monday, or back to Friday when
        Monday would pass either limit.

        Args:
            disputes: The disputes, with the round path, `respond_by` and the
                notified date.

        Returns:
            `disputes` with `merchant_accepted_ts`.
        """
        notified_date = F.col(_NOTIFIED_DATE_COLUMN)
        last_day = F.least(
            F.lit(ACCEPT_LAST_DAY), F.datediff(F.col("respond_by"), notified_date)
        )
        delay_days = self._draw_day_in_range(
            "accept_delay", F.lit(ACCEPT_FIRST_DAY), last_day
        )
        drawn_date = F.date_add(notified_date, delay_days)
        accepted_date = self._calendar.roll_to_business_day_within(
            drawn_date, F.date_add(notified_date, last_day)
        )
        accepted_ts = self._calendar.place_in_working_hours(
            accepted_date, self._random_values.draw_uniform("dispute_id", "accept_time")
        )
        return disputes.withColumn(
            "merchant_accepted_ts",
            F.when(F.col(_PATH_COLUMN) == MERCHANT_ACCEPTED_OUTCOME, accepted_ts),
        )

    def _add_evidence(self, disputes: DataFrame) -> DataFrame:
        """Add when the evidence arrives and when it is submitted (SRC-8.5, 8.6, 8.9).

        Fought: the evidence comes from 3 days after notification up to day 20
        after the chargeback, or for `LATE_FOUGHT_EVIDENCE_SHARE` of them from
        day 21 to day 25, and is submitted 1 to 5 business days later, never
        after `respond_by`. Late evidence: from day 24 after the chargeback up
        to 25 days after notification, with at most 4 business days left, so
        nothing is submitted. A weekend rolls forward to Monday, or back to
        Friday when Monday would pass the range's last day.

        Args:
            disputes: The disputes, with the round path, `stall_step`,
                `respond_by`, the received date and the notified date.

        Returns:
            `disputes` with `evidence_received_ts`, `evidence_submitted_ts` and
            the temporary submitted date.
        """
        received_date = F.col(_RECEIVED_DATE_COLUMN)
        notified_date = F.col(_NOTIFIED_DATE_COLUMN)
        is_fought = F.col(_PATH_COLUMN) == FOUGHT_PATH
        is_late_evidence = F.col("stall_step") == LATE_EVIDENCE_STEP
        is_after_limit = (
            self._random_values.draw_uniform("dispute_id", "evidence_after_limit")
            < LATE_FOUGHT_EVIDENCE_SHARE
        )
        fought_first_date = F.when(
            is_after_limit, F.date_add(received_date, EVIDENCE_LIMIT_DAYS + 1)
        ).otherwise(F.date_add(notified_date, EVIDENCE_FIRST_DAY))
        fought_last_date = F.when(
            is_after_limit, F.date_add(received_date, LATE_FOUGHT_EVIDENCE_LAST_DAY)
        ).otherwise(F.date_add(received_date, EVIDENCE_LIMIT_DAYS))
        late_first_date = F.date_add(received_date, LATE_EVIDENCE_FIRST_DAY)
        late_last_date = F.date_add(notified_date, EVIDENCE_LAST_DAY)
        first_date = F.when(is_late_evidence, late_first_date).otherwise(
            fought_first_date
        )
        last_date = F.when(is_late_evidence, late_last_date).otherwise(fought_last_date)
        drawn_date = F.date_add(
            first_date,
            self._draw_day_in_range(
                "evidence_day", F.lit(0), F.datediff(last_date, first_date)
            ),
        )
        rolled_date = self._calendar.roll_to_business_day_within(drawn_date, last_date)
        # Late evidence must leave at most 4 business days: a Friday before day 24
        # would leave 5, so it goes to Monday instead (task 24's decision B1).
        evidence_date = F.when(
            is_late_evidence & (rolled_date < late_first_date),
            self._calendar.roll_to_business_day(drawn_date),
        ).otherwise(rolled_date)
        days_left = self._calendar.count_business_days(
            F.col(_EVIDENCE_DATE_COLUMN), F.col("respond_by")
        )
        submit_days = self._draw_day_in_range(
            "submit_delay",
            F.lit(1),
            F.least(F.lit(SUBMIT_LAST_BUSINESS_DAY), days_left),
        )
        submitted_date = self._calendar.add_business_days(
            F.col(_EVIDENCE_DATE_COLUMN), submit_days
        )
        return (
            disputes.withColumn(
                _EVIDENCE_DATE_COLUMN,
                F.when(is_fought | is_late_evidence, evidence_date),
            )
            .withColumn(
                "evidence_received_ts",
                F.when(
                    F.col(_EVIDENCE_DATE_COLUMN).isNotNull(),
                    self._calendar.place_in_working_hours(
                        F.col(_EVIDENCE_DATE_COLUMN),
                        self._random_values.draw_uniform("dispute_id", "evidence_time"),
                    ),
                ),
            )
            .withColumn(_SUBMITTED_DATE_COLUMN, F.when(is_fought, submitted_date))
            .withColumn(
                "evidence_submitted_ts",
                F.when(
                    is_fought,
                    self._calendar.place_in_working_hours(
                        F.col(_SUBMITTED_DATE_COLUMN),
                        self._random_values.draw_uniform("dispute_id", "submit_time"),
                    ),
                ),
            )
        )

    def _add_ruling(self, disputes: DataFrame) -> DataFrame:
        """Add the network's ruling on a fought dispute (SRC-6.9, SRC-6.10).

        It is won with its category's rate. The notice comes 20 to 45 days
        after the submission, on the next business day if that is a weekend, in
        one of the four batches. A won dispute returns its amount; a lost one, 0.

        Args:
            disputes: The disputes, with the round path, `reason_category`,
                `dispute_amount` and the submitted date.

        Returns:
            The rounds, with `stage`, `opened_ts`, `round_amount`, `outcome`,
            `ruling_ts` and `returned_amount`.
        """
        is_fought = F.col(_PATH_COLUMN) == FOUGHT_PATH
        win_rate = look_up_value("reason_category", WIN_RATE_BY_CATEGORY, "win rate")
        is_won = self._random_values.draw_uniform("dispute_id", "ruling") < win_rate
        ruling_days = self._random_values.draw_integer(
            "dispute_id", "ruling_delay", RULING_FIRST_DAY, RULING_LAST_DAY
        )
        ruling_date = self._calendar.roll_to_business_day(
            F.date_add(F.col(_SUBMITTED_DATE_COLUMN), ruling_days.cast("int"))
        )
        batch_number = self._random_values.draw_integer(
            "dispute_id", "ruling_batch", 0, len(DISPUTE_BATCH_HOURS) - 1
        )
        outcome = F.when(
            is_fought, F.when(is_won, F.lit(WON_OUTCOME)).otherwise(F.lit(LOST_OUTCOME))
        ).otherwise(F.col(_PATH_COLUMN))
        returned_amount = F.when(F.col("outcome") == WON_OUTCOME, F.col("dispute_amount"))
        return (
            disputes.withColumn("outcome", outcome)
            .withColumn(
                "ruling_ts",
                F.when(is_fought, build_dispute_batch_ts(ruling_date, batch_number)),
            )
            .withColumn(
                "returned_amount",
                returned_amount.when(
                    F.col("outcome") == LOST_OUTCOME, F.lit(Decimal("0.00"))
                ).cast(DecimalType(18, 2)),
            )
            .withColumn("stage", F.lit(FIRST_CHARGEBACK_STAGE))
            .withColumn("opened_ts", F.col("received_ts"))
            .withColumn("round_amount", F.col("dispute_amount"))
        )

    def _draw_day_in_range(
        self, salt: str, first_day: Column, last_day: Column
    ) -> Column:
        """Draw a whole number from `first_day` to `last_day`, each equally likely.

        Args:
            salt: A label naming the choice.
            first_day: Column of the smallest values.
            last_day: Column of the largest values, at least `first_day`.

        Returns:
            An `int` column expression.
        """
        unit_value = self._random_values.draw_uniform("dispute_id", salt)
        return (first_day + F.floor(unit_value * (last_day - first_day + 1))).cast("int")

    def _is_out_of_order(self) -> Column:
        """Check whether a round breaks the order, hours or deadline of its steps.

        Returns:
            A `boolean` column expression: true when a step comes before the
            one it follows, an analyst or merchant step is outside working
            hours, or a step that must meet the deadline is after `respond_by`.
            Missing steps are not checked.
        """
        get_date = _get_eastern_date_or_null
        working_steps = (
            "merchant_notified_ts",
            "evidence_received_ts",
            "evidence_submitted_ts",
            "merchant_accepted_ts",
        )
        out_of_hours = [
            F.when(
                F.col(step).isNotNull(),
                ~self._calendar.is_in_working_hours(F.col(step)),
            )
            for step in working_steps
        ]
        breaks = [
            F.col("case_opened_ts") < F.col("opened_ts"),
            F.col("case_opened_ts")
            > F.col("opened_ts") + F.expr(f"INTERVAL {CASE_OPENED_MAX_SECONDS} SECONDS"),
            F.col("auto_accepted_ts") != F.col("case_opened_ts"),
            F.col("merchant_notified_ts") <= F.col("case_opened_ts"),
            F.col("evidence_received_ts") <= F.col("merchant_notified_ts"),
            F.col("evidence_submitted_ts") <= F.col("evidence_received_ts"),
            get_date(F.col("evidence_submitted_ts")) > F.col("respond_by"),
            F.col("merchant_accepted_ts") <= F.col("merchant_notified_ts"),
            get_date(F.col("merchant_accepted_ts")) > F.col("respond_by"),
            F.col("ruling_ts") <= F.col("evidence_submitted_ts"),
            *out_of_hours,
        ]
        is_broken = F.lit(False)
        for broken in breaks:
            is_broken = is_broken | F.coalesce(broken, F.lit(False))
        return is_broken


def _get_eastern_date_or_null(timestamp: Column) -> Column:
    """Get the US Eastern date of a UTC timestamp, null for a missing step.

    `BusinessCalendar.get_eastern_date` stops the job on a null, but the report
    reads steps that many rounds don't have.

    Args:
        timestamp: Column of UTC timestamps, some null.

    Returns:
        A `date` column expression.
    """
    return F.to_date(F.from_utc_timestamp(timestamp, EASTERN_TIME_ZONE))
