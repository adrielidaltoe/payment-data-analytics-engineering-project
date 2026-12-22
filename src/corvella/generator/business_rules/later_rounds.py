"""The later rounds of each dispute: pre-arbitration and arbitration.

`PreArbitrationBuilder` decides, for the disputes of one sale month whose
first round was won, whether the issuer opens a pre-arbitration and how it
ends (SRC-6.11). `ArbitrationBuilder` decides, for the lost pre-arbitrations,
whether the merchant escalates to arbitration and how the network rules
(SRC-6.12). Both follow the template of `LaterRoundBuilder`: pick the rounds
that go on, open the new round, add its steps, rule it.

A pre-arbitration case runs the first round's steps with `CaseStepScheduler`,
without expiry or late evidence (SRC-8.11, task 25's decision A1); an
arbitration has a single submission (SRC-8.8). The rows have the
`dispute_rounds` columns of the first round. A later round's notice moves no
money: `returned_amount` is what the merchant holds after the round, the
round's amount when won and 0 when lost. On a pre-arbitration that is kept
(nothing moves when won); on an arbitration, whose amount the lost
pre-arbitration already took back, it is returned (decision B3).

The arbitrations are built from saved or cached pre-arbitrations: built on
the pre-arbitrations' plan, the arbitrations' nested date expressions grow
until Spark's optimizer runs out of memory (task 25's decision E1).
"""

from abc import ABC, abstractmethod
from decimal import Decimal
from typing import ClassVar

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Row

from corvella.generator.business_rules.case_steps import (
    NOTIFIED_DATE_COLUMN,
    SUBMITTED_DATE_COLUMN,
    CaseStepScheduler,
    is_round_out_of_order,
)
from corvella.generator.business_rules.dispute_rounds import (
    DISPUTE_ROUND_COLUMN_TYPES,
    EVIDENCE_FIRST_DAY,
    EVIDENCE_LIMIT_DAYS,
    FIRST_CHARGEBACK_STAGE,
    LOST_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    RESPONSE_DAYS,
    WON_OUTCOME,
)
from corvella.generator.business_rules.dispute_rounds import (
    RULING_FIRST_DAY as CASE_RULING_FIRST_DAY,
)
from corvella.generator.business_rules.dispute_rounds import (
    RULING_LAST_DAY as CASE_RULING_LAST_DAY,
)
from corvella.generator.business_rules.disputes import DISPUTE_BATCH_HOURS
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import (
    CountCheck,
    CountReport,
    build_exact_count_check,
    build_random_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

PRE_ARBITRATION_STAGE = "pre_arbitration"
ARBITRATION_STAGE = "arbitration"
"""The `stage` of a dispute's later rounds (SRC-8.2)."""

PRE_ARBITRATION_SHARE = 0.15
"""The share of won first rounds the issuer challenges (SRC-6.11)."""

PRE_ARBITRATION_FIRST_DAY = 10
PRE_ARBITRATION_LAST_DAY = 30
"""Days from the win to the `pre_arbitration_opened` notice (SRC-6.11)."""

PRE_ARBITRATION_ACCEPT_SHARE = 0.40
"""The share of pre-arbitrations the merchant accepts (SRC-6.11)."""

LATER_ROUND_WIN_RATE = 0.50
"""The chance a fought pre-arbitration or an arbitration is won (SRC-6.11,
SRC-6.12)."""

ARBITRATION_SHARE = 0.03
"""The share of lost pre-arbitrations the merchant escalates, weighted by
amount (SRC-6.12, decision C1)."""

ARBITRATION_FIRST_DAY = 5
ARBITRATION_LAST_DAY = 15
"""Days from the lost pre-arbitration to the `arbitration_opened` notice
(SRC-6.12)."""

ARBITRATION_RULING_FIRST_DAY = 30
ARBITRATION_RULING_LAST_DAY = 60
"""Days from the arbitration's submission to the network's ruling (SRC-6.12)."""

_START_DATE_COLUMN = "start_date"
_EVIDENCE_DATE_COLUMN = "evidence_date"
_IS_ACCEPTED_COLUMN = "is_accepted"
_MEAN_LOST_AMOUNT_COLUMN = "mean_lost_amount"
_IS_BROKEN_COLUMN = "is_broken"
"""Temporary columns of the steps and the reports."""

_PREVIOUS_ROUND_COLUMNS = ("dispute_id", "round_amount", "analyst_id", "ruling_ts")
"""The columns of a round that the round after it carries on or starts from."""

_PREVIOUS_PREFIX = "previous_"
_ROUND_PREFIX = "round_"
"""The column prefixes of the two rounds joined in a report."""

_SATURDAY_DAY_OF_WEEK = 7
_SUNDAY_DAY_OF_WEEK = 1
"""Spark's `dayofweek` numbers of the weekend."""


class LaterRoundBuilder(ABC):
    """Builds one later round of a dispute from the round before it.

    `build_rounds` runs the same steps for every later round (Template
    Method): check the previous rounds, keep those with the outcome that lets
    a dispute go on, pick the ones that do, open the new round after the
    previous ruling, add its steps, and rule it. `summarize_rounds` checks the
    new rounds against the previous ones the same way for both stages.
    Subclasses give the stage's settings as class attributes, how rounds are
    picked, the steps of the case, and the stage's own report counts.
    """

    STAGE: ClassVar[str]
    """The `stage` of the rounds built."""

    PREVIOUS_STAGE: ClassVar[str]
    """The `stage` of the rounds they follow."""

    PREVIOUS_OUTCOME: ClassVar[str]
    """The outcome a previous round needs for the dispute to go on."""

    OPENED_FIRST_DAY: ClassVar[int]
    OPENED_LAST_DAY: ClassVar[int]
    """Days from the previous ruling to the new round's notice."""

    RULING_FIRST_DAY: ClassVar[int]
    RULING_LAST_DAY: ClassVar[int]
    """Days from the submission to the ruling."""

    PREVIOUS_ROUNDS_NAME: ClassVar[str]
    """The name of `build_rounds`'s argument, for error messages."""

    TABLE_NAME: ClassVar[str]
    """The rounds' name in the report, such as `pre-arbitrations`."""

    RULE_IDS: ClassVar[str]
    """The rules of the stage, for the report's messages."""

    STEP_RULE_IDS: ClassVar[str]
    """The rules of the stage's steps, for the report's messages."""

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed.
            calendar: The calendar, for Eastern dates, business days and hours.
        """
        self._calendar = calendar
        self._steps = CaseStepScheduler(
            RandomValueGenerator(scenario), calendar, f"{self.STAGE}_"
        )

    def build_rounds(self, previous_rounds: DataFrame) -> DataFrame:
        """Build the rounds that follow the previous rounds.

        It runs one Spark job, to check the stages of `previous_rounds`.

        Args:
            previous_rounds: The previous rounds of one sale month, saved or
                cached.

        Returns:
            One row per dispute that goes on, with the columns of
            `DISPUTE_ROUND_COLUMN_TYPES` in order.

        Raises:
            KeyError: If `previous_rounds` lacks a column.
            TypeError: If a column has another type.
            ValueError: If `previous_rounds` holds a round of another stage.
        """
        check_column_types(previous_rounds, DISPUTE_ROUND_COLUMN_TYPES)
        self._check_previous_stage_only(previous_rounds)
        candidates = previous_rounds.where(
            F.col("outcome") == self.PREVIOUS_OUTCOME
        ).select(*_PREVIOUS_ROUND_COLUMNS)
        opened = self._open_round(self._pick_rounds(candidates))
        return _select_round_columns(self._add_ruling(self._add_steps(opened)))

    def summarize_rounds(
        self, rounds: DataFrame, previous_rounds: DataFrame
    ) -> CountReport:
        """Count the rounds, and stop the run on a round that breaks a rule.

        A round that doesn't follow its previous round, two rounds for one
        dispute, a wrong deadline, and steps out of order can only fail
        through a bug, so they raise. The stage's other counts are random and
        only flagged. It runs one Spark job.

        Args:
            rounds: The rounds `build_rounds` returned, saved or cached.
            previous_rounds: The previous rounds they were built from.

        Returns:
            The stage's report, such as the "pre-arbitration report".

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
            ValueError: If a rule above is broken.
        """
        check_column_types(rounds, DISPUTE_ROUND_COLUMN_TYPES)
        check_column_types(previous_rounds, DISPUTE_ROUND_COLUMN_TYPES)
        checked = rounds.withColumn(
            _IS_BROKEN_COLUMN,
            is_round_out_of_order(self._calendar) | ~self._has_its_steps(),
        )
        totals = (
            _prefix_columns(previous_rounds, _PREVIOUS_PREFIX)
            .join(_prefix_columns(checked, _ROUND_PREFIX), "dispute_id", "full")
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.countDistinct("dispute_id").alias("distinct_disputes"),
                F.count(f"{_ROUND_PREFIX}stage").alias("round_count"),
                F.count(F.when(self._is_round_following(), True)).alias("following"),
                F.count(F.when(_has_deadline(), True)).alias("deadlines"),
                F.count(F.when(F.col(f"{_ROUND_PREFIX}{_IS_BROKEN_COLUMN}"), True)).alias(
                    "broken"
                ),
                *self._list_report_totals(),
            )
            .collect()[0]
        )
        round_count = int(totals["round_count"])
        check_count_matches(
            build_exact_count_check(
                "rows", int(totals["rows"]), int(totals["distinct_disputes"])
            ),
            self.TABLE_NAME,
            f"each dispute has at most one {self.PREVIOUS_STAGE} round and one "
            f"{self.STAGE} round",
        )
        follow_check = build_exact_count_check(
            f"{self.TABLE_NAME} follow their round", int(totals["following"]), round_count
        )
        check_count_matches(
            follow_check,
            self.TABLE_NAME,
            f"a {self.STAGE} round follows a {self.PREVIOUS_OUTCOME} "
            f"{self.PREVIOUS_STAGE} round by {self.OPENED_FIRST_DAY} to "
            f"{self.OPENED_LAST_DAY} days, in a business-day batch, with the case's "
            f"analyst and amount ({self.RULE_IDS})",
        )
        deadline_check = build_exact_count_check(
            f"respond_by {RESPONSE_DAYS} days after the notice",
            int(totals["deadlines"]),
            round_count,
        )
        check_count_matches(
            deadline_check,
            self.TABLE_NAME,
            "respond_by is the notice's date + 30 (SRC-6.8)",
        )
        check_count_matches(
            build_exact_count_check("steps out of order", int(totals["broken"]), 0),
            self.TABLE_NAME,
            "each step follows the one before, in working hours and by the "
            f"deadline, with its stage's steps only ({self.STEP_RULE_IDS})",
        )
        return CountReport(
            title=f"{self.STAGE.replace('_', '-')} report",
            info_lines=(self._build_info_line(totals),),
            count_checks=(
                follow_check,
                deadline_check,
                *self._build_random_checks(totals),
            ),
        )

    @abstractmethod
    def _pick_rounds(self, candidates: DataFrame) -> DataFrame:
        """Keep the previous rounds whose dispute goes on to this stage.

        Args:
            candidates: The previous rounds with `PREVIOUS_OUTCOME`, with the
                columns of `_PREVIOUS_ROUND_COLUMNS`.

        Returns:
            The rounds picked, with at least the same columns.
        """

    @abstractmethod
    def _add_steps(self, opened: DataFrame) -> DataFrame:
        """Add the case's steps up to the submission, if any.

        Args:
            opened: The new rounds, as `_open_round` returned them.

        Returns:
            `opened` with the step columns of the stage and the temporary
            submitted date, null when the merchant accepted.
        """

    @abstractmethod
    def _has_stage_steps(self) -> Column:
        """Check whether a round has the steps of this stage and its outcome.

        Returns:
            A `boolean` column expression over a round's columns.
        """

    @abstractmethod
    def _list_report_totals(self) -> list[Column]:
        """List the stage's own counts, over the joined and prefixed rounds.

        Returns:
            Aggregate column expressions, each with an alias.
        """

    @abstractmethod
    def _build_info_line(self, totals: Row) -> str:
        """Build the report's info line from the counts.

        Args:
            totals: The counts of `summarize_rounds`.

        Returns:
            The line.
        """

    @abstractmethod
    def _build_random_checks(self, totals: Row) -> tuple[CountCheck, ...]:
        """Build the stage's random count checks from the counts.

        Args:
            totals: The counts of `summarize_rounds`.

        Returns:
            The checks, flagged in the report but never raised.
        """

    def _check_previous_stage_only(self, previous_rounds: DataFrame) -> None:
        """Check that every previous round has `PREVIOUS_STAGE`.

        Args:
            previous_rounds: The rounds to check.

        Raises:
            ValueError: If a round has another stage, naming the stages found.
        """
        other_stages = sorted(
            str(row["stage"])
            for row in previous_rounds.where(
                ~F.col("stage").eqNullSafe(self.PREVIOUS_STAGE)
            )
            .select("stage")
            .distinct()
            .collect()
        )
        if other_stages:
            raise ValueError(
                f"{self.PREVIOUS_ROUNDS_NAME} must hold only {self.PREVIOUS_STAGE} "
                f"rounds, got stages {', '.join(other_stages)}"
            )

    def _open_round(self, previous_rounds: DataFrame) -> DataFrame:
        """Open the next round of each dispute, after its previous round's ruling.

        The notice comes `OPENED_FIRST_DAY` to `OPENED_LAST_DAY` days after the
        ruling; a weekend rolls forward to Monday, or back to Friday when
        Monday would pass the last day. It arrives in one of the four batches
        (SRC-6.5), and `respond_by` is its date + 30 (SRC-6.8). The amount and
        the analyst are the case's (task 24's decision E1).

        Args:
            previous_rounds: The rounds the new ones follow, with `ruling_ts`.

        Returns:
            The new rounds, with `dispute_id`, `round_amount`, `analyst_id`,
            `stage`, `opened_ts`, `respond_by` and the temporary start date.
        """
        ruling_date = self._calendar.get_eastern_date(F.col("ruling_ts"))
        delay_days = self._steps.draw_day_in_range(
            "opened_delay", F.lit(self.OPENED_FIRST_DAY), F.lit(self.OPENED_LAST_DAY)
        )
        start_date = self._calendar.roll_to_business_day_within(
            F.date_add(ruling_date, delay_days),
            F.date_add(ruling_date, self.OPENED_LAST_DAY),
        )
        return (
            previous_rounds.select(
                "dispute_id",
                "round_amount",
                "analyst_id",
                F.lit(self.STAGE).alias("stage"),
                start_date.alias(_START_DATE_COLUMN),
            )
            .withColumn(
                "opened_ts",
                self._steps.draw_batch_ts("opened_batch", F.col(_START_DATE_COLUMN)),
            )
            .withColumn(
                "respond_by", F.date_add(F.col(_START_DATE_COLUMN), RESPONSE_DAYS)
            )
        )

    def _add_ruling(self, rounds: DataFrame) -> DataFrame:
        """Add the network's ruling on a submitted round (SRC-6.11, SRC-6.12).

        It comes `RULING_FIRST_DAY` to `RULING_LAST_DAY` days after the
        submission and is won with `LATER_ROUND_WIN_RATE`; a round with no
        submission was accepted by the merchant. The merchant holds the
        round's amount after a win and 0 after a loss (decision B3).

        Args:
            rounds: The rounds, with `round_amount` and the submitted date.

        Returns:
            `rounds` with `ruling_ts`, `outcome` and `returned_amount`.
        """
        is_won = self._steps.draw_uniform("ruling") < LATER_ROUND_WIN_RATE
        outcome = (
            F.when(
                F.col(SUBMITTED_DATE_COLUMN).isNull(), F.lit(MERCHANT_ACCEPTED_OUTCOME)
            )
            .when(is_won, F.lit(WON_OUTCOME))
            .otherwise(F.lit(LOST_OUTCOME))
        )
        returned_amount = (
            F.when(F.col("outcome") == WON_OUTCOME, F.col("round_amount"))
            .when(F.col("outcome") == LOST_OUTCOME, F.lit(Decimal("0.00")))
            .cast(DISPUTE_ROUND_COLUMN_TYPES["returned_amount"])
        )
        return (
            rounds.withColumn(
                "ruling_ts",
                self._steps.build_ruling_ts(self.RULING_FIRST_DAY, self.RULING_LAST_DAY),
            )
            .withColumn("outcome", outcome)
            .withColumn("returned_amount", returned_amount)
        )

    def _has_its_steps(self) -> Column:
        """Check whether a round has its stage and exactly its stage's steps.

        No later round has the first round's case opening, auto-acceptance or
        stall step, and every one has the case's analyst (SRC-8.1).

        Returns:
            A `boolean` column expression, never null.
        """
        has_no_first_round_steps = (
            F.col("case_opened_ts").isNull()
            & F.col("auto_accepted_ts").isNull()
            & F.col("stall_step").isNull()
            & F.col("analyst_id").isNotNull()
        )
        return F.coalesce(
            (F.col("stage") == self.STAGE)
            & has_no_first_round_steps
            & self._has_stage_steps(),
            F.lit(False),
        )

    def _is_round_following(self) -> Column:
        """Check whether a round follows its previous round, over the joined rounds.

        The previous round has `PREVIOUS_OUTCOME`; the notice comes within the
        stage's days, in a business-day batch; the analyst and the amount are
        the same.

        Returns:
            A `boolean` column expression, null or false when it doesn't follow.
        """
        opened_ts = F.col(f"{_ROUND_PREFIX}opened_ts")
        days_after = F.datediff(
            F.to_date(opened_ts), F.to_date(F.col(f"{_PREVIOUS_PREFIX}ruling_ts"))
        )
        return (
            (F.col(f"{_ROUND_PREFIX}stage") == self.STAGE)
            & (F.col(f"{_PREVIOUS_PREFIX}outcome") == self.PREVIOUS_OUTCOME)
            & days_after.between(self.OPENED_FIRST_DAY, self.OPENED_LAST_DAY)
            & _is_business_batch(opened_ts)
            & (
                F.col(f"{_ROUND_PREFIX}analyst_id")
                == F.col(f"{_PREVIOUS_PREFIX}analyst_id")
            )
            & (
                F.col(f"{_ROUND_PREFIX}round_amount")
                == F.col(f"{_PREVIOUS_PREFIX}round_amount")
            )
        )


class PreArbitrationBuilder(LaterRoundBuilder):
    """Builds the pre-arbitrations of one sale month's won first rounds.

    The issuer challenges 15% of the wins; the merchant accepts 40% and fights
    the rest, winning half (SRC-6.11). The case runs the first round's steps
    and timing, without expiry or late evidence (SRC-8.11).

    Example:
        pre_arbitration_builder = PreArbitrationBuilder(scenario, calendar)
        pre_arbitrations = pre_arbitration_builder.build_rounds(first_rounds).cache()
        pre_arbitration_builder.summarize_rounds(
            pre_arbitrations, first_rounds
        ).write_to_log(logger)
    """

    STAGE = PRE_ARBITRATION_STAGE
    PREVIOUS_STAGE = FIRST_CHARGEBACK_STAGE
    PREVIOUS_OUTCOME = WON_OUTCOME
    OPENED_FIRST_DAY = PRE_ARBITRATION_FIRST_DAY
    OPENED_LAST_DAY = PRE_ARBITRATION_LAST_DAY
    RULING_FIRST_DAY = CASE_RULING_FIRST_DAY
    RULING_LAST_DAY = CASE_RULING_LAST_DAY
    PREVIOUS_ROUNDS_NAME = "first_rounds"
    TABLE_NAME = "pre-arbitrations"
    RULE_IDS = "SRC-6.11"
    STEP_RULE_IDS = "SRC-8.10, SRC-8.11"

    def _pick_rounds(self, candidates: DataFrame) -> DataFrame:
        """Keep 15% of the won first rounds (SRC-6.11).

        Args:
            candidates: The won first rounds.

        Returns:
            The rounds the issuer challenges.
        """
        return candidates.where(self._steps.draw_uniform("pick") < PRE_ARBITRATION_SHARE)

    def _add_steps(self, opened: DataFrame) -> DataFrame:
        """Add the merchant's choice and the case's steps (SRC-6.11, SRC-8.11).

        The analyst notifies the merchant after the notice. The merchant
        accepts 40% of the rounds; for the others the evidence arrives and the
        analyst submits it.

        Args:
            opened: The pre-arbitrations, with the start date.

        Returns:
            `opened` with the notification, acceptance, evidence and
            submission columns.
        """
        with_choice = opened.withColumn(
            _IS_ACCEPTED_COLUMN,
            self._steps.draw_uniform("accept") < PRE_ARBITRATION_ACCEPT_SHARE,
        )
        is_accepted = F.col(_IS_ACCEPTED_COLUMN)
        notified = self._steps.add_notified(with_choice, F.lit(True), "opened_ts")
        accepted = self._steps.add_merchant_accepted(notified, is_accepted)
        with_evidence = self._add_evidence(accepted, ~is_accepted)
        return self._steps.add_submission(
            with_evidence, ~is_accepted, _EVIDENCE_DATE_COLUMN
        )

    def _add_evidence(self, pre_arbitrations: DataFrame, is_fought: Column) -> DataFrame:
        """Add when the merchant's evidence arrives for a fought pre-arbitration.

        The day is from 3 days after notification up to day 20 after the
        notice, so the analyst always has time to submit (SRC-8.11). A weekend
        rolls forward to Monday, or back to Friday when Monday would pass day 20.

        Args:
            pre_arbitrations: The pre-arbitrations, with the start date and
                the notified date.
            is_fought: Which pre-arbitrations the merchant fights.

        Returns:
            `pre_arbitrations` with `evidence_received_ts` and the temporary
            evidence date.
        """
        first_date = F.date_add(F.col(NOTIFIED_DATE_COLUMN), EVIDENCE_FIRST_DAY)
        last_date = F.date_add(F.col(_START_DATE_COLUMN), EVIDENCE_LIMIT_DAYS)
        drawn_date = F.date_add(
            first_date,
            self._steps.draw_day_in_range(
                "evidence_day", F.lit(0), F.datediff(last_date, first_date)
            ),
        )
        evidence_date = self._calendar.roll_to_business_day_within(drawn_date, last_date)
        return pre_arbitrations.withColumn(
            _EVIDENCE_DATE_COLUMN, F.when(is_fought, evidence_date)
        ).withColumn(
            "evidence_received_ts",
            F.when(
                is_fought,
                self._calendar.place_in_working_hours(
                    F.col(_EVIDENCE_DATE_COLUMN),
                    self._steps.draw_uniform("evidence_time"),
                ),
            ),
        )

    def _has_stage_steps(self) -> Column:
        """Check a pre-arbitration's steps (SRC-8.11).

        It is notified, then accepted with nothing held, or fought with
        evidence, a submission and a ruling.

        Returns:
            A `boolean` column expression.
        """
        is_accepted = (
            (F.col("outcome") == MERCHANT_ACCEPTED_OUTCOME)
            & F.col("merchant_accepted_ts").isNotNull()
            & F.col("evidence_received_ts").isNull()
            & F.col("evidence_submitted_ts").isNull()
            & F.col("ruling_ts").isNull()
            & F.col("returned_amount").isNull()
        )
        is_fought = (
            F.col("merchant_accepted_ts").isNull()
            & F.col("evidence_received_ts").isNotNull()
            & _has_ruling()
        )
        return F.col("merchant_notified_ts").isNotNull() & (is_accepted | is_fought)

    def _list_report_totals(self) -> list[Column]:
        """List the counts of wins, and of pre-arbitrations by outcome.

        Returns:
            Aggregate column expressions.
        """
        outcome = F.col(f"{_ROUND_PREFIX}outcome")
        return [
            F.count(
                F.when(F.col(f"{_PREVIOUS_PREFIX}outcome") == WON_OUTCOME, True)
            ).alias("won_first_rounds"),
            F.count(F.when(outcome == MERCHANT_ACCEPTED_OUTCOME, True)).alias("accepted"),
            F.count(F.when(outcome == WON_OUTCOME, True)).alias("won"),
            F.count(F.when(outcome == LOST_OUTCOME, True)).alias("lost"),
        ]

    def _build_info_line(self, totals: Row) -> str:
        """Build the line with the pre-arbitrations by outcome.

        Args:
            totals: The counts of `summarize_rounds`.

        Returns:
            The line.
        """
        return (
            f"pre-arbitrations: {int(totals['round_count'])} "
            f"({int(totals['accepted'])} merchant accepted, {int(totals['won'])} won, "
            f"{int(totals['lost'])} lost)"
        )

    def _build_random_checks(self, totals: Row) -> tuple[CountCheck, ...]:
        """Check the shares challenged, accepted and won (SRC-6.11).

        Args:
            totals: The counts of `summarize_rounds`.

        Returns:
            The three share checks.
        """
        round_count = int(totals["round_count"])
        fought_count = int(totals["won"]) + int(totals["lost"])
        return (
            build_share_count_check(
                "pre-arbitrations",
                round_count,
                int(totals["won_first_rounds"]),
                PRE_ARBITRATION_SHARE,
            ),
            build_share_count_check(
                "pre-arbitrations accepted",
                int(totals["accepted"]),
                round_count,
                PRE_ARBITRATION_ACCEPT_SHARE,
            ),
            build_share_count_check(
                "pre-arbitrations won",
                int(totals["won"]),
                fought_count,
                LATER_ROUND_WIN_RATE,
            ),
        )


class ArbitrationBuilder(LaterRoundBuilder):
    """Builds the arbitrations of one sale month's lost pre-arbitrations.

    The merchant escalates 3% of the lost pre-arbitrations, the larger amounts
    more often (SRC-6.12, decision C1). The analyst only submits the evidence
    (SRC-8.8), and the network rules for the merchant half the time. The
    pre-arbitrations must be saved or cached (decision E1).

    Example:
        arbitration_builder = ArbitrationBuilder(scenario, calendar)
        arbitrations = arbitration_builder.build_rounds(pre_arbitrations)
        arbitration_builder.summarize_rounds(
            arbitrations, pre_arbitrations
        ).write_to_log(logger)
    """

    STAGE = ARBITRATION_STAGE
    PREVIOUS_STAGE = PRE_ARBITRATION_STAGE
    PREVIOUS_OUTCOME = LOST_OUTCOME
    OPENED_FIRST_DAY = ARBITRATION_FIRST_DAY
    OPENED_LAST_DAY = ARBITRATION_LAST_DAY
    RULING_FIRST_DAY = ARBITRATION_RULING_FIRST_DAY
    RULING_LAST_DAY = ARBITRATION_RULING_LAST_DAY
    PREVIOUS_ROUNDS_NAME = "pre_arbitrations"
    TABLE_NAME = "arbitrations"
    RULE_IDS = "SRC-6.12"
    STEP_RULE_IDS = "SRC-8.8, SRC-8.10"

    def _pick_rounds(self, candidates: DataFrame) -> DataFrame:
        """Keep each lost pre-arbitration with a chance that grows with its amount.

        The chance is 3% × its amount ÷ the mean amount of the month's lost
        pre-arbitrations, capped at 1 (SRC-6.12, decision C1).

        Args:
            candidates: The lost pre-arbitrations.

        Returns:
            The rounds the merchant escalates.
        """
        # The DECIMAL mean is exact, so it doesn't depend on the partitioning
        # (SRC-C.4); only the chance is a double.
        mean_amount = candidates.agg(
            F.avg(F.col("round_amount")).alias(_MEAN_LOST_AMOUNT_COLUMN)
        )
        chance = F.least(
            F.lit(1.0),
            F.lit(ARBITRATION_SHARE)
            * F.col("round_amount").cast("double")
            / F.col(_MEAN_LOST_AMOUNT_COLUMN).cast("double"),
        )
        return candidates.crossJoin(mean_amount).where(
            self._steps.draw_uniform("pick") < chance
        )

    def _add_steps(self, opened: DataFrame) -> DataFrame:
        """Add the analyst's submission after the notice (SRC-8.8).

        Args:
            opened: The arbitrations, with the start date.

        Returns:
            `opened` with `evidence_submitted_ts` and the submitted date.
        """
        return self._steps.add_submission(opened, F.lit(True), _START_DATE_COLUMN)

    def _has_stage_steps(self) -> Column:
        """Check an arbitration's steps: only a submission and a ruling (SRC-8.8).

        Returns:
            A `boolean` column expression.
        """
        return (
            F.col("merchant_notified_ts").isNull()
            & F.col("evidence_received_ts").isNull()
            & F.col("merchant_accepted_ts").isNull()
            & _has_ruling()
        )

    def _list_report_totals(self) -> list[Column]:
        """List the arbitrations won and the amounts of the lost pre-arbitrations.

        Returns:
            Aggregate column expressions.
        """
        return [
            F.count(F.when(F.col(f"{_ROUND_PREFIX}outcome") == WON_OUTCOME, True)).alias(
                "won"
            ),
            F.collect_list(
                F.when(
                    F.col(f"{_PREVIOUS_PREFIX}outcome") == LOST_OUTCOME,
                    F.col(f"{_PREVIOUS_PREFIX}round_amount"),
                )
            ).alias("lost_amounts"),
        ]

    def _build_info_line(self, totals: Row) -> str:
        """Build the line with the arbitrations and those won.

        Args:
            totals: The counts of `summarize_rounds`.

        Returns:
            The line.
        """
        return f"arbitrations: {int(totals['round_count'])} ({int(totals['won'])} won)"

    def _build_random_checks(self, totals: Row) -> tuple[CountCheck, ...]:
        """Check the arbitrations against the sum of their chances (SRC-6.12).

        Args:
            totals: The counts of `summarize_rounds`.

        Returns:
            The one random count check.
        """
        chances = _list_arbitration_chances(totals["lost_amounts"])
        return (
            build_random_count_check(
                "arbitrations",
                int(totals["round_count"]),
                sum(chances),
                sum(chance * (1 - chance) for chance in chances),
            ),
        )


def _select_round_columns(rounds: DataFrame) -> DataFrame:
    """Select the `dispute_rounds` columns in order, null for a step not taken.

    Args:
        rounds: Later rounds with some of the columns.

    Returns:
        The rounds with the columns of `DISPUTE_ROUND_COLUMN_TYPES`.
    """
    return rounds.select(
        *[
            F.col(column_name)
            if column_name in rounds.columns
            else F.lit(None).cast(column_type).alias(column_name)
            for column_name, column_type in DISPUTE_ROUND_COLUMN_TYPES.items()
        ]
    )


def _list_arbitration_chances(lost_amounts: list[Decimal] | None) -> list[float]:
    """List the arbitration chance of each lost pre-arbitration (decision C1).

    Args:
        lost_amounts: The amounts of the month's lost pre-arbitrations.

    Returns:
        3% × each amount ÷ their mean, capped at 1; empty without amounts.
    """
    amounts = [float(amount) for amount in lost_amounts or []]
    if not amounts or sum(amounts) <= 0:
        return []
    mean_amount = sum(amounts) / len(amounts)
    return [min(1.0, ARBITRATION_SHARE * amount / mean_amount) for amount in amounts]


def _prefix_columns(rounds: DataFrame, prefix: str) -> DataFrame:
    """Prefix every column but `dispute_id`, to join rounds of different stages.

    Args:
        rounds: Rounds of one stage.
        prefix: Put before each column name, such as `"round_"`.

    Returns:
        The rounds with renamed columns.
    """
    return rounds.select(
        "dispute_id",
        *[
            F.col(column_name).alias(prefix + column_name)
            for column_name in rounds.columns
            if column_name != "dispute_id"
        ],
    )


def _is_business_batch(timestamp: Column) -> Column:
    """Check whether a UTC timestamp is one of a business day's dispute batches.

    The batches are from 14:00 to 20:00 UTC, so the UTC and Eastern dates agree.

    Args:
        timestamp: Column of UTC timestamps.

    Returns:
        A `boolean` column expression, null for a null timestamp.
    """
    return (
        ~F.dayofweek(timestamp).isin(_SATURDAY_DAY_OF_WEEK, _SUNDAY_DAY_OF_WEEK)
        & F.hour(timestamp).isin(*DISPUTE_BATCH_HOURS)
        & (F.minute(timestamp) == 0)
        & (F.second(timestamp) == 0)
    )


def _has_deadline() -> Column:
    """Check whether a joined round's `respond_by` is its notice's date + 30.

    The deadline rule is SRC-6.8.

    Returns:
        A `boolean` column expression.
    """
    return F.col(f"{_ROUND_PREFIX}respond_by") == F.date_add(
        F.to_date(F.col(f"{_ROUND_PREFIX}opened_ts")), RESPONSE_DAYS
    )


def _has_ruling() -> Column:
    """Check whether a round was submitted and ruled, keeping the right amount.

    The merchant holds the round's amount after a win and 0 after a loss
    (decision B3).

    Returns:
        A `boolean` column expression.
    """
    outcome = F.col("outcome")
    held_amount = F.col("returned_amount")
    return (
        F.col("evidence_submitted_ts").isNotNull()
        & F.col("ruling_ts").isNotNull()
        & (
            ((outcome == WON_OUTCOME) & (held_amount == F.col("round_amount")))
            | ((outcome == LOST_OUTCOME) & (held_amount == 0))
        )
    )
