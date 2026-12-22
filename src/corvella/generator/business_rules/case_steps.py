"""The timing of the steps of a dispute case, shared by its rounds.

`CaseStepScheduler` places the steps that the first round and the
pre-arbitration share (task 25's decision A1): the merchant's notification
(SRC-8.4), the merchant's acceptance (SRC-8.7), the analyst's submission
(SRC-8.6, SRC-8.8) and the network's ruling, each in working hours or in a
dispute batch (SRC-8.10). Each round creates its own scheduler with a salt
prefix, so its draws never reuse another round's. `is_round_out_of_order`
checks a round's steps, for the reports of every round.
"""

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame

from corvella.generator.business_rules.disputes import (
    DISPUTE_BATCH_HOURS,
    build_dispute_batch_ts,
)
from corvella.generator.core.calendar import (
    WORKING_HOURS_END_SECONDS,
    WORKING_HOURS_START_SECONDS,
    BusinessCalendar,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator

CASE_OPENED_MAX_SECONDS = 3599
"""The case opens up to this many seconds after the notice (SRC-8.3)."""

NOTIFY_DELAY_SHARES = {"0": 20, "1": 40, "2": 25, "3": 15}
"""Business days from the round's start to the notification, with their shares
in percent: median 1 (SRC-8.4)."""

NOTIFY_TAIL_SHARE = 0.05
"""The share of rounds notified late, when the queue is backed up (SRC-8.4,
task 24's decision F1)."""

NOTIFY_TAIL_FIRST_DAY = 4
NOTIFY_TAIL_LAST_DAY = 10
"""The late notifications' business days after the round's start (SRC-8.4)."""

SAME_DAY_NOTIFY_GAP_SECONDS = 60
"""A notification on the round's first day comes at least this long after the
round's start, so it always follows it."""

ACCEPT_FIRST_DAY = 2
ACCEPT_LAST_DAY = 15
"""Days from notification to the merchant's acceptance (SRC-8.7)."""

SUBMIT_LAST_BUSINESS_DAY = 5
"""The analyst submits 1 to this many business days after the evidence, or
after the arbitration's notice (SRC-8.6, SRC-8.8)."""

NOTIFIED_DATE_COLUMN = "notified_date"
SUBMITTED_DATE_COLUMN = "submitted_date"
"""Temporary columns the scheduler adds, for the steps that follow."""

_WORKING_DAY_SECONDS = WORKING_HOURS_END_SECONDS - WORKING_HOURS_START_SECONDS

_WORKING_STEPS = (
    "merchant_notified_ts",
    "evidence_received_ts",
    "evidence_submitted_ts",
    "merchant_accepted_ts",
)
"""The steps an analyst or the merchant takes, in working hours (SRC-8.10)."""


class CaseStepScheduler:
    """Places the steps of one round of a dispute case, keyed on `dispute_id`.

    Example:
        steps = CaseStepScheduler(random_values, calendar, "pre_arbitration_")
        rounds = steps.add_notified(rounds, F.lit(True), "opened_ts")
        rounds = steps.add_merchant_accepted(rounds, F.col("is_accepted"))
    """

    def __init__(
        self,
        random_values: RandomValueGenerator,
        calendar: BusinessCalendar,
        salt_prefix: str,
    ) -> None:
        """Create the scheduler of one round.

        Args:
            random_values: The run's random value generator.
            calendar: The calendar, for business days and working hours.
            salt_prefix: Put before every salt, such as `"pre_arbitration_"`;
                empty for the first round, whose salts predate the scheduler.
        """
        self._random_values = random_values
        self._calendar = calendar
        self._salt_prefix = salt_prefix

    def draw_uniform(self, salt: str) -> Column:
        """Draw a number from 0 up to, but not including, 1 for each dispute.

        Args:
            salt: A label naming the choice; the round's prefix is added.

        Returns:
            A `double` column expression.
        """
        return self._random_values.draw_uniform("dispute_id", self._salt_prefix + salt)

    def draw_day_in_range(self, salt: str, first_day: Column, last_day: Column) -> Column:
        """Draw a whole number from `first_day` to `last_day`, each equally likely.

        Args:
            salt: A label naming the choice; the round's prefix is added.
            first_day: Column of the smallest values.
            last_day: Column of the largest values, at least `first_day`.

        Returns:
            An `int` column expression.
        """
        unit_value = self.draw_uniform(salt)
        return (first_day + F.floor(unit_value * (last_day - first_day + 1))).cast("int")

    def draw_batch_ts(self, salt: str, on_date: Column) -> Column:
        """Draw one of a business day's dispute batches (SRC-F.1).

        Args:
            salt: A label naming the choice; the round's prefix is added.
            on_date: Column of business days.

        Returns:
            A UTC `timestamp` column expression.
        """
        batch_number = self._random_values.draw_integer(
            "dispute_id", self._salt_prefix + salt, 0, len(DISPUTE_BATCH_HOURS) - 1
        )
        return build_dispute_batch_ts(on_date, batch_number)

    def add_notified(
        self, rounds: DataFrame, is_notified: Column, after_ts_column: str
    ) -> DataFrame:
        """Add when the analyst notifies the merchant (SRC-8.4, SRC-8.10).

        The notification comes 0 to 3 business days after `after_ts_column`
        (median 1), or 4 to 10 for `NOTIFY_TAIL_SHARE` of the rounds, at a
        time drawn in working hours: on the first day, after it.

        Args:
            rounds: The rounds, with `dispute_id` and `after_ts_column`.
            is_notified: Which rounds are notified.
            after_ts_column: The step the notification follows, such as
                `case_opened_ts`, in working hours.

        Returns:
            `rounds` with `merchant_notified_ts` and the temporary notified date.
        """
        usual_delay = self._random_values.choose_weighted(
            "dispute_id", self._salt_prefix + "notify_delay", NOTIFY_DELAY_SHARES
        ).cast("int")
        tail_delay = self._random_values.draw_integer(
            "dispute_id",
            self._salt_prefix + "notify_tail_delay",
            NOTIFY_TAIL_FIRST_DAY,
            NOTIFY_TAIL_LAST_DAY,
        )
        is_tail = self.draw_uniform("notify_tail") < NOTIFY_TAIL_SHARE
        delay_days = F.when(is_tail, tail_delay).otherwise(usual_delay)
        start_date = self._calendar.get_eastern_date(F.col(after_ts_column))
        notified_date = self._calendar.add_business_days(start_date, delay_days)
        start_seconds = self._calendar.get_eastern_seconds_after_midnight(
            F.col(after_ts_column)
        )
        earliest_share = (
            start_seconds + SAME_DAY_NOTIFY_GAP_SECONDS - WORKING_HOURS_START_SECONDS
        ) / _WORKING_DAY_SECONDS
        time_share = self.draw_uniform("notify_time")
        day_share = F.when(
            notified_date == start_date,
            earliest_share + (1 - earliest_share) * time_share,
        ).otherwise(time_share)
        return rounds.withColumn(
            NOTIFIED_DATE_COLUMN, F.when(is_notified, notified_date)
        ).withColumn(
            "merchant_notified_ts",
            F.when(
                is_notified,
                self._calendar.place_in_working_hours(notified_date, day_share),
            ),
        )

    def add_merchant_accepted(self, rounds: DataFrame, is_accepted: Column) -> DataFrame:
        """Add when the merchant accepts the round (SRC-8.7, SRC-8.10).

        The day is 2 to 15 days after notification and never after
        `respond_by`; a weekend rolls forward to Monday, or back to Friday when
        Monday would pass either limit.

        Args:
            rounds: The rounds, with `respond_by` and the notified date.
            is_accepted: Which rounds the merchant accepts.

        Returns:
            `rounds` with `merchant_accepted_ts`.
        """
        notified_date = F.col(NOTIFIED_DATE_COLUMN)
        last_day = F.least(
            F.lit(ACCEPT_LAST_DAY), F.datediff(F.col("respond_by"), notified_date)
        )
        delay_days = self.draw_day_in_range(
            "accept_delay", F.lit(ACCEPT_FIRST_DAY), last_day
        )
        accepted_date = self._calendar.roll_to_business_day_within(
            F.date_add(notified_date, delay_days), F.date_add(notified_date, last_day)
        )
        accepted_ts = self._calendar.place_in_working_hours(
            accepted_date, self.draw_uniform("accept_time")
        )
        return rounds.withColumn("merchant_accepted_ts", F.when(is_accepted, accepted_ts))

    def add_submission(
        self, rounds: DataFrame, is_submitted: Column, after_date_column: str
    ) -> DataFrame:
        """Add when the analyst submits the evidence (SRC-8.6, SRC-8.8, SRC-8.10).

        The submission comes 1 to 5 business days after `after_date_column`,
        never after `respond_by`, at a time drawn in working hours.

        Args:
            rounds: The rounds, with `respond_by` and `after_date_column`.
            is_submitted: Which rounds are submitted; they must have business
                days left between `after_date_column` and `respond_by`.
            after_date_column: The date the submission follows: the evidence's,
                or the arbitration's notice.

        Returns:
            `rounds` with `evidence_submitted_ts` and the temporary submitted date.
        """
        days_left = self._calendar.count_business_days(
            F.col(after_date_column), F.col("respond_by")
        )
        submit_days = self.draw_day_in_range(
            "submit_delay", F.lit(1), F.least(F.lit(SUBMIT_LAST_BUSINESS_DAY), days_left)
        )
        submitted_date = self._calendar.add_business_days(
            F.col(after_date_column), submit_days
        )
        return rounds.withColumn(
            SUBMITTED_DATE_COLUMN, F.when(is_submitted, submitted_date)
        ).withColumn(
            "evidence_submitted_ts",
            F.when(
                is_submitted,
                self._calendar.place_in_working_hours(
                    F.col(SUBMITTED_DATE_COLUMN), self.draw_uniform("submit_time")
                ),
            ),
        )

    def build_ruling_ts(self, first_day: int, last_day: int) -> Column:
        """Build the time of the network's ruling on a submitted round.

        The notice comes `first_day` to `last_day` days after the submission,
        on the next business day if that is a weekend, in one of the four
        batches.

        Args:
            first_day: The fewest days after the submission.
            last_day: The most days after the submission.

        Returns:
            A UTC `timestamp` column expression, null when nothing was submitted.
        """
        ruling_days = self._random_values.draw_integer(
            "dispute_id", self._salt_prefix + "ruling_delay", first_day, last_day
        )
        submitted_date = F.col(SUBMITTED_DATE_COLUMN)
        ruling_date = self._calendar.roll_to_business_day(
            F.date_add(submitted_date, ruling_days.cast("int"))
        )
        return F.when(
            submitted_date.isNotNull(), self.draw_batch_ts("ruling_batch", ruling_date)
        )


def is_round_out_of_order(calendar: BusinessCalendar) -> Column:
    """Check whether a round breaks the order, hours or deadline of its steps.

    Args:
        calendar: The calendar, for working hours and Eastern dates.

    Returns:
        A `boolean` column expression over the `dispute_rounds` columns: true
        when a step comes before the one it follows, an analyst or merchant
        step is outside working hours, or a step that must meet the deadline is
        after `respond_by`. Missing steps are not checked.
    """
    get_date = calendar.get_eastern_date_or_null
    out_of_hours = [
        F.when(F.col(step).isNotNull(), ~calendar.is_in_working_hours(F.col(step)))
        for step in _WORKING_STEPS
    ]
    breaks = [
        F.col("case_opened_ts") < F.col("opened_ts"),
        F.col("case_opened_ts")
        > F.col("opened_ts") + F.expr(f"INTERVAL {CASE_OPENED_MAX_SECONDS} SECONDS"),
        F.col("auto_accepted_ts") != F.col("case_opened_ts"),
        F.col("merchant_notified_ts") <= F.col("case_opened_ts"),
        F.col("merchant_notified_ts") <= F.col("opened_ts"),
        F.col("evidence_received_ts") <= F.col("merchant_notified_ts"),
        F.col("evidence_submitted_ts") <= F.col("evidence_received_ts"),
        F.col("evidence_submitted_ts") <= F.col("opened_ts"),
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
