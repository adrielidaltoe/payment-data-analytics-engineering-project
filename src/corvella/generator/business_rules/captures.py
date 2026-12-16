"""The capture of each payment and its end-of-day batch (SRC-2.2 to SRC-2.4, SRC-G.3).

`CaptureBuilder` adds, to the payments with their paths, when each payment is
captured, for how much, and the batch the capture is sent in.
"""

from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DecimalType

from corvella.generator.business_rules.payment_path_format import (
    BATCH_CLOSE_SECONDS,
    BATCH_DATE_COLUMN,
    CAPTURE_COLUMN_TYPES,
    CAPTURE_DUE_TS_COLUMN,
    PATH_COLUMN_TYPES,
    PATHS_WITH_CAPTURE,
    PaymentPath,
)
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.calendar import SECONDS_PER_DAY, BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import CountReport, build_share_count_check
from corvella.generator.core.identifiers import (
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

MAX_CAPTURE_DELAY_SECONDS_BY_SEGMENT = {
    "ecommerce": 5 * SECONDS_PER_DAY,
    "subscriptions": 0,
    "restaurants": 6 * 60 * 60,
    "retail": 0,
}
"""The longest wait from authorization to capture, by segment (SRC-2.3).

0 means captured in the authorization's second. Otherwise the wait is drawn
evenly from 1 second to this many (decisions D, E, G).
"""

PARTIAL_CAPTURE_SEGMENT = "ecommerce"
"""The segment whose captures can be partial (SRC-2.4)."""

PARTIAL_CAPTURE_SHARE = 0.03
"""Share of e-commerce captures that are partial (SRC-2.4)."""

LOWEST_PARTIAL_SHARE = 0.10
"""The smallest part of the authorized amount a partial capture takes."""

HIGHEST_PARTIAL_SHARE = 0.90
"""The largest part of the authorized amount a partial capture takes."""

TIP_SEGMENT = "restaurants"
"""The segment whose captures add a tip (SRC-2.4)."""

HIGHEST_TIP_SHARE = 0.25
"""The largest tip, as a share of the authorized amount (SRC-2.4)."""

FULL_SCALE_DAILY_CAPTURES = 453_000
"""Captures a day on the whole portfolio: the Volumes table's 4,530 at 1%."""

_INPUT_COLUMN_TYPES = {
    **{
        column_name: PAYMENT_COLUMN_TYPES[column_name]
        for column_name in (
            "payment_id",
            "merchant_id",
            "event_ts",
            "amount",
            "segment",
            SEQUENCE_NUMBER_COLUMN,
        )
    },
    **PATH_COLUMN_TYPES,
}
"""The columns the capture step reads, with their types."""

_FACTOR_TYPE = DecimalType(7, 6)
"""The type of the share of the amount a capture takes, so the amount stays
in DECIMAL (SRC-C.7)."""


class CaptureBuilder:
    """Adds each payment's capture and batch.

    Example:
        capture_builder = CaptureBuilder(scenario, calendar)
        payments_with_captures = capture_builder.build_captures(payments_with_paths)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed and the scale.
            calendar: The calendar, for Eastern dates and times.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    def build_captures(self, payments_with_paths: DataFrame) -> DataFrame:
        """Add the capture columns of `CAPTURE_COLUMN_TYPES`.

        Args:
            payments_with_paths: The table `PaymentPathAssigner.assign_paths`
                returned.

        Returns:
            `payments_with_paths` with the capture columns.

        Raises:
            KeyError: If a column the step reads is missing.
            TypeError: If one of those columns has another type.

        The job stops on a payment of a segment without a capture delay.
        """
        check_column_types(payments_with_paths, _INPUT_COLUMN_TYPES)
        return (
            payments_with_paths.transform(self._add_capture_ts)
            .transform(self._add_capture_id)
            .transform(self._add_captured_amount)
            .transform(self._add_batch_date)
            .transform(self._add_batch_id)
        )

    def summarize_captures(
        self, payments_with_captures: DataFrame, day_count: int
    ) -> CountReport:
        """Count the captures and the partial ones.

        It runs one Spark job: call it on a saved or cached table.

        Args:
            payments_with_captures: A table with the columns `build_captures`
                reads and adds; the hidden ones may be dropped.
            day_count: How many sale days the table covers, for the daily rate.

        Returns:
            The "captures report". A count out of its range is only flagged.

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
        """
        check_column_types(
            payments_with_captures,
            {
                "segment": PAYMENT_COLUMN_TYPES["segment"],
                "capture_id": CAPTURE_COLUMN_TYPES["capture_id"],
                "capture_type": CAPTURE_COLUMN_TYPES["capture_type"],
            },
        )
        is_captured = F.col("capture_id").isNotNull()
        totals = payments_with_captures.agg(
            F.count(F.when(is_captured, True)).alias("captures"),
            F.count(
                F.when(is_captured & (F.col("segment") == PARTIAL_CAPTURE_SEGMENT), True)
            ).alias("partial_segment_captures"),
            F.count(F.when(F.col("capture_type") == "partial", True)).alias("partial"),
        ).collect()[0]
        capture_count = int(totals["captures"])
        captures_per_day = capture_count / day_count if day_count else 0.0
        spec_per_day = self._scenario.scale * FULL_SCALE_DAILY_CAPTURES
        return CountReport(
            title="captures report",
            info_lines=(
                f"captures per day: {captures_per_day:,.0f} over {day_count} days "
                f"(the spec's {spec_per_day:,.0f} a day at this scale)",
            ),
            count_checks=(
                build_share_count_check(
                    "partial captures",
                    int(totals["partial"]),
                    int(totals["partial_segment_captures"]),
                    PARTIAL_CAPTURE_SHARE,
                ),
            ),
        )

    def _add_capture_ts(self, payments: DataFrame) -> DataFrame:
        """Add when each payment is, or would have been, captured (SRC-2.3).

        `capture_due_ts` is the authorization's time plus the segment's wait,
        for the paths with a capture and for `voided_before_capture`, whose
        void comes before it. `capture_ts` is the same time, for the paths
        with a capture only.

        Args:
            payments: The payments with their paths.

        Returns:
            `payments` with `capture_due_ts` and `capture_ts`.
        """
        unknown_segment_message = F.concat(
            F.lit("no capture delay for segment "),
            F.coalesce(F.col("segment"), F.lit("null")),
        )
        delay_seconds: Column = F.raise_error(unknown_segment_message)
        for segment_name, max_delay in MAX_CAPTURE_DELAY_SECONDS_BY_SEGMENT.items():
            segment_delay = (
                self._random_values.draw_integer(
                    "payment_id", f"capture_delay_{segment_name}", 1, max_delay
                )
                if max_delay > 0
                else F.lit(0).cast("bigint")
            )
            delay_seconds = F.when(
                F.col("segment") == segment_name, segment_delay
            ).otherwise(delay_seconds)
        due_ts = F.timestamp_seconds(F.unix_seconds(F.col("event_ts")) + delay_seconds)
        has_capture = F.col("path").isin(*PATHS_WITH_CAPTURE)
        has_due_time = has_capture | (F.col("path") == PaymentPath.VOIDED_BEFORE_CAPTURE)
        return payments.withColumn(
            CAPTURE_DUE_TS_COLUMN, F.when(has_due_time, due_ts)
        ).withColumn("capture_ts", F.when(has_capture, F.col(CAPTURE_DUE_TS_COLUMN)))

    def _add_capture_id(self, payments: DataFrame) -> DataFrame:
        """Add the capture ID, from the payment's sequence number (SRC-C.12).

        Args:
            payments: The payments, with `capture_ts`.

        Returns:
            `payments` with `capture_id`, null when not captured.
        """
        capture_id = self._id_factory.build_coded_id(
            CodedPrefix.CAPTURE, F.col(SEQUENCE_NUMBER_COLUMN)
        )
        return payments.withColumn(
            "capture_id", F.when(F.col("capture_ts").isNotNull(), capture_id)
        )

    def _add_captured_amount(self, payments: DataFrame) -> DataFrame:
        """Add the captured amount and the capture type (SRC-2.4).

        E-commerce captures are `PARTIAL_CAPTURE_SHARE` partial, for 10% to
        90% of the amount. Restaurant captures add a tip of 0% to 25%. Every
        other capture is the amount. The amount is rounded half up to the cent.

        Args:
            payments: The payments, with `capture_ts`.

        Returns:
            `payments` with `captured_amount` and `capture_type`, null when
            not captured.
        """
        is_partial = (F.col("segment") == PARTIAL_CAPTURE_SEGMENT) & (
            self._random_values.draw_uniform("payment_id", "partial_capture")
            < PARTIAL_CAPTURE_SHARE
        )
        partial_share = self._random_values.draw_uniform(
            "payment_id",
            "partial_capture_share",
            LOWEST_PARTIAL_SHARE,
            HIGHEST_PARTIAL_SHARE,
        )
        tip_share = self._random_values.draw_uniform(
            "payment_id", "tip_share", 0.0, HIGHEST_TIP_SHARE
        )
        amount_factor = (
            F.when(is_partial, F.round(partial_share, 6).cast(_FACTOR_TYPE))
            .when(
                F.col("segment") == TIP_SEGMENT,
                (F.lit(1) + F.round(tip_share, 6)).cast(_FACTOR_TYPE),
            )
            .otherwise(F.lit(Decimal("1.000000")).cast(_FACTOR_TYPE))
        )
        captured_amount = F.round(F.col("amount") * amount_factor, 2).cast(
            DecimalType(18, 2)
        )
        is_captured = F.col("capture_ts").isNotNull()
        return payments.withColumn(
            "captured_amount", F.when(is_captured, captured_amount)
        ).withColumn(
            "capture_type",
            F.when(is_captured, F.when(is_partial, "partial").otherwise("full")),
        )

    def _add_batch_date(self, payments: DataFrame) -> DataFrame:
        """Add the capture's batch date, from `get_batch_date` (SRC-G.3).

        Args:
            payments: The payments, with `capture_ts`.

        Returns:
            `payments` with `batch_date`, null when not captured.
        """
        capture_ts = F.col("capture_ts")
        return payments.withColumn(
            BATCH_DATE_COLUMN,
            F.when(capture_ts.isNotNull(), get_batch_date(self._calendar, capture_ts)),
        )

    def _add_batch_id(self, payments: DataFrame) -> DataFrame:
        """Add the batch ID, such as `bat_20260815_00412` (SRC-C.12).

        Args:
            payments: The payments, with `batch_date` and `merchant_id`.

        Returns:
            `payments` with `batch_id`, null when not captured.
        """
        batch_date = F.col(BATCH_DATE_COLUMN)
        batch_id = self._id_factory.build_batch_id(batch_date, F.col("merchant_id"))
        return payments.withColumn("batch_id", F.when(batch_date.isNotNull(), batch_id))


def get_batch_date(calendar: BusinessCalendar, event_ts: Column) -> Column:
    """Get the Eastern date of the merchant batch an event joins (SRC-G.3).

    A batch closes at 23:00 US Eastern, so an event at 23:00 or later joins
    the next day's batch. Captures and refunds both use it (task 19,
    decision E).

    Args:
        calendar: The calendar, for Eastern dates and times.
        event_ts: Column of UTC timestamps, such as `capture_ts` or `refund_ts`.

    Returns:
        A `date` column expression. A null `event_ts` stops the job: guard it
        with `F.when` where it can be null.
    """
    event_date = calendar.get_eastern_date(event_ts)
    is_after_close = (
        calendar.get_eastern_seconds_after_midnight(event_ts) >= BATCH_CLOSE_SECONDS
    )
    return F.when(is_after_close, F.date_add(event_date, 1)).otherwise(event_date)
