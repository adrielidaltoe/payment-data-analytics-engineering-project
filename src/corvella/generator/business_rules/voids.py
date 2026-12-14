"""The voids of the payments on a void path (SRC-3.2 to SRC-3.4).

`VoidBuilder` adds, to the payments with their captures, when each voided
payment is voided, for how much and why: before capture, or after capture but
before its batch is sent.
"""

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from corvella.generator.business_rules.payment_path_format import (
    BATCH_CLOSE_SECONDS,
    BATCH_DATE_COLUMN,
    CAPTURE_COLUMN_TYPES,
    CAPTURE_DUE_TS_COLUMN,
    PATH_COLUMN_TYPES,
    PATHS_WITH_VOID,
    VOID_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import CountReport
from corvella.generator.core.identifiers import (
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

REASON_WEIGHTS_BEFORE_CAPTURE = {"out_of_stock": 1, "order_cancelled": 1}
"""The reasons of a void before capture, equally likely (SRC-3.2, decision G)."""

REASON_WEIGHTS_AFTER_CAPTURE = {"wrong_amount": 1, "duplicate_charge": 1}
"""The reasons of a void after capture, equally likely (SRC-3.3, decision G)."""

FULL_SCALE_DAILY_VOIDS = 3_600
"""Voids a day on the whole portfolio: the Volumes table's 36 at 1% (decision J)."""

_INPUT_COLUMN_TYPES = {
    **{
        column_name: PAYMENT_COLUMN_TYPES[column_name]
        for column_name in ("payment_id", "event_ts", "amount", SEQUENCE_NUMBER_COLUMN)
    },
    **PATH_COLUMN_TYPES,
    **{
        column_name: CAPTURE_COLUMN_TYPES[column_name]
        for column_name in (
            CAPTURE_DUE_TS_COLUMN,
            "capture_ts",
            "captured_amount",
            BATCH_DATE_COLUMN,
        )
    },
}
"""The columns the void step reads, with their types."""


class VoidBuilder:
    """Adds each voided payment's void.

    Example:
        void_builder = VoidBuilder(scenario, calendar)
        payments_with_voids = void_builder.build_voids(payments_with_captures)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed and the scale.
            calendar: The calendar, for the batch close.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    def build_voids(self, payments_with_captures: DataFrame) -> DataFrame:
        """Add the void columns of `VOID_COLUMN_TYPES`.

        Args:
            payments_with_captures: The table `CaptureBuilder.build_captures`
                returned.

        Returns:
            `payments_with_captures` with the void columns, null when the
            payment is not voided.

        Raises:
            KeyError: If a column the step reads is missing.
            TypeError: If one of those columns has another type.
        """
        check_column_types(payments_with_captures, _INPUT_COLUMN_TYPES)
        return (
            payments_with_captures.transform(self._add_void_id)
            .transform(self._add_void_ts)
            .transform(self._add_void_amount)
            .transform(self._add_void_reason)
        )

    def summarize_voids(
        self, payments_with_voids: DataFrame, day_count: int
    ) -> CountReport:
        """Count the voids per day, against the Volumes table.

        It runs one Spark job: call it on a saved or cached table.

        Args:
            payments_with_voids: A table with `void_id`.
            day_count: How many sale days the table covers, for the daily rate.

        Returns:
            The "voids report", an information line.

        Raises:
            KeyError: If `void_id` is missing.
            TypeError: If it has another type.
        """
        check_column_types(payments_with_voids, {"void_id": VOID_COLUMN_TYPES["void_id"]})
        void_count = int(
            payments_with_voids.agg(F.count("void_id").alias("voids")).collect()[0][
                "voids"
            ]
        )
        voids_per_day = void_count / day_count if day_count else 0.0
        spec_per_day = self._scenario.scale * FULL_SCALE_DAILY_VOIDS
        return CountReport(
            title="voids report",
            info_lines=(
                f"voids per day: {voids_per_day:,.1f} over {day_count} days "
                f"(the spec's {spec_per_day:,.1f} a day at this scale)",
            ),
            count_checks=(),
        )

    def _add_void_id(self, payments: DataFrame) -> DataFrame:
        """Add the void ID, from the payment's sequence number (SRC-C.12).

        Args:
            payments: The payments, with `path`.

        Returns:
            `payments` with `void_id`, null when not voided.
        """
        void_id = self._id_factory.build_coded_id(
            CodedPrefix.VOID, F.col(SEQUENCE_NUMBER_COLUMN)
        )
        return payments.withColumn(
            "void_id", F.when(F.col("path").isin(*PATHS_WITH_VOID), void_id)
        )

    def _add_void_ts(self, payments: DataFrame) -> DataFrame:
        """Add when the payment is voided (SRC-3.2, SRC-3.3, SRC-G.3).

        Before capture: from the authorization up to, but not including, the
        time it would have been captured. After capture: from the capture up
        to, but not including, the earlier of its batch's 23:00 US Eastern
        close and the end of the capture's Eastern day, so the void comes the
        same day and before the batch is sent (decision P).

        Args:
            payments: The payments, with `event_ts`, `capture_due_ts`,
                `capture_ts` and `batch_date`.

        Returns:
            `payments` with `void_ts`, null when not voided.

        The job stops on a voided payment whose window is empty.
        """
        path = F.col("path")
        is_before_capture = path == PaymentPath.VOIDED_BEFORE_CAPTURE
        is_after_capture = path == PaymentPath.VOIDED_AFTER_CAPTURE
        batch_close_ts = self._calendar.build_utc_timestamp(
            F.col(BATCH_DATE_COLUMN), BATCH_CLOSE_SECONDS
        )
        capture_day_end_ts = self._calendar.build_utc_timestamp(
            F.date_add(self._calendar.get_eastern_date(F.col("capture_ts")), 1), 0
        )
        window_start = F.when(is_before_capture, F.col("event_ts")).when(
            is_after_capture, F.col("capture_ts")
        )
        window_end = F.when(is_before_capture, F.col(CAPTURE_DUE_TS_COLUMN)).when(
            is_after_capture, F.least(batch_close_ts, capture_day_end_ts)
        )
        window_seconds = F.unix_seconds(window_end) - F.unix_seconds(window_start)
        offset_seconds = F.floor(
            self._random_values.draw_uniform("payment_id", "void_time") * window_seconds
        )
        empty_window_message = F.concat(
            F.lit("payment "),
            F.col("payment_id"),
            F.lit(" has no time left to be voided: its window from "),
            window_start.cast("string"),
            F.lit(" to "),
            window_end.cast("string"),
            F.lit(" is empty"),
        )
        void_ts = F.when(
            (is_before_capture | is_after_capture) & (window_seconds <= 0),
            F.raise_error(empty_window_message),
        ).otherwise(F.timestamp_seconds(F.unix_seconds(window_start) + offset_seconds))
        return payments.withColumn("void_ts", void_ts)

    def _add_void_amount(self, payments: DataFrame) -> DataFrame:
        """Add the void amount: always the full amount (SRC-3.4).

        Args:
            payments: The payments, with `amount` and `captured_amount`.

        Returns:
            `payments` with `void_amount`: the authorized amount before
            capture, the captured amount after, null when not voided.
        """
        path = F.col("path")
        return payments.withColumn(
            "void_amount",
            F.when(path == PaymentPath.VOIDED_BEFORE_CAPTURE, F.col("amount")).when(
                path == PaymentPath.VOIDED_AFTER_CAPTURE, F.col("captured_amount")
            ),
        )

    def _add_void_reason(self, payments: DataFrame) -> DataFrame:
        """Add the merchant's reason, by void type (SRC-3.2, SRC-3.3).

        Args:
            payments: The payments, with `path`.

        Returns:
            `payments` with `void_reason`, null when not voided.
        """
        path = F.col("path")
        return payments.withColumn(
            "void_reason",
            F.when(
                path == PaymentPath.VOIDED_BEFORE_CAPTURE,
                self._random_values.choose_weighted(
                    "payment_id", "void_reason_before", REASON_WEIGHTS_BEFORE_CAPTURE
                ),
            ).when(
                path == PaymentPath.VOIDED_AFTER_CAPTURE,
                self._random_values.choose_weighted(
                    "payment_id", "void_reason_after", REASON_WEIGHTS_AFTER_CAPTURE
                ),
            ),
        )
