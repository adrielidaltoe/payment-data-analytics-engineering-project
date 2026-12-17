"""The ordinary refunds of settled payments (SRC-4.2 to SRC-4.4, SRC-5.5).

`RefundBuilder` picks, among the settled payments of one sale month, those the
merchant refunds on its own, and builds one row per refund: when it is issued,
for how much, why, and the batch it settles with. A payment can have two
refunds, so they form their own table rather than columns of the payments
table. Refunds after an early alert (`reason = dispute_alert`) are built by
`alerts.py` in the same format, and settled by the same `add_refund_settlement`.
"""

from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Row
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.captures import get_batch_date
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    is_settled_payment,
)
from corvella.generator.business_rules.settlement import draw_settlement_date
from corvella.generator.core.calendar import SECONDS_PER_DAY, BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import (
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

REFUND_SHARE = 0.03
"""Share of settled sales that get a refund (SRC-4.3)."""

PARTIAL_REFUND_SHARE = 0.30
"""Share of refunded payments whose first refund is partial (SRC-4.3)."""

SECOND_REFUND_SHARE = 0.10
"""Share of partially refunded payments that get a second refund (SRC-4.4)."""

LOWEST_REFUND_DELAY_DAYS = 1
"""The fewest days from the settlement date, or the first refund, to a refund."""

HIGHEST_REFUND_DELAY_DAYS = 30
"""The most days from the settlement date, or the first refund, to a refund."""

LOWEST_PARTIAL_SHARE = 0.10
"""The smallest part of the captured amount a first partial refund gives back
(decision A)."""

HIGHEST_PARTIAL_SHARE = 0.90
"""The largest part of the captured amount a first partial refund gives back
(decision A)."""

LOWEST_SECOND_SHARE = 0.10
"""The smallest part of what is left a second refund gives back (decision A)."""

HIGHEST_SECOND_SHARE = 1.00
"""The largest part of what is left a second refund gives back (decision A)."""

SMALLEST_REFUND_AMOUNT = Decimal("0.01")
"""Every refund gives back at least a cent (SRC-G.4, decision A)."""

REASON_WEIGHTS = {
    "customer_return": 1,
    "duplicate_charge": 1,
    "service_cancelled": 1,
    "goodwill": 1,
}
"""The reasons of an ordinary refund, equally likely (SRC-4.1, decision B)."""

ALERT_REFUND_REASON = "dispute_alert"
"""The reason of a refund after an early alert (SRC-4.5)."""

FIRST_REFUND_SLOT = 0
"""The slot of a payment's first ordinary refund (decision D)."""

SECOND_REFUND_SLOT = 1
"""The slot of a payment's second ordinary refund (decision D)."""

ALERT_REFUND_SLOT = 2
"""The slot of a payment's refund after an early alert, in task 20 (decision D)."""

REFUND_SLOT_COUNT = 3
"""Refund slots per payment: a refund's sequence number is its payment's times
this, plus its slot (decision D)."""

FULL_SCALE_DAILY_REFUNDS = 14_000
"""Refunds a day on the whole portfolio, alert refunds included: the Volumes
table's 140 at 1%."""

REFUND_COLUMN_TYPES: dict[str, DataType] = {
    "refund_id": StringType(),
    "payment_id": StringType(),
    "merchant_id": StringType(),
    "refund_ts": TimestampType(),
    "refund_amount": DecimalType(18, 2),
    "reason": StringType(),
    "batch_id": StringType(),
    "settlement_date": DateType(),
}
"""The columns of the refunds table, in order, one row per refund."""

_INPUT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "merchant_id",
        "path",
        "captured_amount",
        "settlement_date",
        SEQUENCE_NUMBER_COLUMN,
    )
}
"""The payments columns the refund step reads, with their types."""

_SUMMARY_PAYMENT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "event_ts",
        "path",
        "captured_amount",
        "settlement_date",
    )
}
"""The payments columns the refunds report reads, with their types."""

_SUMMARY_REFUND_COLUMN_TYPES = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "refund_amount", "reason")
}
"""The refunds columns the refunds report reads, with their types."""

_REFUND_SLOT_COLUMN = "refund_slot"
"""Hidden: the refund's slot, from which its ID is built."""

_BATCH_DATE_COLUMN = "batch_date"
"""Hidden: the Eastern date of the refund's batch."""

_MONEY_TYPE = DecimalType(18, 2)
"""The type of every amount (SRC-C.7)."""

_SHARE_TYPE = DecimalType(7, 6)
"""The type of the share a refund gives back, so the amount stays in DECIMAL
(SRC-C.7)."""


class RefundBuilder:
    """Builds the ordinary refunds of one sale month's settled payments.

    Example:
        refund_builder = RefundBuilder(scenario, calendar)
        refunds = refund_builder.build_refunds(payment_paths)
        refund_builder.summarize_refunds(refunds, payment_paths).write_to_log(logger)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed and the scale.
            calendar: The calendar, for Eastern dates and business days.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    def build_refunds(self, payment_paths: DataFrame) -> DataFrame:
        """Build one row per ordinary refund (SRC-4.2 to SRC-4.4).

        Args:
            payment_paths: The table `build_payment_paths` returned, one sale
                month.

        Returns:
            The columns of `REFUND_COLUMN_TYPES`, in order. Spark computes
            nothing yet.

        Raises:
            KeyError: If a column the step reads is missing.
            TypeError: If one of those columns has another type.
        """
        check_column_types(payment_paths, _INPUT_COLUMN_TYPES)
        refunded_payments = payment_paths.transform(
            self._select_refunded_payments
        ).transform(self._add_first_refund)
        first_refunds = refunded_payments.transform(self._select_first_refunds)
        second_refunds = refunded_payments.transform(self._build_second_refunds)
        return (
            first_refunds.unionByName(second_refunds)
            .transform(self._add_refund_id)
            .transform(self._add_reason)
            .transform(self._add_settlement)
            .select(*REFUND_COLUMN_TYPES)
        )

    def summarize_refunds(
        self, refunds: DataFrame, payment_paths: DataFrame
    ) -> CountReport:
        """Count the refunds, and stop the run on a refund that breaks a rule.

        A payment's refunds must never exceed its captured amount (SRC-4.4),
        and only settled payments are refunded (SRC-4.2): those can only fail
        through a bug, so they raise, on every refund. The counts are random
        and only flagged; the refunded, partial and second ones count ordinary
        refunds only, so alert refunds joined into the table don't change their
        shares. It runs two Spark jobs: call it on saved or cached tables.

        Args:
            refunds: A table with `payment_id`, `refund_amount` and `reason`,
                such as the one `build_refunds` returned, alert refunds
                included or not.
            payment_paths: The table `build_payment_paths` returned, for the
                settled payments and the sale days.

        Returns:
            The "refunds report".

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
            ValueError: If a payment's refunds exceed its captured amount, or a
                refund is of a payment that didn't settle.
        """
        check_column_types(refunds, _SUMMARY_REFUND_COLUMN_TYPES)
        check_column_types(payment_paths, _SUMMARY_PAYMENT_COLUMN_TYPES)
        payment_totals = payment_paths.agg(
            F.count("settlement_date").alias("settled"),
            F.countDistinct(self._calendar.get_eastern_date(F.col("event_ts"))).alias(
                "days"
            ),
        ).collect()[0]
        is_ordinary = F.col("reason") != ALERT_REFUND_REASON
        refund_totals = _count_refunded_payments(
            refunds.groupBy("payment_id")
            .agg(
                F.count(F.lit(1)).alias("refund_count"),
                F.sum("refund_amount").alias("refunded_amount"),
                F.count(F.when(is_ordinary, True)).alias("ordinary_count"),
                F.sum(F.when(is_ordinary, F.col("refund_amount"))).alias(
                    "ordinary_amount"
                ),
            )
            .join(
                payment_paths.select(
                    "payment_id", "path", "captured_amount", "settlement_date"
                ),
                "payment_id",
                "left",
            )
        )
        check_count_matches(
            build_exact_count_check(
                "payments refunded beyond their captured amount",
                int(refund_totals["beyond_captured"]),
                0,
            ),
            "refunds table",
            "a payment's refunds must never exceed its captured amount (SRC-4.4)",
        )
        check_count_matches(
            build_exact_count_check(
                "refunds of unsettled payments", int(refund_totals["unsettled"]), 0
            ),
            "refunds table",
            "only settled payments are refunded (SRC-4.2)",
        )
        settled_count = int(payment_totals["settled"])
        day_count = int(payment_totals["days"])
        refunds_per_day = int(refund_totals["refunds"]) / day_count if day_count else 0.0
        spec_per_day = self._scenario.scale * FULL_SCALE_DAILY_REFUNDS
        return CountReport(
            title="refunds report",
            info_lines=(
                f"refunds per day: {refunds_per_day:,.1f} over {day_count} days "
                f"(the spec's {spec_per_day:,.1f} a day at this scale, "
                "alert refunds included)",
            ),
            count_checks=(
                build_share_count_check(
                    "refunded payments",
                    int(refund_totals["refunded"]),
                    settled_count,
                    REFUND_SHARE,
                ),
                build_share_count_check(
                    "partial refunds",
                    int(refund_totals["partial"]),
                    settled_count,
                    REFUND_SHARE * PARTIAL_REFUND_SHARE,
                ),
                build_share_count_check(
                    "second refunds",
                    int(refund_totals["second"]),
                    settled_count,
                    REFUND_SHARE * PARTIAL_REFUND_SHARE * SECOND_REFUND_SHARE,
                ),
            ),
        )

    def _select_refunded_payments(self, payment_paths: DataFrame) -> DataFrame:
        """Keep `REFUND_SHARE` of the settled payments (SRC-4.2, SRC-4.3).

        Args:
            payment_paths: The payments with their paths.

        Returns:
            The refunded payments, with `is_partial` and `has_second_refund`.
        """
        is_partial = (
            self._random_values.draw_uniform("payment_id", "refund_partial")
            < PARTIAL_REFUND_SHARE
        )
        has_second_refund = is_partial & (
            self._random_values.draw_uniform("payment_id", "second_refund")
            < SECOND_REFUND_SHARE
        )
        return (
            payment_paths.filter(is_settled_payment())
            .filter(
                self._random_values.draw_uniform("payment_id", "refund") < REFUND_SHARE
            )
            .select(
                "payment_id",
                "merchant_id",
                "captured_amount",
                "settlement_date",
                SEQUENCE_NUMBER_COLUMN,
                is_partial.alias("is_partial"),
                has_second_refund.alias("has_second_refund"),
            )
        )

    def _add_first_refund(self, refunded_payments: DataFrame) -> DataFrame:
        """Add each payment's first refund: when and for how much (SRC-4.3).

        It comes 1 to 30 days after the settlement date, at any second of that
        Eastern day (decision C). A full refund gives back the captured amount;
        a partial one 10% to 90% of it (decision A).

        Args:
            refunded_payments: The refunded payments.

        Returns:
            `refunded_payments` with `first_refund_ts` and `first_refund_amount`.
        """
        refund_ts = self._draw_refund_ts(F.col("settlement_date"), "first_refund")
        partial_amount = _take_share(
            F.col("captured_amount"),
            self._random_values.draw_uniform(
                "payment_id",
                "first_refund_share",
                LOWEST_PARTIAL_SHARE,
                HIGHEST_PARTIAL_SHARE,
            ),
        )
        refund_amount = F.when(F.col("is_partial"), partial_amount).otherwise(
            F.col("captured_amount")
        )
        return refunded_payments.withColumn("first_refund_ts", refund_ts).withColumn(
            "first_refund_amount", refund_amount
        )

    def _select_first_refunds(self, refunded_payments: DataFrame) -> DataFrame:
        """Turn each refunded payment into its first refund's row.

        Args:
            refunded_payments: The refunded payments, with their first refund.

        Returns:
            One row per first refund, with the refund columns built so far.
        """
        return refunded_payments.select(
            "payment_id",
            "merchant_id",
            SEQUENCE_NUMBER_COLUMN,
            F.lit(FIRST_REFUND_SLOT).alias(_REFUND_SLOT_COLUMN),
            F.col("first_refund_ts").alias("refund_ts"),
            F.col("first_refund_amount").alias("refund_amount"),
        )

    def _build_second_refunds(self, refunded_payments: DataFrame) -> DataFrame:
        """Build the second refunds, 1 to 30 days after the first (SRC-4.4).

        A second refund gives back 10% to 100% of what the first left, so the
        two never exceed the captured amount (decision A).

        Args:
            refunded_payments: The refunded payments, with their first refund.

        Returns:
            One row per second refund, with the same columns as
            `_select_first_refunds` returns.
        """
        first_refund_date = self._calendar.get_eastern_date(F.col("first_refund_ts"))
        amount_left = (F.col("captured_amount") - F.col("first_refund_amount")).cast(
            _MONEY_TYPE
        )
        refund_amount = F.least(
            _take_share(
                amount_left,
                self._random_values.draw_uniform(
                    "payment_id",
                    "second_refund_share",
                    LOWEST_SECOND_SHARE,
                    HIGHEST_SECOND_SHARE,
                ),
            ),
            amount_left,
        )
        return refunded_payments.filter(F.col("has_second_refund")).select(
            "payment_id",
            "merchant_id",
            SEQUENCE_NUMBER_COLUMN,
            F.lit(SECOND_REFUND_SLOT).alias(_REFUND_SLOT_COLUMN),
            self._draw_refund_ts(first_refund_date, "second_refund").alias("refund_ts"),
            refund_amount.alias("refund_amount"),
        )

    def _draw_refund_ts(self, start_date: Column, salt: str) -> Column:
        """Draw a refund's time: 1 to 30 days after a date, any second of the day.

        Args:
            start_date: Column of the Eastern dates the delay counts from.
            salt: The refund's label, such as `first_refund`, so each refund of
                a payment gets its own draws.

        Returns:
            A `timestamp` column expression, in UTC.
        """
        delay_days = self._random_values.draw_integer(
            "payment_id",
            f"{salt}_delay",
            LOWEST_REFUND_DELAY_DAYS,
            HIGHEST_REFUND_DELAY_DAYS,
        )
        seconds_after_midnight = self._random_values.draw_integer(
            "payment_id", f"{salt}_time", 0, SECONDS_PER_DAY - 1
        )
        return self._calendar.build_utc_timestamp(
            F.date_add(start_date, delay_days.cast("int")), seconds_after_midnight
        )

    def _add_refund_id(self, refunds: DataFrame) -> DataFrame:
        """Add the refund ID, from its payment's sequence number and its slot.

        Args:
            refunds: The refunds, with `sequence_number` and `refund_slot`.

        Returns:
            `refunds` with `refund_id` (SRC-C.12, decision D).
        """
        return refunds.withColumn(
            "refund_id",
            build_refund_id(
                self._id_factory,
                F.col(SEQUENCE_NUMBER_COLUMN),
                F.col(_REFUND_SLOT_COLUMN),
            ),
        )

    def _add_reason(self, refunds: DataFrame) -> DataFrame:
        """Add the merchant's reason, one of four equally likely (SRC-4.1, decision B).

        Args:
            refunds: The refunds, with `refund_id`.

        Returns:
            `refunds` with `reason`.
        """
        return refunds.withColumn(
            "reason",
            self._random_values.choose_weighted(
                "refund_id", "refund_reason", REASON_WEIGHTS
            ),
        )

    def _add_settlement(self, refunds: DataFrame) -> DataFrame:
        """Add the refund's batch and settlement date, from `add_refund_settlement`.

        Args:
            refunds: The refunds, with `refund_ts` and `merchant_id`.

        Returns:
            `refunds` with `batch_date`, `batch_id` and `settlement_date`.
        """
        return add_refund_settlement(
            refunds, self._calendar, self._random_values, self._id_factory
        )


def add_refund_settlement(
    refunds: DataFrame,
    calendar: BusinessCalendar,
    random_values: RandomValueGenerator,
    id_factory: IdFactory,
) -> DataFrame:
    """Add the batch a refund joins and the day it settles (SRC-5.5).

    The refund joins its merchant's batch of the day it's issued, and settles
    with it, on the same day as that batch's sales (task 19, decision E).
    Ordinary and alert refunds both use it.

    Args:
        refunds: The refunds, with `refund_ts` and `merchant_id`.
        calendar: The calendar, for Eastern dates and business days.
        random_values: The run's random values.
        id_factory: The factory that builds batch IDs.

    Returns:
        `refunds` with the hidden `batch_date`, then `batch_id` and
        `settlement_date`.
    """
    return (
        refunds.withColumn(
            _BATCH_DATE_COLUMN, get_batch_date(calendar, F.col("refund_ts"))
        )
        .withColumn(
            "batch_id",
            id_factory.build_batch_id(F.col(_BATCH_DATE_COLUMN), F.col("merchant_id")),
        )
        .withColumn(
            "settlement_date",
            draw_settlement_date(
                random_values, calendar, "batch_id", F.col(_BATCH_DATE_COLUMN)
            ),
        )
    )


def build_refund_id(
    id_factory: IdFactory, payment_sequence_number: Column, refund_slot: Column
) -> Column:
    """Build a refund's ID, such as `ref_9M4T6B2H8D` (SRC-C.12, decision D).

    The refund's sequence number is its payment's times `REFUND_SLOT_COUNT`,
    plus its slot, so two refunds never get the same ID, and alert refunds
    (task 20) add theirs without renumbering the ordinary ones.

    Args:
        id_factory: The factory that builds coded IDs.
        payment_sequence_number: Column of the payments' sequence numbers.
        refund_slot: Column of the refunds' slots, such as `FIRST_REFUND_SLOT`.

    Returns:
        A `string` column expression.
    """
    refund_sequence_number = (
        payment_sequence_number * F.lit(REFUND_SLOT_COUNT) + refund_slot
    )
    return id_factory.build_coded_id(CodedPrefix.REFUND, refund_sequence_number)


def _take_share(amount: Column, share: Column) -> Column:
    """Take a share of an amount, rounded half up to the cent, at least a cent.

    Args:
        amount: A `decimal(18,2)` column expression.
        share: A `double` column expression, from 0 to 1.

    Returns:
        A `decimal(18,2)` column expression.
    """
    share_amount = F.round(amount * F.round(share, 6).cast(_SHARE_TYPE), 2)
    return F.greatest(share_amount, F.lit(SMALLEST_REFUND_AMOUNT)).cast(_MONEY_TYPE)


def _count_refunded_payments(refund_totals: DataFrame) -> Row:
    """Count the refunded payments, and those breaking a rule.

    Args:
        refund_totals: One row per refunded payment, with `refund_count` and
            `refunded_amount` over all its refunds, `ordinary_count` and
            `ordinary_amount` over its ordinary ones, and its payment's `path`,
            `captured_amount` and `settlement_date`, null when the payment
            isn't in the table.

    Returns:
        One row with `refunds`, `refunded`, `partial`, `second`,
        `beyond_captured` and `unsettled`.
    """
    is_settled = (
        F.coalesce(is_settled_payment(), F.lit(False))
        & F.col("captured_amount").isNotNull()
    )
    has_ordinary = F.col("ordinary_count") > 0
    has_second = F.col("ordinary_count") > 1
    is_partial = has_second | (
        has_ordinary & (F.col("ordinary_amount") < F.col("captured_amount"))
    )
    return refund_totals.agg(
        F.coalesce(F.sum("refund_count"), F.lit(0)).alias("refunds"),
        F.count(F.when(has_ordinary, True)).alias("refunded"),
        F.count(F.when(is_partial, True)).alias("partial"),
        F.count(F.when(has_second, True)).alias("second"),
        F.count(F.when(F.col("refunded_amount") > F.col("captured_amount"), True)).alias(
            "beyond_captured"
        ),
        F.coalesce(F.sum(F.when(~is_settled, F.col("refund_count"))), F.lit(0)).alias(
            "unsettled"
        ),
    ).collect()[0]
