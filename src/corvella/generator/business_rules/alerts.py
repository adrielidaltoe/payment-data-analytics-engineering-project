"""The early alerts on settled sales and the refunds they trigger (SRC-7.2 to SRC-7.4).

`AlertBuilder` picks, among the settled payments of one sale month without an
ordinary refund, those whose cardholder's bank sends an early alert, and
builds one row per alert: when it arrives, whether the merchant refunds it or
it expires, and, for most expired ones, the day a chargeback is opened. It
also builds the refunds of the refunded alerts, in the refunds table's format
(SRC-4.5). The alert events and their files come in task 21; the chargebacks
in task 23.
"""

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    is_settled_payment,
)
from corvella.generator.business_rules.refunds import (
    ALERT_REFUND_REASON,
    ALERT_REFUND_SLOT,
    REFUND_COLUMN_TYPES,
    add_refund_settlement,
    build_refund_id,
)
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

ALERT_SHARE = 0.0009
"""Share of settled sales without an ordinary refund that get an alert: about
4 a day at 1% scale (SRC-7.2, decision A)."""

REFUNDED_SHARE = 0.60
"""Share of alerts the merchant refunds (SRC-7.3); the others expire (SRC-7.4)."""

CHARGEBACK_SHARE = 0.80
"""Share of expired alerts that become a chargeback (SRC-7.4)."""

LOWEST_ALERT_AGE_DAYS = 1
"""The youngest sale an alert is on, in Eastern days (SRC-7.2)."""

HIGHEST_ALERT_AGE_DAYS = 60
"""The oldest sale an alert is on, in Eastern days (SRC-7.2)."""

ALERT_BATCH_HOURS = (2, 8, 14, 20)
"""The UTC hours of the network's alert batches, every day (SRC-F.1). The
early alerts source passes them to `NetworkBatchFiles` (decision D)."""

LOWEST_REFUND_DELAY_SECONDS = 24 * 60 * 60
"""The soonest a merchant refunds an alert after it arrives (SRC-7.3)."""

HIGHEST_REFUND_DELAY_SECONDS = 72 * 60 * 60
"""The latest a merchant refunds an alert after it arrives (SRC-7.3)."""

EXPIRY_SECONDS = 72 * 60 * 60
"""How long after it arrives an alert not refunded expires (SRC-7.4)."""

LOWEST_CHARGEBACK_DELAY_DAYS = 3
"""The fewest days from an alert's expiry to its chargeback (SRC-7.4)."""

HIGHEST_CHARGEBACK_DELAY_DAYS = 20
"""The most days from an alert's expiry to its chargeback (SRC-7.4)."""

REFUNDED_OUTCOME = "refunded"
"""The `outcome` of an alert the merchant refunds."""

EXPIRED_OUTCOME = "expired"
"""The `outcome` of an alert that expires."""

FULL_SCALE_DAILY_ALERTS = 400
"""Alerts a day on the whole portfolio: the Volumes table's 4 at 1%."""

ALERT_COLUMN_TYPES: dict[str, DataType] = {
    "alert_id": StringType(),
    "payment_id": StringType(),
    "merchant_id": StringType(),
    "acquirer_reference": StringType(),
    "network": StringType(),
    "amount": DecimalType(18, 2),
    "received_ts": TimestampType(),
    "outcome": StringType(),
    "refund_ts": TimestampType(),
    "refunded_ts": TimestampType(),
    "expired_ts": TimestampType(),
    "chargeback_date": DateType(),
    SEQUENCE_NUMBER_COLUMN: LongType(),
}
"""The columns of the alerts table, in order, one row per alert; the hidden
`sequence_number`, the payment's, last."""

_BATCH_INTERVAL_SECONDS = (ALERT_BATCH_HOURS[1] - ALERT_BATCH_HOURS[0]) * 60 * 60
"""Time between two alert batches: 6 hours, as `ALERT_BATCH_HOURS` are evenly
spaced."""

_FIRST_BATCH_SECONDS = ALERT_BATCH_HOURS[0] * 60 * 60
"""The first batch of a UTC day, in seconds after midnight UTC."""

_FIRST_EASTERN_DAY_BATCH_SECONDS = ALERT_BATCH_HOURS[1] * 60 * 60
"""The first batch of a US Eastern day: 08:00 UTC, which is 03:00 or 04:00
Eastern. The day's four batches follow every 6 hours, the last at 02:00 UTC
the next day, 21:00 or 22:00 Eastern."""

_PAYMENT_INPUT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "merchant_id",
        "event_ts",
        "card_brand",
        "path",
        "captured_amount",
        "settlement_date",
        "acquirer_reference",
        SEQUENCE_NUMBER_COLUMN,
    )
}
"""The payments columns the alert step reads, with their types."""

_REFUND_INPUT_COLUMN_TYPES = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "reason")
}
"""The refunds columns the alert step reads, with their types."""

_ALERT_REFUND_INPUT_COLUMN_TYPES = {
    column_name: ALERT_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "merchant_id",
        "amount",
        "outcome",
        "refund_ts",
        SEQUENCE_NUMBER_COLUMN,
    )
}
"""The alerts columns `build_alert_refunds` reads, with their types."""

_SUMMARY_ALERT_COLUMN_TYPES = {
    column_name: ALERT_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "outcome", "chargeback_date")
}
"""The alerts columns the alerts report reads, with their types."""

_SUMMARY_PAYMENT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "event_ts", "path", "settlement_date")
}
"""The payments columns the alerts report reads, with their types."""


class AlertBuilder:
    """Builds the early alerts of one sale month, and their refunds.

    Example:
        alert_builder = AlertBuilder(scenario, calendar)
        alerts = alert_builder.build_alerts(payment_paths, refunds)
        alert_refunds = alert_builder.build_alert_refunds(alerts)
        alert_builder.summarize_alerts(alerts, payment_paths, refunds).write_to_log(
            logger
        )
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

    def build_alerts(self, payment_paths: DataFrame, refunds: DataFrame) -> DataFrame:
        """Build one row per alert (SRC-7.2 to SRC-7.4).

        Args:
            payment_paths: The table `build_payment_paths` returned, one sale
                month.
            refunds: The refunds of the same month, such as the table
                `RefundBuilder.build_refunds` returned. Only their ordinary
                refunds are read: a payment with one gets no alert (decision B).

        Returns:
            The columns of `ALERT_COLUMN_TYPES`, in order. Spark computes
            nothing yet.

        Raises:
            KeyError: If a column the step reads is missing.
            TypeError: If one of those columns has another type.

        The job stops on an alerted payment that settles more than 59 days
        after its sale, which leaves no day for its alert.
        """
        check_column_types(payment_paths, _PAYMENT_INPUT_COLUMN_TYPES)
        check_column_types(refunds, _REFUND_INPUT_COLUMN_TYPES)
        return (
            self._select_alerted_payments(payment_paths, refunds)
            .transform(self._add_received_ts)
            .transform(self._add_refund)
            .transform(self._add_expiry)
            .transform(self._add_alert_details)
            .select(*ALERT_COLUMN_TYPES)
        )

    def build_alert_refunds(self, alerts: DataFrame) -> DataFrame:
        """Build the refund of each refunded alert (SRC-4.5, SRC-5.5).

        It gives back the alert's amount, with `reason = dispute_alert`, and
        settles with its merchant's batch, as an ordinary refund does.

        Args:
            alerts: The table `build_alerts` returned.

        Returns:
            The columns of `REFUND_COLUMN_TYPES`, in order, one row per
            refunded alert, ready to join with the ordinary refunds.

        Raises:
            KeyError: If a column the step reads is missing.
            TypeError: If one of those columns has another type.
        """
        check_column_types(alerts, _ALERT_REFUND_INPUT_COLUMN_TYPES)
        alert_refunds = alerts.filter(F.col("outcome") == REFUNDED_OUTCOME).select(
            build_refund_id(
                self._id_factory,
                F.col(SEQUENCE_NUMBER_COLUMN),
                F.lit(ALERT_REFUND_SLOT),
            ).alias("refund_id"),
            "payment_id",
            "merchant_id",
            "refund_ts",
            F.col("amount").alias("refund_amount"),
            F.lit(ALERT_REFUND_REASON).alias("reason"),
        )
        return add_refund_settlement(
            alert_refunds, self._calendar, self._random_values, self._id_factory
        ).select(*REFUND_COLUMN_TYPES)

    def summarize_alerts(
        self, alerts: DataFrame, payment_paths: DataFrame, refunds: DataFrame
    ) -> CountReport:
        """Count the alerts, and stop the run on an alert that breaks a rule.

        An alert must be on a settled payment (SRC-4.2) without an ordinary
        refund (decision B): those can only fail through a bug, so they raise.
        The counts are random and only flagged. It runs two Spark jobs: call
        it on saved or cached tables.

        Args:
            alerts: A table with `payment_id`, `outcome` and `chargeback_date`,
                such as the one `build_alerts` returned.
            payment_paths: The table `build_payment_paths` returned, for the
                eligible payments and the sale days.
            refunds: The refunds of the same month, with `payment_id` and
                `reason`; alert refunds may be included.

        Returns:
            The "alerts report".

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
            ValueError: If an alert is on a payment that didn't settle, or on
                one with an ordinary refund.
        """
        check_column_types(alerts, _SUMMARY_ALERT_COLUMN_TYPES)
        check_column_types(payment_paths, _SUMMARY_PAYMENT_COLUMN_TYPES)
        check_column_types(refunds, _REFUND_INPUT_COLUMN_TYPES)
        refunded_payments = _select_ordinary_refunded_payments(refunds)
        payment_totals = (
            payment_paths.join(
                refunded_payments.withColumn("has_refund", F.lit(True)),
                "payment_id",
                "left",
            )
            .agg(
                F.count(
                    F.when(is_settled_payment() & F.col("has_refund").isNull(), True)
                ).alias("eligible"),
                F.countDistinct(self._calendar.get_eastern_date(F.col("event_ts"))).alias(
                    "days"
                ),
            )
            .collect()[0]
        )
        alert_totals = (
            alerts.join(
                payment_paths.select("payment_id", "path", "settlement_date"),
                "payment_id",
                "left",
            )
            .join(
                refunded_payments.withColumn("has_refund", F.lit(True)),
                "payment_id",
                "left",
            )
            .agg(
                F.count(F.lit(1)).alias("alerts"),
                F.count(F.when(F.col("outcome") == REFUNDED_OUTCOME, True)).alias(
                    "refunded"
                ),
                F.count(F.when(F.col("outcome") == EXPIRED_OUTCOME, True)).alias(
                    "expired"
                ),
                F.count("chargeback_date").alias("chargebacks"),
                F.count(
                    F.when(~F.coalesce(is_settled_payment(), F.lit(False)), True)
                ).alias("unsettled"),
                F.count("has_refund").alias("on_refunded"),
            )
            .collect()[0]
        )
        check_count_matches(
            build_exact_count_check(
                "alerts on unsettled payments", int(alert_totals["unsettled"]), 0
            ),
            "alerts table",
            "an alert is only on a settled sale, the only one the network knows "
            "(SRC-4.2)",
        )
        check_count_matches(
            build_exact_count_check(
                "alerts on refunded payments", int(alert_totals["on_refunded"]), 0
            ),
            "alerts table",
            "a payment with an ordinary refund gets no alert (decision B)",
        )
        alert_count = int(alert_totals["alerts"])
        day_count = int(payment_totals["days"])
        alerts_per_day = alert_count / day_count if day_count else 0.0
        spec_per_day = self._scenario.scale * FULL_SCALE_DAILY_ALERTS
        return CountReport(
            title="alerts report",
            info_lines=(
                f"alerts per day: {alerts_per_day:,.1f} over {day_count} days "
                f"(the spec's {spec_per_day:,.1f} a day at this scale)",
            ),
            count_checks=(
                build_share_count_check(
                    "alerts", alert_count, int(payment_totals["eligible"]), ALERT_SHARE
                ),
                build_share_count_check(
                    "refunded alerts",
                    int(alert_totals["refunded"]),
                    alert_count,
                    REFUNDED_SHARE,
                ),
                build_share_count_check(
                    "chargebacks after expired alerts",
                    int(alert_totals["chargebacks"]),
                    int(alert_totals["expired"]),
                    CHARGEBACK_SHARE,
                ),
            ),
        )

    def _select_alerted_payments(
        self, payment_paths: DataFrame, refunds: DataFrame
    ) -> DataFrame:
        """Keep `ALERT_SHARE` of the settled payments without an ordinary refund.

        Args:
            payment_paths: The payments with their paths.
            refunds: The refunds, with `payment_id` and `reason`.

        Returns:
            The alerted payments (SRC-7.2, decisions A and B).
        """
        return (
            payment_paths.filter(is_settled_payment())
            .join(_select_ordinary_refunded_payments(refunds), "payment_id", "left_anti")
            .filter(self._random_values.draw_uniform("payment_id", "alert") < ALERT_SHARE)
        )

    def _add_received_ts(self, payments: DataFrame) -> DataFrame:
        """Add the batch the alert arrives in (SRC-7.2, decisions C and D).

        The alert's Eastern day is 1 to 60 days after the sale's, drawn evenly
        from the days after the settlement date; its time is one of that day's
        four batches, each equally likely.

        Args:
            payments: The alerted payments.

        Returns:
            `payments` with `received_ts`.

        The job stops on a payment settled more than 59 days after its sale.
        """
        sale_date = self._calendar.get_eastern_date(F.col("event_ts"))
        earliest_age = F.greatest(
            F.datediff(F.col("settlement_date"), sale_date) + 1,
            F.lit(LOWEST_ALERT_AGE_DAYS),
        )
        age_count = F.lit(HIGHEST_ALERT_AGE_DAYS) - earliest_age + 1
        age_days = earliest_age + F.floor(
            self._random_values.draw_uniform("payment_id", "alert_age") * age_count
        )
        alert_date = F.date_add(sale_date, age_days.cast("int"))
        batch_number = self._random_values.draw_integer(
            "payment_id", "alert_batch", 0, len(ALERT_BATCH_HOURS) - 1
        )
        received_seconds = (
            F.unix_date(alert_date).cast("bigint") * SECONDS_PER_DAY
            + _FIRST_EASTERN_DAY_BATCH_SECONDS
            + batch_number * _BATCH_INTERVAL_SECONDS
        )
        no_day_message = F.concat(
            F.lit("payment "),
            F.col("payment_id"),
            F.lit(" settled on "),
            F.col("settlement_date").cast("string"),
            F.lit(f", too late for an alert within {HIGHEST_ALERT_AGE_DAYS} days"),
        )
        received_ts = F.when(age_count < 1, F.raise_error(no_day_message)).otherwise(
            F.timestamp_seconds(received_seconds)
        )
        return payments.withColumn("received_ts", received_ts)

    def _add_refund(self, alerts: DataFrame) -> DataFrame:
        """Add the outcome, and the refunded alerts' refund (SRC-7.3).

        The merchant refunds `REFUNDED_SHARE` of the alerts 24 to 72 hours
        after they arrive, at any second; the network's `alert_refunded`
        comes in the first batch at or after the refund.

        Args:
            alerts: The alerts, with `received_ts`.

        Returns:
            `alerts` with `outcome`, `refund_ts` and `refunded_ts`, the last two
            null when expired.
        """
        is_refunded = (
            self._random_values.draw_uniform("payment_id", "alert_outcome")
            < REFUNDED_SHARE
        )
        delay_seconds = self._random_values.draw_integer(
            "payment_id",
            "alert_refund_delay",
            LOWEST_REFUND_DELAY_SECONDS,
            HIGHEST_REFUND_DELAY_SECONDS,
        )
        refund_ts = F.timestamp_seconds(
            F.unix_seconds(F.col("received_ts")) + delay_seconds
        )
        return (
            alerts.withColumn(
                "outcome",
                F.when(is_refunded, F.lit(REFUNDED_OUTCOME)).otherwise(
                    F.lit(EXPIRED_OUTCOME)
                ),
            )
            .withColumn("refund_ts", F.when(is_refunded, refund_ts))
            .withColumn("refunded_ts", _get_next_alert_batch_ts(F.col("refund_ts")))
        )

    def _add_expiry(self, alerts: DataFrame) -> DataFrame:
        """Add the expired alerts' expiry and chargeback day (SRC-7.4, decision F).

        An alert not refunded expires 72 hours after it arrives, itself a batch
        time. `CHARGEBACK_SHARE` of the expired alerts become a chargeback,
        opened 3 to 20 days after the expiry's Eastern date.

        Args:
            alerts: The alerts, with `received_ts` and `outcome`.

        Returns:
            `alerts` with `expired_ts` and `chargeback_date`, null when refunded
            or, for the date, when no chargeback follows.
        """
        is_expired = F.col("outcome") == EXPIRED_OUTCOME
        expired_ts = F.timestamp_seconds(
            F.unix_seconds(F.col("received_ts")) + EXPIRY_SECONDS
        )
        has_chargeback = is_expired & (
            self._random_values.draw_uniform("payment_id", "alert_chargeback")
            < CHARGEBACK_SHARE
        )
        delay_days = self._random_values.draw_integer(
            "payment_id",
            "alert_chargeback_delay",
            LOWEST_CHARGEBACK_DELAY_DAYS,
            HIGHEST_CHARGEBACK_DELAY_DAYS,
        )
        chargeback_date = F.date_add(
            self._calendar.get_eastern_date(F.col("expired_ts")), delay_days.cast("int")
        )
        return alerts.withColumn("expired_ts", F.when(is_expired, expired_ts)).withColumn(
            "chargeback_date", F.when(has_chargeback, chargeback_date)
        )

    def _add_alert_details(self, alerts: DataFrame) -> DataFrame:
        """Add the alert ID, the network and the amount (SRC-7.1, SRC-C.12).

        A payment has at most one alert, so the ID comes from its sequence
        number. The network is the card's brand, and the amount the captured
        amount (decision E).

        Args:
            alerts: The alerts, with `sequence_number`, `card_brand` and
                `captured_amount`.

        Returns:
            `alerts` with `alert_id`, `network` and `amount`.
        """
        return (
            alerts.withColumn(
                "alert_id",
                self._id_factory.build_coded_id(
                    CodedPrefix.ALERT, F.col(SEQUENCE_NUMBER_COLUMN)
                ),
            )
            .withColumn("network", F.col("card_brand"))
            .withColumn("amount", F.col("captured_amount"))
        )


def _get_next_alert_batch_ts(timestamp: Column) -> Column:
    """Get the first alert batch at or after a timestamp (SRC-F.1).

    The batches come every 6 hours from 02:00 UTC, so this rounds the time up
    to the next of them. The early alerts source in task 21 gets the same
    times from `NetworkBatchFiles` with `ALERT_BATCH_HOURS`, and a test checks
    that the two agree. It isn't reused here: `NetworkBatchFiles` is a delivery
    class, built for one source with its scenario and file name, and the
    business rules don't depend on delivery (review finding 3).

    Args:
        timestamp: Column of UTC timestamps; a null gives null.

    Returns:
        A `timestamp` column expression.
    """
    seconds_after_first_batch = F.unix_seconds(timestamp) - _FIRST_BATCH_SECONDS
    batch_count = F.ceil(seconds_after_first_batch / F.lit(_BATCH_INTERVAL_SECONDS))
    return F.timestamp_seconds(
        batch_count * _BATCH_INTERVAL_SECONDS + _FIRST_BATCH_SECONDS
    )


def _select_ordinary_refunded_payments(refunds: DataFrame) -> DataFrame:
    """List the payments with an ordinary refund, once each.

    Args:
        refunds: The refunds, with `payment_id` and `reason`.

    Returns:
        One `payment_id` column, one row per payment.
    """
    return (
        refunds.filter(F.col("reason") != ALERT_REFUND_REASON)
        .select("payment_id")
        .distinct()
    )
