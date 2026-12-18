"""The disputes of one sale month: which sales, when, for how much and why.

`DisputeBuilder` picks, among the settled sales of one sale month, those whose
cardholder disputes them (SRC-6.4, with `DisputeProbability`), and turns the
expired alerts that task 20 marked as chargebacks into disputes too (SRC-7.4).
For each dispute it decides when the network's `chargeback_opened` notice
arrives (SRC-6.5), the reason category and code (SRC-6.7, SRC-1.8), the
disputed amount (SRC-6.6), the reference the network reports (SRC-T.2) and
the dispute ID (SRC-C.12). What happens next is task 24; the notices, task 26.
"""

from collections.abc import Sequence

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DecimalType,
    LongType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.alerts import ALERT_COLUMN_TYPES
from corvella.generator.business_rules.dispute_probability import (
    DISPUTE_PROBABILITY_COLUMN,
    IS_ELIGIBLE_COLUMN,
    DisputeProbability,
    look_up_value,
)
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    is_settled_payment,
)
from corvella.generator.business_rules.payments import RISK_SCORE_MEAN
from corvella.generator.business_rules.refunds import REFUND_COLUMN_TYPES, take_share
from corvella.generator.core.calendar import SECONDS_PER_DAY, BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_random_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import (
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.reference.seed_reader import REASON_CATEGORIES, ReasonCode
from corvella.generator.scenario import GenerationScenario

DISPUTE_BATCH_HOURS = (14, 16, 18, 20)
"""The UTC hours of the network's dispute batches, on business days (SRC-F.1).
The notifications source in task 26 passes them to `NetworkBatchFiles`."""

FIRST_BAND_LAST_DAY = 30
"""The last day of the first delay band, after the sale (SRC-6.5)."""

SECOND_BAND_LAST_DAY = 60
"""The last day of the second delay band; the third runs to the dispute window."""

DELAY_BAND_SHARES = {"first": 60, "second": 25, "third": 15}
"""Share of disputes in each delay band, in percent: 1 to 30 days, 31 to 60,
61 to the window's 120 (SRC-6.5)."""

WITHIN_FIRST_BAND_SHARE = 0.60
"""Share of sale disputes received within `FIRST_BAND_LAST_DAY` days (SRC-6.5)."""

WITHIN_SECOND_BAND_SHARE = 0.85
"""Share of sale disputes received within `SECOND_BAND_LAST_DAY` days (SRC-6.5)."""

CATEGORY_SHARES_BY_SEGMENT = {
    "ecommerce": {
        "fraud": 45,
        "merchandise_not_received": 30,
        "not_as_described": 15,
        "subscription_cancelled": 5,
        "processing_error": 5,
    },
    "subscriptions": {
        "fraud": 20,
        "merchandise_not_received": 5,
        "not_as_described": 5,
        "subscription_cancelled": 60,
        "processing_error": 10,
    },
    "restaurants": {
        "fraud": 35,
        "merchandise_not_received": 5,
        "not_as_described": 10,
        "subscription_cancelled": 0,
        "processing_error": 50,
    },
    "retail": {
        "fraud": 35,
        "merchandise_not_received": 10,
        "not_as_described": 15,
        "subscription_cancelled": 0,
        "processing_error": 40,
    },
}
"""Each segment's reason category shares, in percent, before the risk score
moves the fraud share (SRC-6.7, decision D1)."""

FRAUD_CATEGORY = "fraud"
"""The category whose weight grows with the risk score (SRC-1.8, decision E1)."""

PARTIAL_CHANCE_BY_CATEGORY = {
    "fraud": 0.035,
    "merchandise_not_received": 0.035,
    "not_as_described": 0.035,
    "subscription_cancelled": 0.035,
    "processing_error": 0.35,
}
"""Each category's chance that a sale dispute is for part of the amount: about
8% overall, mostly `processing_error` (SRC-6.6, decision D1)."""

LOWEST_PARTIAL_SHARE = 0.10
"""The smallest share of the captured amount a partial dispute is for."""

HIGHEST_PARTIAL_SHARE = 0.90
"""The largest share of the captured amount a partial dispute is for."""

UNMATCHED_REFERENCE_SHARE = 0.003
"""Share of disputes whose reference matches no settlement line (SRC-T.2)."""

SALE_ORIGIN = "sale"
"""The `origin` of a dispute drawn by the probability."""

ALERT_ORIGIN = "alert"
"""The `origin` of a chargeback after an expired alert."""

DISPUTE_COLUMN_TYPES: dict[str, DataType] = {
    "dispute_id": StringType(),
    "payment_id": StringType(),
    "merchant_id": StringType(),
    "acquirer_reference": StringType(),
    "network": StringType(),
    "captured_amount": DecimalType(18, 2),
    "dispute_amount": DecimalType(18, 2),
    "reason_category": StringType(),
    "reason_code": StringType(),
    "received_ts": TimestampType(),
    "origin": StringType(),
    "is_unmatched_reference": BooleanType(),
    SEQUENCE_NUMBER_COLUMN: LongType(),
}
"""The columns of the disputes table, in order, one row per dispute; the hidden
`is_unmatched_reference` and `sequence_number`, the payment's, last."""

_PAYMENT_INPUT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "merchant_id",
        "event_ts",
        "card_brand",
        "risk_score",
        "segment",
        "path",
        "captured_amount",
        "settlement_date",
        "acquirer_reference",
        SEQUENCE_NUMBER_COLUMN,
    )
}
"""The payments columns the disputes step reads, with their types."""

_REFUND_INPUT_COLUMN_TYPES = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "refund_amount")
}
"""The refunds columns the disputes step reads, with their types."""

_ALERT_INPUT_COLUMN_TYPES = {
    column_name: ALERT_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "amount", "chargeback_date")
}
"""The alerts columns the disputes step reads, with their types."""

_SUMMARY_DISPUTE_COLUMN_TYPES = {
    column_name: DISPUTE_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "captured_amount",
        "dispute_amount",
        "reason_category",
        "received_ts",
        "origin",
        "is_unmatched_reference",
    )
}
"""The disputes columns the disputes report reads, with their types."""

_SUMMARY_PAYMENT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "event_ts", "risk_score", "path", "settlement_date")
}
"""The payments columns the disputes report reads, with their types."""

_FULL_AMOUNT_COLUMN = "full_amount"
"""Temporary column of a dispute's full amount: the sale's, or the alert's."""

_DISPUTE_BASE_COLUMNS = (
    "payment_id",
    "merchant_id",
    "acquirer_reference",
    "card_brand",
    "captured_amount",
    _FULL_AMOUNT_COLUMN,
    "segment",
    "risk_score",
    "settlement_date",
    SEQUENCE_NUMBER_COLUMN,
    "received_ts",
    "origin",
)
"""The columns both kinds of dispute carry into the shared steps."""


class DisputeBuilder:
    """Builds the disputes of one sale month.

    Example:
        reason_codes = seed_reader.get_reason_codes()
        dispute_builder = DisputeBuilder(scenario, calendar, reason_codes)
        disputes = dispute_builder.build_disputes(
            payment_paths, refunds, alerts, versions, drift_plans
        )
        dispute_builder.summarize_disputes(disputes, payment_paths).write_to_log(logger)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        reason_codes: Sequence[ReasonCode],
    ) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed and the dispute window.
            calendar: The calendar, for Eastern dates and business days.
            reason_codes: The rows of the `reason_codes` seed.

        Raises:
            ValueError: If the dispute window ends within the second delay band.
        """
        if scenario.dispute_window_days <= SECOND_BAND_LAST_DAY:
            raise ValueError(
                f"dispute_window_days must be above {SECOND_BAND_LAST_DAY} for the "
                f"third delay band, got {scenario.dispute_window_days}"
            )
        self._window_days = scenario.dispute_window_days
        self._calendar = calendar
        self._reason_codes = sorted(
            reason_codes,
            key=lambda code: (code.network, code.reason_category, code.reason_code),
        )
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()
        self._dispute_probability = DisputeProbability(scenario, calendar)

    def build_disputes(
        self,
        payment_paths: DataFrame,
        refunds: DataFrame,
        alerts: DataFrame,
        versions: DataFrame,
        drift_plans: DataFrame,
    ) -> DataFrame:
        """Build one row per dispute of a sale month.

        It runs two Spark jobs, the count of the alert chargebacks and the
        month's calibration (see `DisputeProbability`), and keeps their totals
        for `summarize_disputes`.

        Args:
            payment_paths: The table `build_payment_paths` returned, one sale
                month.
            refunds: The refunds of the same month, ordinary and alert refunds.
            alerts: The alerts of the same month, as `AlertBuilder.build_alerts`
                returned them.
            versions: The merchant versions of the whole history.
            drift_plans: The drift plans.

        Returns:
            The columns of `DISPUTE_COLUMN_TYPES`, in order.

        Raises:
            KeyError: If a table lacks a column it reads.
            TypeError: If one of those columns has another type.
            ValueError: As `DisputeProbability.add_dispute_probability`.

        The job stops on a sale without a merchant version at its time, of a
        segment or tier without a weight, or a dispute without a reason code of
        its network and category valid on its received date.
        """
        check_column_types(payment_paths, _PAYMENT_INPUT_COLUMN_TYPES)
        check_column_types(refunds, _REFUND_INPUT_COLUMN_TYPES)
        check_column_types(alerts, _ALERT_INPUT_COLUMN_TYPES)
        alert_chargebacks = alerts.where(F.col("chargeback_date").isNotNull())
        eligible_sales = self._dispute_probability.add_dispute_probability(
            self._flag_eligible_sales(payment_paths, refunds, alerts),
            versions,
            drift_plans,
            alert_chargebacks.count(),
        )
        sale_disputes = self._pick_disputed_sales(eligible_sales).transform(
            self._add_received_ts
        )
        return (
            sale_disputes.select(*_DISPUTE_BASE_COLUMNS)
            .unionByName(
                self._build_alert_chargebacks(alert_chargebacks, payment_paths).select(
                    *_DISPUTE_BASE_COLUMNS
                )
            )
            .transform(self._add_reason)
            .transform(self._add_amount)
            .transform(self._add_network_reference)
            .transform(self._add_dispute_id)
            .select(*DISPUTE_COLUMN_TYPES)
        )

    def summarize_disputes(
        self, disputes: DataFrame, payment_paths: DataFrame
    ) -> CountReport:
        """Count the disputes, and stop the run on a dispute that breaks a rule.

        It reads the totals of the last `build_disputes` call, so call it on
        that call's disputes, saved or cached. A payment has at most one
        dispute, on a settled sale, and the alert chargebacks are exactly the
        alerts with a `chargeback_date`: those can only fail through a bug, so
        they raise. The other counts are random and only flagged. It runs one
        Spark job.

        Args:
            disputes: A table with the disputes columns the report reads, such
                as the one `build_disputes` returned.
            payment_paths: The table `build_payment_paths` returned, for the
                sale times, paths and risk scores.

        Returns:
            The "disputes report".

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
            ValueError: If `build_disputes` hasn't run, a payment has two
                disputes, a dispute is on a sale that didn't settle, or the alert
                chargebacks differ from the alerts with a `chargeback_date`.
        """
        check_column_types(disputes, _SUMMARY_DISPUTE_COLUMN_TYPES)
        check_column_types(payment_paths, _SUMMARY_PAYMENT_COLUMN_TYPES)
        month_totals = self._dispute_probability.get_month_totals()
        is_sale = F.col("origin") == SALE_ORIGIN
        is_fraud = F.col("reason_category") == FRAUD_CATEGORY
        days_after_sale = F.datediff(
            self._calendar.get_eastern_date(F.col("received_ts")),
            self._calendar.get_eastern_date(F.col("event_ts")),
        )
        totals = (
            disputes.join(
                payment_paths.select(*_SUMMARY_PAYMENT_COLUMN_TYPES), "payment_id", "left"
            )
            .agg(
                F.count(F.lit(1)).alias("disputes"),
                F.countDistinct("payment_id").alias("payments"),
                F.count(F.when(is_sale, True)).alias("sale"),
                F.count(F.when(F.col("origin") == ALERT_ORIGIN, True)).alias("alert"),
                F.count(
                    F.when(~F.coalesce(is_settled_payment(), F.lit(False)), True)
                ).alias("unsettled"),
                F.count(
                    F.when(is_sale & (days_after_sale <= FIRST_BAND_LAST_DAY), True)
                ).alias("within_first"),
                F.count(
                    F.when(is_sale & (days_after_sale <= SECOND_BAND_LAST_DAY), True)
                ).alias("within_second"),
                F.count(
                    F.when(F.col("dispute_amount") < F.col("captured_amount"), True)
                ).alias("partial"),
                F.count(
                    F.when(is_sale & (F.col("reason_category") == "processing_error"), 1)
                ).alias("sale_processing_error"),
                F.count(F.when(F.col("is_unmatched_reference"), True)).alias("unmatched"),
                F.avg(F.when(is_fraud, F.col("risk_score"))).alias("fraud_risk"),
                F.avg(F.when(~is_fraud, F.col("risk_score"))).alias("other_risk"),
                *[
                    F.count(F.when(F.col("reason_category") == category, True)).alias(
                        category
                    )
                    for category in REASON_CATEGORIES
                ],
            )
            .collect()[0]
        )
        dispute_count = int(totals["disputes"])
        check_count_matches(
            build_exact_count_check(
                "payments disputed", int(totals["payments"]), dispute_count
            ),
            "disputes table",
            "a payment has at most one dispute (SRC-6.4)",
        )
        check_count_matches(
            build_exact_count_check(
                "disputes on unsettled payments", int(totals["unsettled"]), 0
            ),
            "disputes table",
            "a dispute is only on a settled sale, the only one the network knows "
            "(SRC-6.4)",
        )
        alert_check = build_exact_count_check(
            "alert chargebacks", int(totals["alert"]), month_totals.alert_chargeback_count
        )
        check_count_matches(
            alert_check,
            "disputes table",
            "each alert with a chargeback_date gets one dispute (SRC-7.4)",
        )
        sale_count = int(totals["sale"])
        processing_error_count = int(totals["sale_processing_error"])
        other_count = sale_count - processing_error_count
        processing_error_chance = PARTIAL_CHANCE_BY_CATEGORY["processing_error"]
        other_chance = PARTIAL_CHANCE_BY_CATEGORY[FRAUD_CATEGORY]
        category_counts = ", ".join(
            f"{int(totals[category])} {category}" for category in REASON_CATEGORIES
        )
        return CountReport(
            title="disputes report",
            info_lines=(
                f"disputes: {dispute_count} ({sale_count} sale, {int(totals['alert'])} "
                f"alert); month's scale {month_totals.scale:.6f}",
                f"month's target: {month_totals.target_count:,.1f} disputes over the "
                f"sales of {month_totals.first_sale_date} to "
                f"{month_totals.last_sale_date}",
                f"categories: {category_counts}",
                f"mean risk score: fraud {_format_mean(totals['fraud_risk'])}, "
                f"others {_format_mean(totals['other_risk'])}",
            ),
            count_checks=(
                build_share_count_check(
                    f"received within {FIRST_BAND_LAST_DAY} days",
                    int(totals["within_first"]),
                    sale_count,
                    WITHIN_FIRST_BAND_SHARE,
                ),
                build_share_count_check(
                    f"received within {SECOND_BAND_LAST_DAY} days",
                    int(totals["within_second"]),
                    sale_count,
                    WITHIN_SECOND_BAND_SHARE,
                ),
                build_random_count_check(
                    "partial disputes",
                    int(totals["partial"]),
                    processing_error_count * processing_error_chance
                    + other_count * other_chance,
                    processing_error_count
                    * processing_error_chance
                    * (1 - processing_error_chance)
                    + other_count * other_chance * (1 - other_chance),
                ),
                build_share_count_check(
                    "unmatched references",
                    int(totals["unmatched"]),
                    dispute_count,
                    UNMATCHED_REFERENCE_SHARE,
                ),
                build_random_count_check(
                    "sale disputes",
                    sale_count,
                    month_totals.expected_sale_count,
                    month_totals.sale_count_variance,
                ),
                alert_check,
            ),
        )

    def _flag_eligible_sales(
        self, payment_paths: DataFrame, refunds: DataFrame, alerts: DataFrame
    ) -> DataFrame:
        """Keep the settled sales, flagging those that can get an ordinary dispute.

        A sale is eligible unless its refunds add up to its captured amount or
        it has an alert (SRC-6.4, decision H1). The others stay, as their
        targets count in the month's calibration (decision I1).

        Args:
            payment_paths: The payments with their paths.
            refunds: The refunds, with `payment_id` and `refund_amount`.
            alerts: The alerts, with `payment_id`.

        Returns:
            The settled sales, with the payments columns the step reads and
            `is_eligible`.
        """
        refunded_amounts = refunds.groupBy("payment_id").agg(
            F.sum("refund_amount").alias("refunded_amount")
        )
        alerted_payments = (
            alerts.select("payment_id").distinct().withColumn("has_alert", F.lit(True))
        )
        is_eligible = (
            F.coalesce(F.col("refunded_amount") < F.col("captured_amount"), F.lit(True))
            & F.col("has_alert").isNull()
        )
        return (
            payment_paths.where(is_settled_payment())
            .select(*_PAYMENT_INPUT_COLUMN_TYPES)
            .join(refunded_amounts, "payment_id", "left")
            .join(alerted_payments, "payment_id", "left")
            .withColumn(IS_ELIGIBLE_COLUMN, is_eligible)
            .drop("refunded_amount", "has_alert")
        )

    def _pick_disputed_sales(self, eligible_sales: DataFrame) -> DataFrame:
        """Keep the sales whose uniform draw falls below their probability (SRC-6.4).

        Args:
            eligible_sales: The eligible sales, with `dispute_probability`.

        Returns:
            The disputed sales, with `origin` and their full amount.
        """
        is_disputed = self._random_values.draw_uniform("payment_id", "dispute") < F.col(
            DISPUTE_PROBABILITY_COLUMN
        )
        return (
            eligible_sales.where(is_disputed)
            .withColumn("origin", F.lit(SALE_ORIGIN))
            .withColumn(_FULL_AMOUNT_COLUMN, F.col("captured_amount"))
        )

    def _add_received_ts(self, disputed_sales: DataFrame) -> DataFrame:
        """Add the batch the `chargeback_opened` notice arrives in (SRC-6.5).

        The delay falls in one of three bands, 1 to 30 days (60%), 31 to 60
        (25%) or 61 to the window (15%), evenly within its band. A day on or
        before the settlement date moves to the day after it (decision J1). A
        weekend day rolls forward to Monday, or back to Friday when Monday
        would pass the dispute window (decision F1). The hour is one of the
        four batches, each equally likely.

        Args:
            disputed_sales: The disputed sales, with `payment_id`, `event_ts`
                and `settlement_date`.

        Returns:
            `disputed_sales` with `received_ts`.
        """
        sale_date = self._calendar.get_eastern_date(F.col("event_ts"))
        band = self._random_values.choose_weighted(
            "payment_id", "dispute_delay_band", DELAY_BAND_SHARES
        )
        first_day = (
            F.when(band == "first", 1)
            .when(band == "second", FIRST_BAND_LAST_DAY + 1)
            .otherwise(SECOND_BAND_LAST_DAY + 1)
        )
        last_day = (
            F.when(band == "first", FIRST_BAND_LAST_DAY)
            .when(band == "second", SECOND_BAND_LAST_DAY)
            .otherwise(self._window_days)
        )
        delay_days = first_day + F.floor(
            self._random_values.draw_uniform("payment_id", "dispute_delay_day")
            * (last_day - first_day + 1)
        )
        drawn_date = F.greatest(
            F.date_add(sale_date, delay_days.cast("int")),
            F.date_add(F.col("settlement_date"), 1),
        )
        rolled_date = self._calendar.roll_to_business_day(drawn_date)
        friday_before = F.date_sub(
            drawn_date, self._calendar.get_weekday_index(drawn_date) - 4
        )
        received_date = F.when(
            rolled_date > F.date_add(sale_date, self._window_days), friday_before
        ).otherwise(rolled_date)
        batch_number = self._random_values.draw_integer(
            "payment_id", "dispute_batch", 0, len(DISPUTE_BATCH_HOURS) - 1
        )
        return disputed_sales.withColumn(
            "received_ts", _build_batch_ts(received_date, batch_number)
        )

    def _build_alert_chargebacks(
        self, alert_chargebacks: DataFrame, payment_paths: DataFrame
    ) -> DataFrame:
        """Turn each alert with a `chargeback_date` into a dispute (SRC-7.4).

        It arrives in the first batch of that day, or of the next business day
        when the day is a weekend; its amount is the alert's.

        Args:
            alert_chargebacks: The alerts with a `chargeback_date`.
            payment_paths: The payments with their paths, for the sale's
                details.

        Returns:
            One row per alert chargeback, with `received_ts`, `origin` and the
            payments columns the shared steps read. An alert whose payment is
            missing stops the job.
        """
        no_payment_message = F.concat(
            F.lit("alert chargeback of payment "),
            F.col("payment_id"),
            F.lit(" has no row in the payments"),
        )
        received_date = self._calendar.roll_to_business_day(F.col("chargeback_date"))
        received_ts = F.when(
            F.col("path").isNull(), F.raise_error(no_payment_message)
        ).otherwise(_build_batch_ts(received_date, F.lit(0)))
        return (
            alert_chargebacks.select(
                "payment_id",
                F.col("amount").alias(_FULL_AMOUNT_COLUMN),
                "chargeback_date",
            )
            .join(
                payment_paths.select(*_PAYMENT_INPUT_COLUMN_TYPES), "payment_id", "left"
            )
            .withColumn("received_ts", received_ts)
            .withColumn("origin", F.lit(ALERT_ORIGIN))
        )

    def _add_reason(self, disputes: DataFrame) -> DataFrame:
        """Add the reason category and code (SRC-6.7, SRC-1.8, decisions D1 and E1).

        The category is drawn with its segment's shares, the fraud share
        multiplied by the sale's risk score ÷ `RISK_SCORE_MEAN`. The code is
        drawn evenly among the network's codes for that category valid on the
        received date; none stops the job, naming the three.

        Args:
            disputes: The disputes, with `segment`, `risk_score`, `card_brand`
                and `received_ts`.

        Returns:
            `disputes` with `reason_category` and `reason_code`.
        """
        fraud_factor = F.col("risk_score").cast("double") / F.lit(RISK_SCORE_MEAN)
        category_weights = []
        for category in REASON_CATEGORIES:
            weight = look_up_value(
                "segment",
                {
                    segment: shares[category]
                    for segment, shares in CATEGORY_SHARES_BY_SEGMENT.items()
                },
                f"{category} share",
            )
            if category == FRAUD_CATEGORY:
                weight = weight * fraud_factor
            category_weights.append(weight)
        total_weight = category_weights[0]
        for weight in category_weights[1:]:
            total_weight = total_weight + weight
        draw_point = (
            self._random_values.draw_uniform("payment_id", "dispute_category")
            * total_weight
        )
        picked_category = F.lit(REASON_CATEGORIES[-1])
        upper_weight = total_weight
        for position in range(len(REASON_CATEGORIES) - 1, 0, -1):
            upper_weight = upper_weight - category_weights[position]
            picked_category = F.when(
                draw_point < upper_weight, F.lit(REASON_CATEGORIES[position - 1])
            ).otherwise(picked_category)
        return disputes.withColumn("reason_category", picked_category).withColumn(
            "reason_code", self._draw_reason_code()
        )

    def _draw_reason_code(self) -> Column:
        """Draw a reason code of the dispute's network and category (SRC-6.7).

        Returns:
            A `string` column expression, from `card_brand`, `reason_category`,
            `received_ts` and `payment_id`.
        """
        received_date = self._calendar.get_eastern_date(F.col("received_ts"))
        all_codes = F.array(
            *[
                F.struct(
                    F.lit(code.network).alias("network"),
                    F.lit(code.reason_category).alias("reason_category"),
                    F.lit(code.reason_code).alias("reason_code"),
                    F.lit(code.valid_from).alias("valid_from"),
                    F.lit(code.valid_to).cast("date").alias("valid_to"),
                )
                for code in self._reason_codes
            ]
        )
        valid_codes = F.filter(
            all_codes,
            lambda code: (
                (code["network"] == F.col("card_brand"))
                & (code["reason_category"] == F.col("reason_category"))
                & (code["valid_from"] <= received_date)
                & (code["valid_to"].isNull() | (received_date < code["valid_to"]))
            ),
        )
        code_count = F.size(valid_codes)
        code_position = F.floor(
            self._random_values.draw_uniform("payment_id", "dispute_reason_code")
            * code_count
        ) + F.lit(1)
        no_code_message = F.concat(
            F.lit("no reason code of network "),
            F.coalesce(F.col("card_brand"), F.lit("null")),
            F.lit(" for category "),
            F.col("reason_category"),
            F.lit(" valid on "),
            received_date.cast("string"),
        )
        return F.when(code_count < 1, F.raise_error(no_code_message)).otherwise(
            F.element_at(valid_codes, code_position.cast("int"))["reason_code"]
        )

    def _add_amount(self, disputes: DataFrame) -> DataFrame:
        """Add the disputed amount, full or partial (SRC-6.6, decision D1).

        A sale dispute is partial with its category's chance, for 10% to 90%
        of the captured amount, rounded half up to the cent, at least a cent.
        An alert chargeback is for the alert's amount.

        Args:
            disputes: The disputes, with `origin`, `reason_category`,
                `captured_amount` and the full amount.

        Returns:
            `disputes` with `dispute_amount`.
        """
        partial_chance = look_up_value(
            "reason_category", PARTIAL_CHANCE_BY_CATEGORY, "partial chance"
        )
        is_partial = (F.col("origin") == SALE_ORIGIN) & (
            self._random_values.draw_uniform("payment_id", "dispute_partial")
            < partial_chance
        )
        partial_share = self._random_values.draw_uniform(
            "payment_id",
            "dispute_partial_share",
            LOWEST_PARTIAL_SHARE,
            HIGHEST_PARTIAL_SHARE,
        )
        return disputes.withColumn(
            "dispute_amount",
            F.when(
                is_partial, take_share(F.col("captured_amount"), partial_share)
            ).otherwise(F.col(_FULL_AMOUNT_COLUMN)),
        )

    def _add_network_reference(self, disputes: DataFrame) -> DataFrame:
        """Add the network and the reference it reports (SRC-T.2, decision G1).

        `UNMATCHED_REFERENCE_SHARE` of the disputes carry the reference the sale
        would have had if cleared one business day later: valid, and on no
        settlement line, because its sequence number is the sale's own.

        Args:
            disputes: The disputes, with `card_brand`, `acquirer_reference`,
                `settlement_date` and `sequence_number`.

        Returns:
            `disputes` with `network`, `is_unmatched_reference` and the
            reported `acquirer_reference`.
        """
        is_unmatched = (
            self._random_values.draw_uniform("payment_id", "unmatched_reference")
            < UNMATCHED_REFERENCE_SHARE
        )
        unmatched_reference = self._id_factory.build_acquirer_reference(
            self._calendar.add_business_days(F.col("settlement_date"), 1),
            F.col(SEQUENCE_NUMBER_COLUMN),
        )
        return (
            disputes.withColumn("network", F.col("card_brand"))
            .withColumn("is_unmatched_reference", is_unmatched)
            .withColumn(
                "acquirer_reference",
                F.when(is_unmatched, unmatched_reference).otherwise(
                    F.col("acquirer_reference")
                ),
            )
        )

    def _add_dispute_id(self, disputes: DataFrame) -> DataFrame:
        """Add the dispute ID, from the payment's sequence number (SRC-C.12).

        Args:
            disputes: The disputes, with `sequence_number`.

        Returns:
            `disputes` with `dispute_id`.
        """
        return disputes.withColumn(
            "dispute_id",
            self._id_factory.build_coded_id(
                CodedPrefix.DISPUTE, F.col(SEQUENCE_NUMBER_COLUMN)
            ),
        )


def _build_batch_ts(received_date: Column, batch_number: Column) -> Column:
    """Build the time of one of a day's dispute batches (SRC-F.1).

    Args:
        received_date: A `date` column expression.
        batch_number: The batch's position in `DISPUTE_BATCH_HOURS`, from 0.

    Returns:
        A `timestamp` column expression, in UTC.
    """
    batch_hour = F.element_at(
        F.array(*[F.lit(hour) for hour in DISPUTE_BATCH_HOURS]),
        (batch_number + 1).cast("int"),
    )
    return F.timestamp_seconds(
        F.unix_date(received_date).cast("bigint") * SECONDS_PER_DAY + batch_hour * 60 * 60
    )


def _format_mean(mean_value: float | None) -> str:
    """Format a mean risk score for the report, or `none` without disputes.

    Args:
        mean_value: The mean, or None when no dispute was averaged.

    Returns:
        The mean with two decimals, or `none`.
    """
    if mean_value is None:
        return "none"
    return f"{float(mean_value):.2f}"
