"""Each settled sale's chance of being disputed (SRC-6.4, SRC-B.1, SRC-B.2).

`DisputeProbability` gives every eligible sale of one sale month a dispute
probability: its merchant's segment weight × the tier weight on the day of the
sale × a per-merchant factor × its amount over its segment's mean ticket, times
one scale for the month (the amount: task 24's decision A1). The scale is
chosen so that the month's expected disputes equal its target, the portfolio
trend summed over its settled sales (decisions A1 and I1 of task 23). The sales
of a drifting merchant take its planned rate instead (task 13c).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import BooleanType, DataType

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    build_change_order,
)
from corvella.generator.business_rules.merchant_drift import (
    DISPUTE_DELAY_DAYS,
    DRIFT_PLAN_COLUMN_TYPES,
    MerchantDrift,
)
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
)
from corvella.generator.business_rules.payments import MEAN_TICKET_BY_SEGMENT
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

SEGMENT_WEIGHTS = {
    "ecommerce": 1.2,
    "subscriptions": 2.0,
    "restaurants": 0.5,
    "retail": 0.5,
}
"""Each segment's dispute weight: subscriptions highest, restaurants and retail
lowest (SRC-6.4, decision C1)."""

_SEGMENT_WEIGHTS_PER_DOLLAR = {
    segment: weight / MEAN_TICKET_BY_SEGMENT[segment]
    for segment, weight in SEGMENT_WEIGHTS.items()
}
"""Each segment's weight ÷ its mean ticket: × the amount, it gives the segment
and amount parts of a sale's weight in one lookup (task 24's decision A1)."""

MAX_AMOUNT_FACTOR = 10.0
"""The most a sale's amount can count, in multiples of its segment's mean ticket.
Without a cap, a $5,000 sale of a high-tier subscriptions merchant would get a
probability above 1 (task 24's review finding)."""

_SEGMENT_AMOUNT_CAPS = {
    segment: MAX_AMOUNT_FACTOR * mean_ticket
    for segment, mean_ticket in MEAN_TICKET_BY_SEGMENT.items()
}
"""The amount, in dollars, above which a sale of each segment counts no more."""

TIER_WEIGHTS = {"low": 0.6, "medium": 1.0, "high": 1.8}
"""Each risk tier's dispute weight (SRC-6.4, decision C1)."""

MERCHANT_FACTOR_SPREAD = 0.4
"""Standard deviation of the log of a merchant's factor (decision C1). The
factor is `e^(0.4 z − 0.08)`, z a standard normal, so the factors average 1."""

TREND_START_RATE = 0.0031
"""The portfolio's M1 target through `TREND_RISE_START` (SRC-B.1)."""

TREND_END_RATE = 0.0046
"""The portfolio's M1 target from `TREND_RISE_END` on (SRC-B.1)."""

TREND_RISE_START = date(2025, 10, 31)
"""The last day of the flat target; it rises in a straight line from here."""

TREND_RISE_END = date(2026, 10, 31)
"""The day the target reaches `TREND_END_RATE`."""

IS_ELIGIBLE_COLUMN = "is_eligible"
"""The input column telling whether a settled sale can get an ordinary dispute."""

DISPUTE_PROBABILITY_COLUMN = "dispute_probability"
"""The column `add_dispute_probability` adds."""

SETTLED_SALE_COLUMN_TYPES: dict[str, DataType] = {
    **{
        column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
        for column_name in (
            "payment_id",
            "merchant_id",
            "event_ts",
            "segment",
            "captured_amount",
        )
    },
    IS_ELIGIBLE_COLUMN: BooleanType(),
}
"""The columns of the settled sales that `add_dispute_probability` reads."""

_VERSION_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: CHANGE_COLUMN_TYPES[column_name]
    for column_name in ("merchant_id", "updated_at", "risk_tier", "change_kind")
}
"""The columns of the versions that the tier lookup reads; a version keeps the
types of the changes it is built from."""

_SALE_DATE_COLUMN = "dispute_sale_date"
_TARGET_COLUMN = "dispute_target"
_WEIGHT_COLUMN = "dispute_weight"
_PLANNED_RATE_COLUMN = "planned_dispute_rate"
_SALE_TIER_COLUMN = "sale_risk_tier"
_HAS_VERSION_COLUMN = "has_sale_version"
_VERSION_FROM_COLUMN = "version_from_ts"
_VERSION_UNTIL_COLUMN = "version_until_ts"
_CHANGE_ORDER_COLUMN = "change_order"
"""Temporary columns of the probability step."""


@dataclass(frozen=True)
class MonthDisputeTotals:
    """The totals of one sale month's calibration, for the disputes report.

    Attributes:
        first_sale_date: The month's first Eastern sale date, or None without sales.
        last_sale_date: Its last one.
        target_count: The disputes the month's settled sales should bring: the
            sum of their targets.
        alert_chargeback_count: The disputes the expired alerts bring.
        scale: The factor that turns an ordinary sale's weight into its
            probability.
        expected_sale_count: The expected disputes drawn by the probability,
            ordinary and drifting.
        sale_count_variance: The variance of that count.
    """

    first_sale_date: date | None
    last_sale_date: date | None
    target_count: float
    alert_chargeback_count: int
    scale: float
    expected_sale_count: float
    sale_count_variance: float


class DisputeProbability:
    """Works out the dispute probability of one sale month's eligible sales.

    Example:
        dispute_probability = DisputeProbability(scenario, calendar)
        eligible_sales = dispute_probability.add_dispute_probability(
            settled_sales, versions, drift_plans, alert_chargeback_count
        )
        totals = dispute_probability.get_month_totals()
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the step for one run.

        Args:
            scenario: The run's settings, for the seed.
            calendar: The calendar, for the sales' Eastern dates.
        """
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._month_totals: MonthDisputeTotals | None = None

    def add_dispute_probability(
        self,
        settled_sales: DataFrame,
        versions: DataFrame,
        drift_plans: DataFrame,
        alert_chargeback_count: int,
    ) -> DataFrame:
        """Give each eligible sale its dispute probability (SRC-6.4, SRC-B.1, SRC-B.2).

        A sale's target is the trend on its sale date plus `DISPUTE_DELAY_DAYS`,
        the month its disputes mostly land in. While a drifting merchant's plan
        gives a rate on the sale date, that rate is the probability. The other
        eligible sales get their weight × the month's scale, chosen so that the
        expected disputes, the alert chargebacks included, equal the sum of the
        targets over all the settled sales. It runs one Spark job, the month's
        aggregation, and keeps its totals for `get_month_totals`.

        Args:
            settled_sales: One sale month's settled sales, with the columns of
                `SETTLED_SALE_COLUMN_TYPES`.
            versions: The merchant versions of the whole history.
            drift_plans: The drift plans, one row per drifting merchant.
            alert_chargeback_count: The month's expired alerts that become a
                chargeback, 0 or more.

        Returns:
            The eligible sales, with every column of `settled_sales` and
            `dispute_probability` (`double`). Spark computes the rows when they
            are read; a sale without a merchant version at its time, or of a
            segment or tier without a weight, stops the job, here already.

        Raises:
            KeyError: If a table lacks a column it reads.
            TypeError: If one of those columns has another type.
            ValueError: If `alert_chargeback_count` is negative, or the drifting
                merchants and the alert chargebacks already bring more disputes
                than the month's target.
        """
        check_column_types(settled_sales, SETTLED_SALE_COLUMN_TYPES)
        check_column_types(versions, _VERSION_INPUT_COLUMN_TYPES)
        check_column_types(drift_plans, DRIFT_PLAN_COLUMN_TYPES)
        if alert_chargeback_count < 0:
            raise ValueError(
                f"alert_chargeback_count must be 0 or more, got {alert_chargeback_count}"
            )
        weighted_sales = (
            settled_sales.transform(self._add_target)
            .transform(lambda sales: self._add_sale_tier(sales, versions))
            .transform(self._add_weight)
            .transform(lambda sales: _add_planned_rate(sales, drift_plans))
        )
        totals = self._calibrate_month(weighted_sales, alert_chargeback_count)
        self._month_totals = totals
        probability = F.coalesce(
            F.col(_PLANNED_RATE_COLUMN), F.col(_WEIGHT_COLUMN) * F.lit(totals.scale)
        )
        return weighted_sales.where(F.col(IS_ELIGIBLE_COLUMN)).select(
            *settled_sales.columns, probability.alias(DISPUTE_PROBABILITY_COLUMN)
        )

    def get_month_totals(self) -> MonthDisputeTotals:
        """Return the totals of the last month `add_dispute_probability` calibrated.

        Raises:
            ValueError: If `add_dispute_probability` hasn't run yet.
        """
        if self._month_totals is None:
            raise ValueError(
                "no month calibrated yet: call add_dispute_probability first"
            )
        return self._month_totals

    def build_merchant_factor(self) -> Column:
        """Build each merchant's dispute factor, `e^(0.4 z − 0.08)` (decision C1).

        The normal draw is keyed on `merchant_id`, so a merchant keeps its
        factor in every month and run; the factors average 1.

        Returns:
            A `double` column expression, from the `merchant_id` column.
        """
        log_mean = -(MERCHANT_FACTOR_SPREAD**2) / 2
        return F.exp(
            self._random_values.draw_normal(
                "merchant_id", "dispute_merchant_factor", log_mean, MERCHANT_FACTOR_SPREAD
            )
        )

    def _add_target(self, settled_sales: DataFrame) -> DataFrame:
        """Add each sale's Eastern date and its target rate (SRC-B.1).

        Args:
            settled_sales: The settled sales, with `event_ts`.

        Returns:
            `settled_sales` with the temporary sale date and target columns.
        """
        sale_date = self._calendar.get_eastern_date(F.col("event_ts"))
        return settled_sales.withColumn(_SALE_DATE_COLUMN, sale_date).withColumn(
            _TARGET_COLUMN,
            build_trend_rate(F.date_add(F.col(_SALE_DATE_COLUMN), DISPUTE_DELAY_DAYS)),
        )

    def _add_sale_tier(self, settled_sales: DataFrame, versions: DataFrame) -> DataFrame:
        """Add the merchant's risk tier at the time of each sale (decision B1).

        A version holds from its `updated_at` until the next one's; versions at
        the same time are ordered as `ChangeKind` lists them, so only the last
        of them holds. The versions are few, so they are broadcast.

        Args:
            settled_sales: The settled sales, with `merchant_id` and `event_ts`.
            versions: The merchant versions.

        Returns:
            `settled_sales` with the temporary tier column, and a marker telling
            whether a version was found.
        """
        history = Window.partitionBy("merchant_id").orderBy(
            "updated_at", _CHANGE_ORDER_COLUMN
        )
        version_ranges = (
            versions.select(
                "merchant_id",
                "updated_at",
                "risk_tier",
                build_change_order().alias(_CHANGE_ORDER_COLUMN),
            )
            .withColumn(_VERSION_UNTIL_COLUMN, F.lead("updated_at").over(history))
            .select(
                F.col("merchant_id").alias("version_merchant_id"),
                F.col("updated_at").alias(_VERSION_FROM_COLUMN),
                _VERSION_UNTIL_COLUMN,
                F.col("risk_tier").alias(_SALE_TIER_COLUMN),
                F.lit(True).alias(_HAS_VERSION_COLUMN),
            )
        )
        holds_at_sale = (
            (F.col("merchant_id") == F.col("version_merchant_id"))
            & (F.col("event_ts") >= F.col(_VERSION_FROM_COLUMN))
            & (
                F.col(_VERSION_UNTIL_COLUMN).isNull()
                | (F.col("event_ts") < F.col(_VERSION_UNTIL_COLUMN))
            )
        )
        return settled_sales.join(
            F.broadcast(version_ranges), holds_at_sale, "left"
        ).drop("version_merchant_id", _VERSION_FROM_COLUMN, _VERSION_UNTIL_COLUMN)

    def _add_weight(self, settled_sales: DataFrame) -> DataFrame:
        """Add each sale's weight: segment × tier × merchant factor × amount (SRC-6.4).

        The amount counts as `captured_amount` ÷ the segment's mean ticket, so
        larger sales are disputed more often and about 13% of disputes are
        under the $25 auto-accept limit (SRC-6.9, task 24's decision A1). An
        amount counts at most `MAX_AMOUNT_FACTOR` times the mean ticket, so the
        probability stays under 1.

        A sale without a merchant version at its time, or of a segment or tier
        without a weight, stops the job, naming the payment.

        Args:
            settled_sales: The settled sales, with `segment`, `captured_amount`
                and the sale's tier.

        Returns:
            `settled_sales` with the temporary weight column.
        """
        no_version_message = F.concat(
            F.lit("payment "),
            F.col("payment_id"),
            F.lit(" of merchant "),
            F.col("merchant_id"),
            F.lit(" has no merchant version at its sale time "),
            F.col("event_ts").cast("string"),
        )
        weight = (
            look_up_value("segment", _SEGMENT_WEIGHTS_PER_DOLLAR, "dispute weight")
            * F.least(
                F.col("captured_amount").cast("double"),
                look_up_value("segment", _SEGMENT_AMOUNT_CAPS, "dispute weight"),
            )
            * look_up_value(_SALE_TIER_COLUMN, TIER_WEIGHTS, "dispute weight")
            * self.build_merchant_factor()
        )
        return settled_sales.withColumn(
            _WEIGHT_COLUMN,
            F.when(
                F.col(_HAS_VERSION_COLUMN).isNull(), F.raise_error(no_version_message)
            ).otherwise(weight),
        )

    def _calibrate_month(
        self, weighted_sales: DataFrame, alert_chargeback_count: int
    ) -> MonthDisputeTotals:
        """Choose the month's scale, so the expected disputes meet the target (A1, I1).

        Args:
            weighted_sales: The settled sales with their target, weight and
                planned rate.
            alert_chargeback_count: The month's alert chargebacks.

        Returns:
            The month's totals.

        Raises:
            ValueError: If the drifting merchants and the alert chargebacks
                already bring more disputes than the target, or part of the
                target is left but no ordinary sale is eligible.
        """
        is_eligible = F.col(IS_ELIGIBLE_COLUMN)
        planned_rate = F.col(_PLANNED_RATE_COLUMN)
        is_ordinary = is_eligible & planned_rate.isNull()
        is_drifting = is_eligible & planned_rate.isNotNull()
        weight = F.col(_WEIGHT_COLUMN)
        sums = weighted_sales.agg(
            F.min(_SALE_DATE_COLUMN).alias("first_sale_date"),
            F.max(_SALE_DATE_COLUMN).alias("last_sale_date"),
            F.sum(_TARGET_COLUMN).alias("target"),
            F.sum(F.when(is_ordinary, weight)).alias("weight"),
            F.sum(F.when(is_ordinary, weight * weight)).alias("weight_squares"),
            F.sum(F.when(is_drifting, planned_rate)).alias("drift"),
            F.sum(F.when(is_drifting, planned_rate * planned_rate)).alias(
                "drift_squares"
            ),
        ).collect()[0]
        target_count = float(sums["target"] or 0.0)
        drift_count = float(sums["drift"] or 0.0)
        weight_sum = float(sums["weight"] or 0.0)
        fixed_count = drift_count + alert_chargeback_count
        if fixed_count > target_count:
            raise ValueError(
                f"the sales of {sums['first_sale_date']} to {sums['last_sale_date']} "
                f"have a target of {target_count:.2f} disputes, but the drifting "
                f"merchants and the alert chargebacks already bring {fixed_count:.2f}"
            )
        remaining_count = target_count - fixed_count
        if weight_sum == 0 and remaining_count > 0:
            raise ValueError(
                f"the sales of {sums['first_sale_date']} to {sums['last_sale_date']} "
                f"leave {remaining_count:.2f} disputes of their target to the ordinary "
                "sales, but none is eligible"
            )
        scale = remaining_count / weight_sum if weight_sum else 0.0
        expected_sale_count = scale * weight_sum + drift_count
        square_sum = scale**2 * float(sums["weight_squares"] or 0.0) + float(
            sums["drift_squares"] or 0.0
        )
        return MonthDisputeTotals(
            first_sale_date=sums["first_sale_date"],
            last_sale_date=sums["last_sale_date"],
            target_count=target_count,
            alert_chargeback_count=alert_chargeback_count,
            scale=scale,
            expected_sale_count=expected_sale_count,
            sale_count_variance=max(expected_sale_count - square_sum, 0.0),
        )


def build_trend_rate(on_date: Column) -> Column:
    """Build the portfolio's M1 target on a day (SRC-B.1).

    Flat at `TREND_START_RATE` through `TREND_RISE_START`, rising in a straight
    line to `TREND_END_RATE` on `TREND_RISE_END`, flat after.

    Args:
        on_date: A `date` column expression.

    Returns:
        A `double` column expression.
    """
    rise_days = (TREND_RISE_END - TREND_RISE_START).days
    risen_share = F.least(
        F.greatest(
            F.datediff(on_date, F.lit(TREND_RISE_START)) / F.lit(rise_days), F.lit(0.0)
        ),
        F.lit(1.0),
    )
    return F.lit(TREND_START_RATE) + F.lit(
        TREND_END_RATE - TREND_START_RATE
    ) * risen_share.cast("double")


def look_up_value(
    column_name: str, values: Mapping[str, float], value_name: str
) -> Column:
    """Look up a number by a column's value, stopping the job on a value not listed.

    Args:
        column_name: The column to look up, such as `segment`.
        values: The number of each value, such as `SEGMENT_WEIGHTS`.
        value_name: What the number is, for the message, such as `dispute weight`.

    Returns:
        A `double` column expression. A null or unlisted value stops the job,
        naming it and the row's `payment_id`.
    """
    column = F.col(column_name)
    unknown_message = F.concat(
        F.lit(f"no {value_name} for {column_name} "),
        F.coalesce(column, F.lit("null")),
        F.lit(" of payment "),
        F.coalesce(F.col("payment_id"), F.lit("null")),
    )
    looked_up = F.raise_error(unknown_message)
    for key, number in values.items():
        looked_up = F.when(column == key, F.lit(float(number))).otherwise(looked_up)
    return looked_up.cast("double")


def _add_planned_rate(settled_sales: DataFrame, drift_plans: DataFrame) -> DataFrame:
    """Add a drifting merchant's planned rate on each sale's date (SRC-B.2).

    M3 and M5 divide a merchant's disputes by all its settled sales, but only
    its eligible sales can be disputed. So the rate is raised by the
    merchant's settled sales ÷ eligible sales in its drift this month, and
    its expected disputes then equal the planned rate × all its settled sales
    (review finding 2).

    Args:
        settled_sales: The settled sales, with `merchant_id`, `is_eligible`
            and the sale date.
        drift_plans: The drift plans, broadcast: one row per drifting merchant.

    Returns:
        `settled_sales` with the temporary planned rate column, null when the
        merchant doesn't drift on that date or has no eligible sale in its
        drift.
    """
    plan_columns = [
        column_name
        for column_name in DRIFT_PLAN_COLUMN_TYPES
        if column_name != "merchant_id"
    ]
    planned_rate = MerchantDrift.build_planned_dispute_rate(F.col(_SALE_DATE_COLUMN))
    is_drifting = F.col(_PLANNED_RATE_COLUMN).isNotNull()
    merchant_sales = Window.partitionBy("merchant_id")
    drifting_count = F.count(F.when(is_drifting, True)).over(merchant_sales)
    eligible_drifting_count = F.count(
        F.when(is_drifting & F.col(IS_ELIGIBLE_COLUMN), True)
    ).over(merchant_sales)
    return (
        settled_sales.join(
            F.broadcast(drift_plans.select(*DRIFT_PLAN_COLUMN_TYPES)),
            "merchant_id",
            "left",
        )
        .withColumn(
            _PLANNED_RATE_COLUMN,
            F.when(F.col("drift_start_date").isNotNull(), planned_rate),
        )
        .withColumn(
            _PLANNED_RATE_COLUMN,
            F.when(
                eligible_drifting_count > 0,
                F.col(_PLANNED_RATE_COLUMN) * drifting_count / eligible_drifting_count,
            ),
        )
        .drop(*plan_columns)
    )
