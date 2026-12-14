"""How many payments each merchant takes each day (SRC-G.2, SRC-9.3, SRC-9.7).

`PaymentVolume` works one sale month at a time. It finds the days each merchant
sells, from its versions; shares each day's portfolio volume out among them by
size weight, with the segment's weekly pattern; draws each merchant's whole
number of payments that day; and turns those counts into one row per payment,
which `PaymentBuilder` fills in.
"""

from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import (
    DataType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
)

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    ChangeKind,
)
from corvella.generator.business_rules.merchants import MERCHANT_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types, check_date
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario, SaleMonth

FULL_SCALE_DAILY_PAYMENTS = 500_000
"""Payments a day at Corvella Pay's real size, on average over the window (SRC-G.2)."""

ANNUAL_GROWTH = 0.10
"""Growth of the volume a year (SRC-G.2)."""

DAYS_PER_YEAR = 365.25
"""Days in a year, for the growth."""

SEASON_START = (11, 15)
"""The month and day the season starts; it lasts to 31 December (SRC-G.2)."""

SEASON_FACTOR = 1.2
"""The volume in the season, against the days around it (SRC-G.2)."""

WEEKLY_FACTORS_BY_SEGMENT: dict[str, tuple[float, ...]] = {
    "ecommerce": (1.08, 1.08, 1.08, 1.08, 1.08, 0.80, 0.80),
    "subscriptions": (1.08, 1.08, 1.08, 1.08, 1.08, 0.80, 0.80),
    "restaurants": (0.85, 0.85, 0.85, 0.85, 1.25, 1.30, 1.05),
    "retail": (1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00),
}
"""Each segment's volume on each day of the week, Monday to Sunday, against its
weekly average: the seven factors average 1 (SRC-G.2, decision E)."""

SELLING_STATUS = "active"
"""The only status that takes payments: not while suspended or closed (decision B)."""

MERCHANT_DAY_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "sale_date": DateType(),
    "segment": StringType(),
    "mcc": StringType(),
    "size_weight": DoubleType(),
    "sells_from_second": IntegerType(),
}
"""The columns of the merchant days, in order, with their Spark types.

`sells_from_second` is the US Eastern time of day, in seconds, from which the
merchant sells: its version's `updated_at` on the version's first day, 0 on the
other days (decision P)."""

MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES: dict[str, DataType] = {
    **MERCHANT_DAY_COLUMN_TYPES,
    "expected_count": DoubleType(),
    "payment_count": LongType(),
}
"""The columns of the merchant day counts, in order, with their Spark types."""

PAYMENT_SLOT_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "sale_date": DateType(),
    "segment": StringType(),
    "mcc": StringType(),
    "sells_from_second": IntegerType(),
    "payment_index": IntegerType(),
}
"""The columns of the payment slots, in order, with their Spark types."""

_MERCHANT_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: MERCHANT_COLUMN_TYPES[column_name]
    for column_name in ("merchant_id", "size_weight")
}
"""The columns of the merchants table that the merchant days read."""

_VERSION_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: CHANGE_COLUMN_TYPES[column_name]
    for column_name in (
        "merchant_id",
        "updated_at",
        "status",
        "segment",
        "mcc",
        "change_kind",
    )
}
"""The columns of the versions table that the merchant days read; a version
keeps the types of the changes it is built from."""

_CHANGE_ORDER_COLUMN = "change_order"
"""Temporary column of a version's position in `ChangeKind`, to order ties."""

_VALID_FROM_COLUMN = "valid_from"
"""Temporary column of the first Eastern date a version holds."""

_VALID_UNTIL_COLUMN = "valid_until"
"""Temporary column of the Eastern date the next version takes over, if any."""

_START_SECOND_COLUMN = "start_second"
"""Temporary column of the Eastern time of day of a version's `updated_at`."""


class PaymentVolume:
    """Decides how many payments each merchant takes each day of a sale month.

    Example:
        payment_volume = PaymentVolume(scenario, calendar)
        merchant_days = payment_volume.build_merchant_payment_dates(
            merchants, versions, sale_month
        )
        merchant_payment_date_counts = payment_volume.count_merchant_payment_dates(
            merchant_days, sale_month
        )
        payment_slots = payment_volume.build_payment_slots(merchant_payment_date_counts)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the payment volume of one run.

        Args:
            scenario: The run's settings: its window, scale and seed.
            calendar: The business calendar, for Eastern dates and weekdays.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        window_days = (scenario.end_date - scenario.start_date).days + 1
        self._window_mean_factor = (
            sum(
                self._get_volume_factor(scenario.start_date + timedelta(days=offset))
                for offset in range(window_days)
            )
            / window_days
        )

    def get_daily_payment_count(self, on_date: date) -> float:
        """Get the portfolio's expected payments on a day, before the weekly pattern.

        The level on the window's first day is set so the window's days average
        `FULL_SCALE_DAILY_PAYMENTS` at the run's scale; each day then grows
        `ANNUAL_GROWTH` a year and rises `SEASON_FACTOR` in the season.

        Args:
            on_date: The day, a US Eastern date.

        Returns:
            The expected payments across the portfolio that day.

        Raises:
            TypeError: If `on_date` is not a `date`.
        """
        check_date(on_date, "on_date")
        window_average = self._scenario.scale * FULL_SCALE_DAILY_PAYMENTS
        return (
            window_average / self._window_mean_factor * self._get_volume_factor(on_date)
        )

    def build_merchant_payment_dates(
        self, merchants: DataFrame, versions: DataFrame, sale_month: SaleMonth
    ) -> DataFrame:
        """Build one row per merchant and Eastern date of the month on which it sells.

        A merchant's attributes on a day are those of its last version whose
        Eastern `updated_at` date is on or before that day, so it sells from
        its onboarding date (SRC-9.7) and stops on the day it is suspended or
        closed. `extract_date` is not read: a late extract doesn't delay the
        business. Versions at the same time are ordered as `ChangeKind` lists
        them. On a version's first day, the merchant sells only from the
        Eastern time of its `updated_at` (`sells_from_second`, decision P), so
        no payment comes before the version it carries.

        A version of the month with a null `status`, `segment` or `mcc`, a
        version with an unknown or null `change_kind`, or a merchant in the
        versions but not in the merchants, stops the job when Spark computes
        the days.

        Args:
            merchants: The merchants table, with `merchant_id` and `size_weight`.
            versions: The versions table, with `merchant_id`, `updated_at`,
                `status`, `segment`, `mcc` and `change_kind`.
            sale_month: The month to build.

        Returns:
            The columns of `MERCHANT_DAY_COLUMN_TYPES`. Spark computes nothing yet.

        Raises:
            KeyError: If a table lacks a column it needs.
            TypeError: If one of those columns has another type.
        """
        check_column_types(merchants, _MERCHANT_INPUT_COLUMN_TYPES)
        check_column_types(versions, _VERSION_INPUT_COLUMN_TYPES)
        history = Window.partitionBy("merchant_id").orderBy(
            "updated_at", _CHANGE_ORDER_COLUMN
        )
        first_day = F.greatest(F.col(_VALID_FROM_COLUMN), F.lit(sale_month.first_day))
        last_day = F.least(
            F.coalesce(
                F.date_sub(F.col(_VALID_UNTIL_COLUMN), 1), F.lit(sale_month.last_day)
            ),
            F.lit(sale_month.last_day),
        )
        selling_versions = (
            versions.select(
                "merchant_id",
                "updated_at",
                _build_change_order().alias(_CHANGE_ORDER_COLUMN),
                *[
                    _fail_if_null_attribute(column_name).alias(column_name)
                    for column_name in ("status", "segment", "mcc")
                ],
                self._calendar.get_eastern_date(F.col("updated_at")).alias(
                    _VALID_FROM_COLUMN
                ),
                self._calendar.get_eastern_seconds_after_midnight(
                    F.col("updated_at")
                ).alias(_START_SECOND_COLUMN),
            )
            .withColumn(_VALID_UNTIL_COLUMN, F.lead(_VALID_FROM_COLUMN).over(history))
            .where((F.col("status") == SELLING_STATUS) & (first_day <= last_day))
        )
        size_weights = merchants.select("merchant_id", "size_weight")
        missing_weight_message = F.concat(
            F.lit("merchant "),
            F.col("merchant_id"),
            F.lit(" has versions but no size_weight"),
        )
        sale_date = F.col("sale_date")
        sells_from_second = F.when(
            sale_date == F.col(_VALID_FROM_COLUMN), F.col(_START_SECOND_COLUMN)
        ).otherwise(0)
        return (
            selling_versions.select(
                "merchant_id",
                F.explode(F.sequence(first_day, last_day)).alias("sale_date"),
                "segment",
                "mcc",
                _VALID_FROM_COLUMN,
                _START_SECOND_COLUMN,
            )
            .withColumn("sells_from_second", sells_from_second.cast("int"))
            .join(size_weights, "merchant_id", "left")
            .withColumn(
                "size_weight",
                F.when(
                    F.col("size_weight").isNull(), F.raise_error(missing_weight_message)
                ).otherwise(F.col("size_weight")),
            )
            .select(*MERCHANT_DAY_COLUMN_TYPES)
        )

    def count_merchant_payment_dates(
        self, merchant_days: DataFrame, sale_month: SaleMonth
    ) -> DataFrame:
        """Work out each merchant day's expected payments and draw its whole count.

        The day's portfolio count is shared out by `size_weight` among the
        merchants selling that day (SRC-9.3), then multiplied by the segment's
        weekly factor (SRC-G.2). The count is the expected count's whole part,
        plus one with the chance of its fraction (decision C), so 2.25 gives 2,
        or 3 a quarter of the time.

        A merchant day outside `sale_month`, or of a segment without weekly
        factors, stops the job when Spark computes the counts.

        Args:
            merchant_days: The table `build_merchant_payment_dates` returned.
            sale_month: The month it was built for.

        Returns:
            The columns of `MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES`, one row per
            merchant day, days with 0 payments included. Spark computes
            nothing yet.

        Raises:
            KeyError: If `merchant_days` lacks a column of
                `MERCHANT_DAY_COLUMN_TYPES`.
            TypeError: If one of those columns has another type.
        """
        check_column_types(merchant_days, MERCHANT_DAY_COLUMN_TYPES)
        month_days = (sale_month.last_day - sale_month.first_day).days + 1
        daily_counts = [
            self.get_daily_payment_count(sale_month.first_day + timedelta(days=offset))
            for offset in range(month_days)
        ]
        day_position = F.datediff(F.col("sale_date"), F.lit(sale_month.first_day)) + 1
        outside_month_message = F.concat(
            F.lit(
                f"sale_date must be from {sale_month.first_day} "
                f"to {sale_month.last_day}, got "
            ),
            F.col("sale_date").cast("string"),
        )
        portfolio_count = F.when(
            (day_position < 1) | (day_position > month_days),
            F.raise_error(outside_month_message),
        ).otherwise(
            F.element_at(F.array(*[F.lit(count) for count in daily_counts]), day_position)
        )
        total_weight = F.sum("size_weight").over(Window.partitionBy("sale_date"))
        expected_count = (
            portfolio_count
            * F.col("size_weight")
            / total_weight
            * self._build_weekly_factor()
        )
        whole_count = F.floor(F.col("expected_count"))
        extra_payment = F.when(
            self._random_values.draw_uniform(
                ["merchant_id", "sale_date"], "payment_count"
            )
            < F.col("expected_count") - whole_count,
            1,
        ).otherwise(0)
        return (
            merchant_days.withColumn("expected_count", expected_count.cast("double"))
            .withColumn("payment_count", (whole_count + extra_payment).cast("bigint"))
            .select(*MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES)
        )

    def build_payment_slots(self, merchant_payment_date_counts: DataFrame) -> DataFrame:
        """Turn each merchant day's count into one row per payment.

        Args:
            merchant_payment_date_counts: The table
                `count_merchant_payment_dates` returned.

        Returns:
            The columns of `PAYMENT_SLOT_COLUMN_TYPES`, `payment_index` running
            1, 2, … within the merchant and day. Spark computes nothing yet.

        Raises:
            KeyError: If `merchant_payment_date_counts` lacks a column of
                `MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES`.
            TypeError: If one of those columns has another type.
        """
        check_column_types(
            merchant_payment_date_counts, MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES
        )
        # sequence(1, 0) counts down to [1, 0], so days without payments are
        # dropped first.
        return (
            merchant_payment_date_counts.where(F.col("payment_count") > 0)
            .select(
                "merchant_id",
                "sale_date",
                "segment",
                "mcc",
                "sells_from_second",
                F.explode(F.sequence(F.lit(1), F.col("payment_count").cast("int"))).alias(
                    "payment_index"
                ),
            )
            .select(*PAYMENT_SLOT_COLUMN_TYPES)
        )

    def _get_volume_factor(self, on_date: date) -> float:
        """Get a day's growth since the window's start times its season factor.

        Args:
            on_date: The day.

        Returns:
            1.0 on the window's first day outside the season; a day before the
            window, in the warm-up, gets a growth below 1.
        """
        years_since_start = (on_date - self._scenario.start_date).days / DAYS_PER_YEAR
        growth: float = (1 + ANNUAL_GROWTH) ** years_since_start
        season_month, season_day = SEASON_START
        is_in_season = on_date >= date(on_date.year, season_month, season_day)
        return growth * (SEASON_FACTOR if is_in_season else 1.0)

    def _build_weekly_factor(self) -> Column:
        """Build each merchant day's weekly factor, from its segment and weekday.

        Returns:
            A `double` column expression, from the `segment` and `sale_date`
            columns. A segment without factors stops the job.
        """
        weekday_position = self._calendar.get_weekday_index(F.col("sale_date")) + 1
        unknown_segment_message = F.concat(
            F.lit("no weekly factors for segment "),
            F.coalesce(F.col("segment"), F.lit("null")),
        )
        weekly_factor = F.raise_error(unknown_segment_message)
        for segment_name, factors in WEEKLY_FACTORS_BY_SEGMENT.items():
            segment_factor = F.element_at(
                F.array(*[F.lit(factor) for factor in factors]), weekday_position
            )
            weekly_factor = F.when(
                F.col("segment") == segment_name, segment_factor
            ).otherwise(weekly_factor)
        return weekly_factor


def _build_change_order() -> Column:
    """Build a version's position in `ChangeKind`, to order versions at the same time.

    Returns:
        An `int` column expression, from the `change_kind` column: 1 for the
        first kind. An unknown or null kind stops the job, naming the merchant:
        its versions could otherwise sort differently between runs.
    """
    change_kind = F.col("change_kind")
    position = F.array_position(
        F.array(*[F.lit(kind.value) for kind in ChangeKind]), change_kind
    )
    unknown_kind_message = F.concat(
        F.lit("unknown change_kind "),
        F.coalesce(change_kind, F.lit("null")),
        F.lit(" in a version of merchant "),
        F.coalesce(F.col("merchant_id"), F.lit("null")),
    )
    return (
        F.when(position.isNull() | (position == 0), F.raise_error(unknown_kind_message))
        .otherwise(position)
        .cast("int")
    )


def _fail_if_null_attribute(column_name: str) -> Column:
    """Return a version's attribute, or stop the job if it is null.

    Args:
        column_name: The attribute, such as `status`.

    Returns:
        The column, with the check; the message names the merchant.
    """
    null_message = F.concat(
        F.lit(f"{column_name} is null in a version of merchant "),
        F.coalesce(F.col("merchant_id"), F.lit("null")),
    )
    return F.when(F.col(column_name).isNull(), F.raise_error(null_message)).otherwise(
        F.col(column_name)
    )
