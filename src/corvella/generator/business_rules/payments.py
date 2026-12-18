"""Each payment's authorization: when, how much, which card, its score and result.

`PaymentBuilder` takes the payment slots of one sale month, built by
`PaymentVolume`, and fills in everything the authorization says (SRC-1.1 to
SRC-1.8): IDs, channel, time, amount, card, risk score and whether it was
approved. `payment_lifecycle.py` adds what happens after: capture, void, expiry,
settlement.
"""

import math
from dataclasses import dataclass
from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    DataType,
    DecimalType,
    LongType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.payment_volume import (
    FULL_SCALE_DAILY_PAYMENTS,
    MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES,
    PAYMENT_SLOT_COLUMN_TYPES,
)
from corvella.generator.core.calendar import BusinessCalendar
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
from corvella.generator.scenario import GenerationScenario, SaleMonth

CARD_NOT_PRESENT_SEGMENTS = ("ecommerce", "subscriptions")
"""Segments whose payments are all card-not-present (SRC-1.5)."""

CARD_PRESENT_SEGMENTS = ("restaurants", "retail")
"""Segments whose payments are mostly card-present (SRC-1.5)."""

CARD_PRESENT_SHARE = 0.9
"""Share of card-present payments in `CARD_PRESENT_SEGMENTS` (SRC-1.5)."""

CARD_PRESENT_CHANNEL = "card_present"
"""The `channel` of a payment made with the card in the shop or restaurant."""

HOUR_WEIGHTS_BY_CHANNEL: dict[str, tuple[int, ...]] = {
    "card_not_present": (
        1, 1, 1, 1, 1, 1,  # 0-5
        2, 2, 2,  # 6-8
        4, 4,  # 9-10
        4, 4, 4,  # 11-13
        4, 4, 4,  # 14-16
        5, 5, 5, 5,  # 17-20
        5, 5,  # 21-22
        2,  # 23
    ),
    "card_present": (
        0, 0, 0, 0, 0, 0,  # 0-5
        0, 1, 1,  # 6-8: from 7:00 only
        2, 2,  # 9-10
        5, 5, 5,  # 11-13
        3, 3, 3,  # 14-16
        5, 5, 5, 5,  # 17-20
        2, 2,  # 21-22
        0,  # 23
    ),
}  # fmt: skip
"""The weight of each US Eastern hour, 0 to 23, by channel (decision D)."""

SECONDS_PER_HOUR = 3600

MEAN_TICKET_BY_SEGMENT = {
    "ecommerce": 85.0,
    "subscriptions": 35.0,
    "restaurants": 45.0,
    "retail": 60.0,
}
"""Mean amount of a payment in each segment, in dollars (SRC-1.6)."""

TICKET_SPREAD = 0.8
"""Standard deviation of the log of the amount, for every segment (decision F)."""

LOWEST_AMOUNT = 1.0
"""The smallest amount, in dollars; lower draws are moved to it (SRC-1.6)."""

HIGHEST_AMOUNT = 5000.0
"""The largest amount, in dollars; higher draws are moved to it (SRC-1.6)."""

CARD_BRAND_SHARES = {"visa": 65, "mastercard": 35}
"""Share of payments by card brand, in percent (SRC-1.7)."""

RISK_SCORE_SHAPE_A = 0.37
"""First shape of the Kumaraswamy risk score: with `RISK_SCORE_SHAPE_B`, mean 0.12
and 0.40% of scores at 0.85 or above (SRC-1.8, decision H)."""

RISK_SCORE_SHAPE_B = 1.94
"""Second shape of the Kumaraswamy risk score."""

RISK_SCORE_MEAN = (
    RISK_SCORE_SHAPE_B
    * math.gamma(1 + 1 / RISK_SCORE_SHAPE_A)
    * math.gamma(RISK_SCORE_SHAPE_B)
    / math.gamma(1 + 1 / RISK_SCORE_SHAPE_A + RISK_SCORE_SHAPE_B)
)
"""The risk score's mean over all attempts, about 0.12: `b · B(1 + 1/a, b)` for
the Kumaraswamy shapes a and b (SRC-1.8)."""

RISK_ENGINE_THRESHOLD = Decimal("0.8500")
"""The risk engine blocks every attempt scoring this or more (SRC-1.3)."""

RISK_ENGINE_BLOCK_SHARE = (
    1 - float(RISK_ENGINE_THRESHOLD) ** RISK_SCORE_SHAPE_A
) ** RISK_SCORE_SHAPE_B
"""Share of attempts the risk engine blocks: the score's share at the threshold
or above, about 0.4% (SRC-1.3)."""

APPROVED_SHARE = 0.92
"""Share of attempts approved (SRC-1.2)."""

ISSUER_DECLINE_SHARE = 1 - APPROVED_SHARE / (1 - RISK_ENGINE_BLOCK_SHARE)
"""Share of the attempts reaching the issuer that it declines, about 7.63%, so
92% of all attempts are approved (SRC-1.4)."""

DECLINE_CODE_WEIGHTS = {"51": 45, "91": 15, "05": 22, "14": 6, "54": 6, "43": 6}
"""Share of issuer declines by response code, in percent: soft 60 (`51` 75% of
them, `91` 25%), hard 40 (`05` 55%, `14`, `54` and `43` 15% each) (SRC-1.4,
decision I)."""

SOFT_DECLINE_CODES = ("51", "91")
"""The response codes of soft declines; the others are hard (SRC-1.4)."""

APPROVED_RESPONSE_CODE = "00"
"""The response code of an approved authorization (SRC-1.2)."""

PAYMENT_COLUMN_TYPES: dict[str, DataType] = {
    "authorization_id": StringType(),
    "payment_id": StringType(),
    "merchant_id": StringType(),
    "event_ts": TimestampType(),
    "amount": DecimalType(18, 2),
    "currency": StringType(),
    "channel": StringType(),
    "card_brand": StringType(),
    "card_type": StringType(),
    "card_bin": StringType(),
    "card_last4": StringType(),
    "issuer_country": StringType(),
    "mcc": StringType(),
    "risk_score": DecimalType(5, 4),
    "status": StringType(),
    "response_code": StringType(),
    "decline_type": StringType(),
    "decline_source": StringType(),
    "auth_code": StringType(),
    "segment": StringType(),
    SEQUENCE_NUMBER_COLUMN: LongType(),
}
"""The columns of the payments table, in order: the SRC-1.1 columns, then the
hidden `segment` that later tasks read (decision J), and the hidden
`sequence_number` that the capture and void IDs and the acquirer reference are
built from (task 16, decision C)."""

PAYMENT_COLUMNS = tuple(PAYMENT_COLUMN_TYPES)
"""The columns of the payments table, in order."""

_REPORT_COLUMN_TYPES: dict[str, DataType] = {
    "status": StringType(),
    "decline_source": StringType(),
}
"""The columns of the payments table that the report reads, with their types."""

_DECLINE_CODE_COLUMN = "decline_code"
"""Temporary column of the response code an issuer decline would get."""

_CARD_COLUMN = "card"
"""Temporary column of the payment's card from the BIN pool."""


@dataclass(frozen=True)
class CardBin:
    """One BIN of the pool, with the card it identifies (SRC-1.7).

    Attributes:
        card_bin: The card's first six digits.
        card_brand: `visa` or `mastercard`.
        card_type: `credit`, `debit` or `prepaid`.
        issuer_country: The issuing bank's country, such as `US`.
    """

    card_bin: str
    card_brand: str
    card_type: str
    issuer_country: str


_BIN_COUNTS_BY_BRAND = {
    "visa": {"credit": 72, "debit": 52, "prepaid": 6},
    "mastercard": {"credit": 38, "debit": 28, "prepaid": 4},
}
"""BINs of each brand by card type, in pool order (decision G)."""

_NON_US_COUNTRIES_BY_BRAND = {
    "visa": {9: "CA", 27: "CA", 45: "GB", 63: "GB", 81: "MX", 99: "MX", 127: "DE"},
    "mastercard": {19: "DE", 49: "BR", 67: "BR"},
}
"""The country of each non-US BIN, by its position within its brand, spread over
the card types (decision G)."""

_BIN_SHUFFLE_MULTIPLIER = 7919
"""Prime, so `position × multiplier` gives every position different digits."""


def build_card_bins() -> tuple[CardBin, ...]:
    """Build the BIN pool: 130 Visa and 70 Mastercard fictional BINs (decision G).

    A Visa BIN is `4` and five digits; a Mastercard BIN is `51` to `55`, in
    turn, and four digits. The digits come from the BIN's position times a
    prime, so they look scattered but are the same on every run.

    Returns:
        The BINs, Visa first, each brand's in the order of
        `_BIN_COUNTS_BY_BRAND`'s card types.
    """
    card_bins: list[CardBin] = []
    for card_brand, counts_by_type in _BIN_COUNTS_BY_BRAND.items():
        card_types = [
            card_type
            for card_type, type_count in counts_by_type.items()
            for _ in range(type_count)
        ]
        for position, card_type in enumerate(card_types):
            shuffled = position * _BIN_SHUFFLE_MULTIPLIER
            if card_brand == "visa":
                digits = f"4{shuffled % 100_000:05d}"
            else:
                digits = f"{51 + position % 5}{shuffled % 10_000:04d}"
            country = _NON_US_COUNTRIES_BY_BRAND[card_brand].get(position, "US")
            card_bins.append(CardBin(digits, card_brand, card_type, country))
    return tuple(card_bins)


CARD_BINS = build_card_bins()
"""The fixed pool of 200 fictional BINs (SRC-1.7)."""


def _get_channel_hours() -> tuple[dict[str, int], dict[str, int]]:
    """Get each channel's first and last second with payments, from its hour weights.

    Returns:
        The opening second of each channel (the start of its first hour with a
        weight), and its closing second (the end of its last such hour): 7:00
        and 23:00 for card-present, 0:00 and 24:00 for card-not-present.
    """
    opening_by_channel: dict[str, int] = {}
    closing_by_channel: dict[str, int] = {}
    for channel, hour_weights in HOUR_WEIGHTS_BY_CHANNEL.items():
        open_hours = [hour for hour, weight in enumerate(hour_weights) if weight > 0]
        opening_by_channel[channel] = open_hours[0] * SECONDS_PER_HOUR
        closing_by_channel[channel] = (open_hours[-1] + 1) * SECONDS_PER_HOUR
    return opening_by_channel, closing_by_channel


class PaymentBuilder:
    """Fills in each payment's authorization from its slot.

    Example:
        payment_builder = PaymentBuilder(scenario, calendar)
        payments = payment_builder.build_payments(payment_slots, sale_month)
        report = payment_builder.summarize_payments(
            payments, merchant_payment_date_counts
        )
        report.write_to_log(logger)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the payment builder of one run.

        Args:
            scenario: The run's settings: its seed and scale.
            calendar: The business calendar, to store Eastern times in UTC.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    def build_payments(
        self, payment_slots: DataFrame, sale_month: SaleMonth
    ) -> DataFrame:
        """Build one row per payment of the month, with its authorization.

        Args:
            payment_slots: The table `PaymentVolume.build_payment_slots` returned.
            sale_month: The month the slots belong to, for the IDs.

        Returns:
            The columns of `PAYMENT_COLUMN_TYPES`. Spark computes nothing yet.

        Raises:
            KeyError: If `payment_slots` lacks a column of
                `PAYMENT_SLOT_COLUMN_TYPES`.
            TypeError: If one of those columns has another type.
        """
        check_column_types(payment_slots, PAYMENT_SLOT_COLUMN_TYPES)
        return (
            self._add_ids(payment_slots, sale_month)
            .transform(self._add_channel)
            .transform(self._add_event_ts)
            .transform(self._add_amount)
            .transform(self._add_card)
            .transform(self._add_risk_score)
            .transform(self._add_authorization_result)
            .select(*PAYMENT_COLUMNS)
        )

    def summarize_payments(
        self, payments: DataFrame, merchant_payment_date_counts: DataFrame
    ) -> CountReport:
        """Count the payments and their results against what the scenario expects.

        It runs two Spark jobs: call it on the saved payments table and the
        cached or saved day counts, so neither is built again.

        Args:
            payments: The table `build_payments` returned.
            merchant_payment_date_counts: The day counts its slots were built from.

        Returns:
            The "payments report" (decision K). A count out of its range is
            only flagged in it.

        Raises:
            KeyError: If `payments` lacks `status` or `decline_source`, or
                `merchant_payment_date_counts` a column of
                `MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES`.
            TypeError: If one of those columns has another type.
            ValueError: If the payments are not as many as the day counts
                drew, so they were not built from those counts.
        """
        check_column_types(payments, _REPORT_COLUMN_TYPES)
        check_column_types(
            merchant_payment_date_counts, MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES
        )
        payment_totals = payments.agg(
            F.count(F.lit(1)).alias("payments"),
            F.count(F.when(F.col("status") == "approved", True)).alias("approved"),
            F.count(F.when(F.col("decline_source") == "issuer", True)).alias("issuer"),
            F.count(F.when(F.col("decline_source") == "risk_engine", True)).alias(
                "risk_engine"
            ),
        ).collect()[0]
        fraction = F.col("expected_count") - F.floor(F.col("expected_count"))
        day_totals = merchant_payment_date_counts.agg(
            F.coalesce(F.sum("expected_count"), F.lit(0.0)).alias("expected"),
            F.coalesce(F.sum(fraction * (1 - fraction)), F.lit(0.0)).alias("variance"),
            F.coalesce(F.sum("payment_count"), F.lit(0)).alias("drawn"),
            F.countDistinct("sale_date").alias("days"),
        ).collect()[0]
        payment_count = int(payment_totals["payments"])
        check_count_matches(
            build_exact_count_check("rows", payment_count, int(day_totals["drawn"])),
            "payments table",
            "the payments were not built from these day counts",
        )
        day_count = int(day_totals["days"])
        payments_per_day = payment_count / day_count if day_count else 0.0
        window_average = self._scenario.scale * FULL_SCALE_DAILY_PAYMENTS
        return CountReport(
            title="payments report",
            info_lines=(
                f"payments per day: {payments_per_day:,.0f} over {day_count} days "
                f"(window average {window_average:,.0f}, before growth and season)",
            ),
            count_checks=(
                build_random_count_check(
                    "payments",
                    payment_count,
                    float(day_totals["expected"]),
                    float(day_totals["variance"]),
                ),
                build_share_count_check(
                    "approved",
                    int(payment_totals["approved"]),
                    payment_count,
                    APPROVED_SHARE,
                ),
                build_share_count_check(
                    "issuer declines",
                    int(payment_totals["issuer"]),
                    payment_count,
                    (1 - RISK_ENGINE_BLOCK_SHARE) * ISSUER_DECLINE_SHARE,
                ),
                build_share_count_check(
                    "risk engine blocks",
                    int(payment_totals["risk_engine"]),
                    payment_count,
                    RISK_ENGINE_BLOCK_SHARE,
                ),
            ),
        )

    def _add_ids(self, payment_slots: DataFrame, sale_month: SaleMonth) -> DataFrame:
        """Add the payment and authorization IDs, from one sequence number (SRC-C.12).

        Args:
            payment_slots: The slots of the month.
            sale_month: The month, for the sequence numbers.

        Returns:
            `payment_slots` with `sequence_number`, `payment_id` and
            `authorization_id`.
        """
        sequence_number = F.col(SEQUENCE_NUMBER_COLUMN)
        return (
            self._id_factory.add_sequence_numbers(
                payment_slots, sale_month, ["merchant_id", "sale_date", "payment_index"]
            )
            .withColumn(
                "payment_id",
                self._id_factory.build_coded_id(CodedPrefix.PAYMENT, sequence_number),
            )
            .withColumn(
                "authorization_id",
                self._id_factory.build_coded_id(
                    CodedPrefix.AUTHORIZATION, sequence_number
                ),
            )
        )

    def _add_channel(self, payments: DataFrame) -> DataFrame:
        """Add the channel, from the segment (SRC-1.5).

        Args:
            payments: The payments, with `payment_id` and `segment`.

        Returns:
            `payments` with `channel`. A segment of neither list stops the job.
        """
        segment = F.col("segment")
        present_or_not = self._random_values.choose_weighted(
            "payment_id",
            "payment_channel",
            {
                "card_present": CARD_PRESENT_SHARE,
                "card_not_present": 1 - CARD_PRESENT_SHARE,
            },
        )
        unknown_segment_message = F.concat(
            F.lit("no channel for segment "), F.coalesce(segment, F.lit("null"))
        )
        channel = (
            F.when(segment.isin(*CARD_NOT_PRESENT_SEGMENTS), F.lit("card_not_present"))
            .when(segment.isin(*CARD_PRESENT_SEGMENTS), present_or_not)
            .otherwise(F.raise_error(unknown_segment_message))
        )
        return payments.withColumn("channel", channel)

    def _add_event_ts(self, payments: DataFrame) -> DataFrame:
        """Add the attempt's time: an Eastern hour by channel, on the sale date.

        The hour's weights are in `HOUR_WEIGHTS_BY_CHANNEL` (decision D). The
        minute and second are drawn evenly within the hour, and the
        Eastern time is stored in UTC (SRC-C.5).

        On the first day of a merchant version, the channel's hours are
        squeezed into the part of the day from `sells_from_second` to the
        channel's last hour, keeping the profile's shape, so no payment comes
        before the version it carries (decision P). A version starting after
        the channel's last hour stops the job; versions start in working hours.

        Args:
            payments: The payments, with `payment_id`, `sale_date`, `channel`
                and `sells_from_second`.

        Returns:
            `payments` with `event_ts`.
        """
        hour_by_channel = {
            channel: self._random_values.choose_weighted(
                "payment_id",
                f"payment_hour_{channel}",
                {
                    str(hour): weight
                    for hour, weight in enumerate(hour_weights)
                    if weight > 0
                },
            )
            for channel, hour_weights in HOUR_WEIGHTS_BY_CHANNEL.items()
        }
        hour = F.when(
            F.col("channel") == "card_present", hour_by_channel["card_present"]
        ).otherwise(hour_by_channel["card_not_present"])
        second_in_hour = self._random_values.draw_integer(
            "payment_id", "payment_second", 0, SECONDS_PER_HOUR - 1
        )
        drawn_seconds = hour.cast("bigint") * SECONDS_PER_HOUR + second_in_hour
        is_card_present = F.col("channel") == "card_present"
        opening_by_channel, closing_by_channel = _get_channel_hours()
        opening_second = F.when(
            is_card_present, F.lit(opening_by_channel["card_present"])
        ).otherwise(F.lit(opening_by_channel["card_not_present"]))
        closing_second = F.when(
            is_card_present, F.lit(closing_by_channel["card_present"])
        ).otherwise(F.lit(closing_by_channel["card_not_present"]))
        sells_from_second = F.col("sells_from_second")
        squeezed_seconds = sells_from_second + F.floor(
            (drawn_seconds - opening_second)
            * (closing_second - sells_from_second)
            / (closing_second - opening_second)
        )
        too_late_message = F.concat(
            F.lit("merchant "),
            F.col("merchant_id"),
            F.lit(" sells from second "),
            sells_from_second.cast("string"),
            F.lit(" of "),
            F.col("sale_date").cast("string"),
            F.lit(", after the last hour of channel "),
            F.col("channel"),
        )
        seconds_after_midnight = (
            F.when(sells_from_second >= closing_second, F.raise_error(too_late_message))
            .when(sells_from_second > opening_second, squeezed_seconds)
            .otherwise(drawn_seconds)
            .cast("bigint")
        )
        return payments.withColumn(
            "event_ts",
            self._calendar.build_utc_timestamp(
                F.col("sale_date"), seconds_after_midnight
            ),
        )

    def _add_amount(self, payments: DataFrame) -> DataFrame:
        """Add the amount, log-normal around the segment's mean (SRC-1.6, decision F).

        The log's mean is `ln(mean) - spread² / 2`, so the amounts average the
        segment's mean. Draws outside `LOWEST_AMOUNT` to `HIGHEST_AMOUNT` are
        moved to the bound, and the amount is rounded half up to the cent
        (SRC-C.7).

        Args:
            payments: The payments, with `payment_id` and `segment`.

        Returns:
            `payments` with `amount` (`decimal(18,2)`) and `currency`.
        """
        unknown_segment_message = F.concat(
            F.lit("no mean ticket for segment "),
            F.coalesce(F.col("segment"), F.lit("null")),
        )
        log_mean = F.raise_error(unknown_segment_message)
        for segment_name, mean_ticket in MEAN_TICKET_BY_SEGMENT.items():
            log_mean = F.when(
                F.col("segment") == segment_name,
                F.log(F.lit(mean_ticket)) - F.lit(TICKET_SPREAD**2 / 2),
            ).otherwise(log_mean)
        standard_normal = self._random_values.draw_normal(
            "payment_id", "payment_amount", 0.0, 1.0
        )
        amount = F.exp(log_mean + F.lit(TICKET_SPREAD) * standard_normal)
        bounded_amount = F.least(
            F.greatest(amount, F.lit(LOWEST_AMOUNT)), F.lit(HIGHEST_AMOUNT)
        )
        return payments.withColumn(
            "amount", F.round(bounded_amount, 2).cast(DecimalType(18, 2))
        ).withColumn("currency", F.lit("USD"))

    def _add_card(self, payments: DataFrame) -> DataFrame:
        """Add the card: a brand, then one of its BINs, and four last digits (SRC-1.7).

        The BIN carries the brand, the card type and the issuer's country, so
        they always agree (decision G). Only the BIN and the last four digits
        exist; the full card number is never built (SRC-C.8).

        Args:
            payments: The payments, with `payment_id`.

        Returns:
            `payments` with `card_brand`, `card_type`, `card_bin`,
            `card_last4` and `issuer_country`.
        """
        card_brand = self._random_values.choose_weighted(
            "payment_id", "card_brand", CARD_BRAND_SHARES
        )
        card = F.lit(None)
        for brand_name in CARD_BRAND_SHARES:
            brand_bins = [
                F.struct(
                    F.lit(card_bin.card_bin).alias("card_bin"),
                    F.lit(card_bin.card_brand).alias("card_brand"),
                    F.lit(card_bin.card_type).alias("card_type"),
                    F.lit(card_bin.issuer_country).alias("issuer_country"),
                )
                for card_bin in CARD_BINS
                if card_bin.card_brand == brand_name
            ]
            bin_position = self._random_values.draw_integer(
                "payment_id", f"card_bin_{brand_name}", 1, len(brand_bins)
            )
            card = F.when(
                card_brand == brand_name,
                F.element_at(F.array(*brand_bins), bin_position.cast("int")),
            ).otherwise(card)
        last_digits = self._random_values.draw_integer(
            "payment_id", "card_last4", 0, 9999
        )
        return (
            payments.withColumn(_CARD_COLUMN, card)
            .withColumn("card_brand", F.col(f"{_CARD_COLUMN}.card_brand"))
            .withColumn("card_type", F.col(f"{_CARD_COLUMN}.card_type"))
            .withColumn("card_bin", F.col(f"{_CARD_COLUMN}.card_bin"))
            .withColumn("card_last4", F.lpad(last_digits.cast("string"), 4, "0"))
            .withColumn("issuer_country", F.col(f"{_CARD_COLUMN}.issuer_country"))
            .drop(_CARD_COLUMN)
        )

    def _add_risk_score(self, payments: DataFrame) -> DataFrame:
        """Add the risk score, a Kumaraswamy draw from 0 to 1 (SRC-1.8, decision H).

        The draw is `(1 - (1 - u)^(1/b))^(1/a)` for a uniform `u`, rounded half
        up to four decimals.

        Args:
            payments: The payments, with `payment_id`.

        Returns:
            `payments` with `risk_score` (`decimal(5,4)`).
        """
        unit_draw = self._random_values.draw_uniform("payment_id", "risk_score")
        score = F.pow(
            F.lit(1.0) - F.pow(F.lit(1.0) - unit_draw, F.lit(1 / RISK_SCORE_SHAPE_B)),
            F.lit(1 / RISK_SCORE_SHAPE_A),
        )
        return payments.withColumn(
            "risk_score", F.round(score, 4).cast(DecimalType(5, 4))
        )

    def _add_authorization_result(self, payments: DataFrame) -> DataFrame:
        """Add the result: blocked, declined by the issuer, or approved (SRC-1.2 to 1.4).

        A score at `RISK_ENGINE_THRESHOLD` or above is blocked by the risk
        engine, with no response or approval code. Of the rest,
        `ISSUER_DECLINE_SHARE` are declined by the issuer, with a code from
        `DECLINE_CODE_WEIGHTS` that sets the decline type. The others are
        approved with `00` and a six-digit approval code.

        Args:
            payments: The payments, with `payment_id` and `risk_score`.

        Returns:
            `payments` with `status`, `response_code`, `decline_type`,
            `decline_source` and `auth_code`.
        """
        is_blocked = F.col("risk_score") >= F.lit(RISK_ENGINE_THRESHOLD)
        is_issuer_decline = ~is_blocked & (
            self._random_values.draw_uniform("payment_id", "issuer_decline")
            < F.lit(ISSUER_DECLINE_SHARE)
        )
        is_approved = ~is_blocked & ~is_issuer_decline
        decline_code = F.col(_DECLINE_CODE_COLUMN)
        approval_digits = self._random_values.draw_integer(
            "payment_id", "auth_code", 0, 999_999
        )
        null_text = F.lit(None).cast("string")
        return (
            payments.withColumn(
                _DECLINE_CODE_COLUMN,
                self._random_values.choose_weighted(
                    "payment_id", "decline_code", DECLINE_CODE_WEIGHTS
                ),
            )
            .withColumn("status", F.when(is_approved, "approved").otherwise("declined"))
            .withColumn(
                "response_code",
                F.when(is_blocked, null_text)
                .when(is_issuer_decline, decline_code)
                .otherwise(APPROVED_RESPONSE_CODE),
            )
            .withColumn(
                "decline_type",
                F.when(is_blocked, "hard")
                .when(
                    is_issuer_decline,
                    F.when(decline_code.isin(*SOFT_DECLINE_CODES), "soft").otherwise(
                        "hard"
                    ),
                )
                .otherwise(null_text),
            )
            .withColumn(
                "decline_source",
                F.when(is_blocked, "risk_engine")
                .when(is_issuer_decline, "issuer")
                .otherwise(null_text),
            )
            .withColumn(
                "auth_code",
                F.when(
                    is_approved, F.lpad(approval_digits.cast("string"), 6, "0")
                ).otherwise(null_text),
            )
            .drop(_DECLINE_CODE_COLUMN)
        )
