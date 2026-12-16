"""The settlement of each captured payment (SRC-5.2 to SRC-5.4, SRC-L.1).

`SettlementBuilder` adds, to the payments on the `captured` path, the day the
money moves, the acquirer reference the networks know the sale by, and the
fees the acquirer takes.
"""

from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DecimalType

from corvella.generator.business_rules.payment_path_format import (
    BATCH_DATE_COLUMN,
    CAPTURE_COLUMN_TYPES,
    PATH_COLUMN_TYPES,
    SETTLEMENT_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import CountReport, build_share_count_check
from corvella.generator.core.identifiers import SEQUENCE_NUMBER_COLUMN, IdFactory
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

SETTLEMENT_DAY_SHARES = {"1": 80, "2": 20}
"""Business days from the batch to its settlement, with their weights (SRC-5.2)."""

SECOND_DAY_SHARE = SETTLEMENT_DAY_SHARES["2"] / sum(SETTLEMENT_DAY_SHARES.values())
"""Share of batches settled on the second business day."""

INTERCHANGE_BY_CARD_TYPE = {
    "credit": (Decimal("0.0200"), Decimal("0.10")),
    "debit": (Decimal("0.0080"), Decimal("0.15")),
    "prepaid": (Decimal("0.0150"), Decimal("0.15")),
}
"""The interchange fee by card type: a rate of the amount, plus a fixed fee (SRC-5.4)."""

NETWORK_FEE_RATE = Decimal("0.0014")
"""The network fee, a rate of the amount (SRC-5.4)."""

ACQUIRER_FEE_RATE = Decimal("0.0020")
"""The acquirer fee, a rate of the amount (SRC-5.4)."""

_MONEY_TYPE = DecimalType(18, 2)
"""The type of every amount (SRC-C.7)."""

_INPUT_COLUMN_TYPES = {
    **{
        column_name: PAYMENT_COLUMN_TYPES[column_name]
        for column_name in ("payment_id", "card_type", SEQUENCE_NUMBER_COLUMN)
    },
    **PATH_COLUMN_TYPES,
    **{
        column_name: CAPTURE_COLUMN_TYPES[column_name]
        for column_name in ("captured_amount", "batch_id", BATCH_DATE_COLUMN)
    },
}
"""The columns the settlement step reads, with their types."""


class SettlementBuilder:
    """Adds each settled payment's settlement date, acquirer reference and fees.

    Example:
        settlement_builder = SettlementBuilder(scenario, calendar)
        settled_payments = settlement_builder.build_settlement(payments_with_voids)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings, for the seed.
            calendar: The calendar, for business days.
        """
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    def build_settlement(self, payments_with_voids: DataFrame) -> DataFrame:
        """Add the settlement columns of `SETTLEMENT_COLUMN_TYPES`.

        Only the `captured` path settles: voided payments never do (SRC-3.5).

        Args:
            payments_with_voids: The table `VoidBuilder.build_voids` returned.

        Returns:
            `payments_with_voids` with the settlement columns, null when the
            payment doesn't settle.

        Raises:
            KeyError: If a column the step reads is missing.
            TypeError: If one of those columns has another type.

        The job stops on a settled payment of a card type without an
        interchange fee.
        """
        check_column_types(payments_with_voids, _INPUT_COLUMN_TYPES)
        return (
            payments_with_voids.transform(self._add_settlement_date)
            .transform(self._add_acquirer_reference)
            .transform(self._add_fees)
        )

    def summarize_settlement(self, settled_payments: DataFrame) -> CountReport:
        """Count the settled batches, and those settled on the second business day.

        A batch is one merchant's captures of one day; all its settled
        payments share the settlement date (SRC-5.2). It runs one Spark job:
        call it on a saved or cached table.

        Args:
            settled_payments: A table with `batch_id` and `settlement_date`.

        Returns:
            The "settlement report". A count out of its range is only flagged.

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
        """
        check_column_types(
            settled_payments,
            {
                "batch_id": CAPTURE_COLUMN_TYPES["batch_id"],
                "settlement_date": SETTLEMENT_COLUMN_TYPES["settlement_date"],
            },
        )
        is_settled = F.col("settlement_date").isNotNull()
        first_business_day = self._calendar.add_business_days(
            self._id_factory.read_batch_date(F.col("batch_id")), 1
        )
        is_second_day = is_settled & (
            F.col("settlement_date") != F.when(is_settled, first_business_day)
        )
        totals = settled_payments.agg(
            F.countDistinct(F.when(is_settled, F.col("batch_id"))).alias("settled"),
            F.countDistinct(F.when(is_second_day, F.col("batch_id"))).alias("second_day"),
        ).collect()[0]
        return CountReport(
            title="settlement report",
            info_lines=(),
            count_checks=(
                build_share_count_check(
                    "batches settled the second business day",
                    int(totals["second_day"]),
                    int(totals["settled"]),
                    SECOND_DAY_SHARE,
                ),
            ),
        )

    def _add_settlement_date(self, payments: DataFrame) -> DataFrame:
        """Add the settlement date, from `draw_settlement_date` (SRC-5.2).

        Args:
            payments: The payments, with `path`, `batch_id` and `batch_date`.

        Returns:
            `payments` with `settlement_date`, null when not settled.
        """
        settlement_date = draw_settlement_date(
            self._random_values, self._calendar, "batch_id", F.col(BATCH_DATE_COLUMN)
        )
        return payments.withColumn(
            "settlement_date", F.when(_is_settled(), settlement_date)
        )

    def _add_acquirer_reference(self, payments: DataFrame) -> DataFrame:
        """Add the acquirer reference, cleared on the settlement date (SRC-5.3, SRC-L.1).

        Args:
            payments: The payments, with `settlement_date` and `sequence_number`.

        Returns:
            `payments` with `acquirer_reference`, null when not settled.
        """
        acquirer_reference = self._id_factory.build_acquirer_reference(
            F.col("settlement_date"), F.col(SEQUENCE_NUMBER_COLUMN)
        )
        return payments.withColumn(
            "acquirer_reference", F.when(_is_settled(), acquirer_reference)
        )

    def _add_fees(self, payments: DataFrame) -> DataFrame:
        """Add the fees and the net amount of the sale (SRC-5.4).

        Each fee is worked out in DECIMAL on the captured amount and rounded
        half up to the cent; the net amount is the captured amount less the
        three fees. On a very small sale, such as a $0.10 partial capture on a
        debit card, the fixed interchange fee is more than the amount, so the
        net amount is negative, as acquirers do (decision O).

        Args:
            payments: The payments, with `card_type` and `captured_amount`.

        Returns:
            `payments` with `interchange_fee`, `network_fee`, `acquirer_fee`
            and `net_amount`, null when not settled.
        """
        gross_amount = F.col("captured_amount")
        unknown_card_type_message = F.concat(
            F.lit("no interchange fee for card type "),
            F.coalesce(F.col("card_type"), F.lit("null")),
            F.lit(" of payment "),
            F.col("payment_id"),
        )
        interchange_fee: Column = F.raise_error(unknown_card_type_message)
        for card_type, (rate, fixed_fee) in INTERCHANGE_BY_CARD_TYPE.items():
            interchange_fee = F.when(
                F.col("card_type") == card_type,
                _round_to_cent(gross_amount * F.lit(rate) + F.lit(fixed_fee)),
            ).otherwise(interchange_fee)
        is_settled = _is_settled()
        return (
            payments.withColumn("interchange_fee", F.when(is_settled, interchange_fee))
            .withColumn(
                "network_fee",
                F.when(
                    is_settled, _round_to_cent(gross_amount * F.lit(NETWORK_FEE_RATE))
                ),
            )
            .withColumn(
                "acquirer_fee",
                F.when(
                    is_settled, _round_to_cent(gross_amount * F.lit(ACQUIRER_FEE_RATE))
                ),
            )
            .withColumn(
                "net_amount",
                (
                    gross_amount
                    - F.col("interchange_fee")
                    - F.col("network_fee")
                    - F.col("acquirer_fee")
                ).cast(_MONEY_TYPE),
            )
        )


def draw_settlement_date(
    random_values: RandomValueGenerator,
    calendar: BusinessCalendar,
    batch_id_column: str,
    batch_date: Column,
) -> Column:
    """Draw a batch's settlement date: its date plus 1 or 2 business days (SRC-5.2).

    The draw is keyed on the batch ID, so a batch settles whole: every sale
    and refund of one merchant's batch shares the date (task 19, decision E).
    A weekend batch counts from the Friday before it, so Friday's, Saturday's
    and Sunday's batches all settle on Monday or Tuesday.

    Args:
        random_values: The run's random values.
        calendar: The calendar, for business days.
        batch_id_column: The name of the column holding the batch ID, such as
            `batch_id`.
        batch_date: Column of the batches' Eastern dates.

    Returns:
        A `date` column expression.
    """
    business_days = random_values.choose_weighted(
        batch_id_column, "settlement_days", SETTLEMENT_DAY_SHARES
    ).cast("int")
    return calendar.add_business_days(batch_date, business_days)


def _is_settled() -> Column:
    """Check whether a payment settles: only the `captured` path does (SRC-3.5).

    Returns:
        A `boolean` column expression.
    """
    return F.col("path") == PaymentPath.CAPTURED


def _round_to_cent(amount: Column) -> Column:
    """Round a DECIMAL amount half up to the cent (SRC-5.4).

    Args:
        amount: A `decimal` column expression.

    Returns:
        A `decimal(18,2)` column expression.
    """
    return F.round(amount, 2).cast(_MONEY_TYPE)
