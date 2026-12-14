import math
from collections.abc import Callable
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame

from corvella.generator.business_rules.payment_path_format import (
    CAPTURE_COLUMN_TYPES,
    PATH_COLUMN_TYPES,
    SETTLEMENT_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.business_rules.settlement import SettlementBuilder
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

SPREAD_STANDARD_DEVIATIONS = 4
"""Width of a share's allowed range, in standard deviations."""

SETTLEMENT_INPUT_COLUMN_TYPES = {
    **{
        column_name: PAYMENT_COLUMN_TYPES[column_name]
        for column_name in ("payment_id", "card_type", "sequence_number")
    },
    **PATH_COLUMN_TYPES,
    **{
        column_name: CAPTURE_COLUMN_TYPES[column_name]
        for column_name in ("captured_amount", "batch_id", "batch_date")
    },
}
"""The columns the settlement step reads."""


def make_settlement_input(
    make_table: Callable[..., DataFrame],
    rows: list[dict[str, Any]],
    column_types: dict[str, Any] | None = None,
) -> DataFrame:
    """Make captured payments, each row's missing columns taking a default.

    Each payment is in its own batch, of merchant number `position`, unless the
    row gives `batch_id`.
    """
    rows_with_defaults = []
    for position, row in enumerate(rows, start=1):
        batch_date = row.get("batch_date", date(2026, 8, 14))
        rows_with_defaults.append(
            {
                "payment_id": f"pay_{position}",
                "sequence_number": position,
                "card_type": "credit",
                "path": PaymentPath.CAPTURED.value,
                "captured_amount": Decimal("100.00"),
                "batch_id": f"bat_{batch_date:%Y%m%d}_{position:05d}",
                **row,
                "batch_date": batch_date,
            }
        )
    return make_table(column_types or SETTLEMENT_INPUT_COLUMN_TYPES, rows_with_defaults)


def get_next_business_day(on_date: date) -> date:
    """Return the first business day after a date (Monday to Friday)."""
    next_day = on_date + timedelta(days=1)
    while next_day.weekday() >= 5:
        next_day += timedelta(days=1)
    return next_day


def has_valid_luhn_digit(number: str) -> bool:
    """Check a number's last digit against the Luhn (mod 10) algorithm."""
    digit_sum = 0
    for position, digit in enumerate(reversed(number)):
        value = int(digit)
        if position % 2 == 1:
            value = value * 2 - 9 if value > 4 else value * 2
        digit_sum += value
    return digit_sum % 10 == 0


class TestSettlementBuilder:
    """Tests of SettlementBuilder: settlement date, acquirer reference and fees."""

    def test_build_settlement_only_captured_path(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-3.5: only the captured path settles; voided payments never do."""
        for row in month_payment_path_rows:
            is_settled = row["path"] == PaymentPath.CAPTURED
            for column_name in SETTLEMENT_COLUMN_TYPES:
                assert (row[column_name] is not None) == is_settled, (column_name, row)

    def test_build_settlement_date(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
        month_payment_path_rows: list[Any],
    ) -> None:
        """SRC-5.2: Friday's, Saturday's and Sunday's batches settle on Monday or
        Tuesday; a batch settles whole; 80% of batches settle on the first
        business day."""
        weekend_batches = [
            {"batch_date": batch_date}
            for batch_date in (date(2026, 8, 14), date(2026, 8, 15), date(2026, 8, 16))
            for _ in range(20)
        ]
        settled = (
            SettlementBuilder(month_scenario, month_calendar)
            .build_settlement(make_settlement_input(make_table, weekend_batches))
            .collect()
        )
        assert {row["settlement_date"] for row in settled} == {
            date(2026, 8, 17),
            date(2026, 8, 18),
        }
        settlement_dates_by_batch: dict[str, set[date]] = {}
        for row in month_payment_path_rows:
            if row["settlement_date"] is None:
                continue
            settlement_dates_by_batch.setdefault(row["batch_id"], set()).add(
                row["settlement_date"]
            )
        second_day_count = 0
        for batch_id, settlement_dates in settlement_dates_by_batch.items():
            assert len(settlement_dates) == 1, (batch_id, settlement_dates)
            batch_date = datetime.strptime(batch_id[4:12], "%Y%m%d").date()
            first_day = get_next_business_day(batch_date)
            second_day = get_next_business_day(first_day)
            assert settlement_dates <= {first_day, second_day}, batch_id
            second_day_count += second_day in settlement_dates
        batch_count = len(settlement_dates_by_batch)
        spread = SPREAD_STANDARD_DEVIATIONS * math.sqrt(batch_count * 0.2 * 0.8)
        assert abs(second_day_count - batch_count * 0.2) <= spread

    def test_build_settlement_acquirer_reference(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-5.3, SRC-L.1: 23 digits with the settlement date and a valid Luhn
        check digit, one per settled sale, unique."""
        references = []
        for row in month_payment_path_rows:
            reference = row["acquirer_reference"]
            if reference is None:
                continue
            settlement_date = row["settlement_date"]
            assert len(reference) == 23 and reference.isdigit(), reference
            assert reference[:7] == "2469216", reference
            assert reference[7:11] == (
                f"{settlement_date.year % 10}{settlement_date.timetuple().tm_yday:03d}"
            ), (reference, settlement_date)
            assert has_valid_luhn_digit(reference), reference
            references.append(reference)
        assert len(set(references)) == len(references)

    def test_build_settlement_fees(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-5.4, SRC-C.7: interchange by card type, network 0.14%, acquirer
        0.20%, each rounded half up to the cent; net is the amount less the fees,
        negative on a $0.10 debit sale (decision O)."""
        payments = make_settlement_input(
            make_table,
            [
                {"card_type": "credit"},
                {"card_type": "debit"},
                {"card_type": "prepaid"},
                {"card_type": "credit", "captured_amount": Decimal("25.00")},
                {"card_type": "debit", "captured_amount": Decimal("0.10")},
            ],
        )
        settled = (
            SettlementBuilder(month_scenario, month_calendar)
            .build_settlement(payments)
            .orderBy("sequence_number")
            .collect()
        )
        fees = [
            (
                row["interchange_fee"],
                row["network_fee"],
                row["acquirer_fee"],
                row["net_amount"],
            )
            for row in settled
        ]
        assert fees == [
            (Decimal("2.10"), Decimal("0.14"), Decimal("0.20"), Decimal("97.56")),
            (Decimal("0.95"), Decimal("0.14"), Decimal("0.20"), Decimal("98.71")),
            (Decimal("1.65"), Decimal("0.14"), Decimal("0.20"), Decimal("98.01")),
            (Decimal("0.60"), Decimal("0.04"), Decimal("0.05"), Decimal("24.31")),
            (Decimal("0.15"), Decimal("0.00"), Decimal("0.00"), Decimal("-0.05")),
        ]

    def test_summarize_settlement_counts(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """The report's line on the hand-made month."""
        report = SettlementBuilder(month_scenario, month_calendar).summarize_settlement(
            month_payment_paths
        )
        assert report.title == "settlement report"
        assert report.list_lines() == [
            "batches settled the second business day: 242 (expected 259, range 201 "
            "to 317) ok"
        ]

    def test_build_settlement_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """Payments without captured_amount are rejected, naming the column."""
        column_types = {
            column_name: column_type
            for column_name, column_type in SETTLEMENT_INPUT_COLUMN_TYPES.items()
            if column_name != "captured_amount"
        }
        payments = make_settlement_input(make_table, [{}], column_types)
        with pytest.raises(KeyError, match="captured_amount"):
            SettlementBuilder(month_scenario, month_calendar).build_settlement(payments)

    def test_build_settlement_unknown_card_type_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """A settled payment of a card type without an interchange fee stops the
        job, naming the card type and the payment."""
        payments = make_settlement_input(make_table, [{"card_type": "corporate"}])
        with pytest.raises(
            SparkRuntimeException,
            match="no interchange fee for card type corporate of payment pay_1",
        ):
            SettlementBuilder(month_scenario, month_calendar).build_settlement(
                payments
            ).collect()
