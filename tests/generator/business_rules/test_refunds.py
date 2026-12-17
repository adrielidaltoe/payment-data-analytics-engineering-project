import re
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import DataFrame

from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.business_rules.refunds import (
    REFUND_COLUMN_TYPES,
    RefundBuilder,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

EASTERN = ZoneInfo("America/New_York")

ORDINARY_REASONS = {
    "customer_return",
    "duplicate_charge",
    "service_cancelled",
    "goodwill",
}

SUMMARY_PAYMENT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "payment_id",
        "event_ts",
        "path",
        "captured_amount",
        "settlement_date",
    )
}
"""The payments columns the refunds report reads."""

SUMMARY_REFUND_COLUMN_TYPES = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "refund_amount", "reason")
}
"""The refunds columns the refunds report reads."""


@pytest.fixture(scope="module")
def month_refunds(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_payment_paths: DataFrame,
) -> Iterator[DataFrame]:
    """Return the hand-made month's refunds, cached."""
    refunds = (
        RefundBuilder(month_scenario, month_calendar)
        .build_refunds(month_payment_paths)
        .cache()
    )
    yield refunds
    refunds.unpersist()


@pytest.fixture(scope="module")
def refund_rows(month_refunds: DataFrame) -> list[Any]:
    """Return the hand-made month's refunds, collected."""
    return month_refunds.collect()


@pytest.fixture(scope="module")
def payment_rows_by_id(month_payment_path_rows: list[Any]) -> dict[str, Any]:
    """Return the hand-made month's payments, by payment ID."""
    return {row["payment_id"]: row for row in month_payment_path_rows}


@pytest.fixture(scope="module")
def refunds_by_payment(refund_rows: list[Any]) -> dict[str, list[Any]]:
    """Return the hand-made month's refunds by payment, in time order."""
    grouped: dict[str, list[Any]] = {}
    for row in refund_rows:
        grouped.setdefault(row["payment_id"], []).append(row)
    for refunds in grouped.values():
        refunds.sort(key=lambda refund: refund["refund_ts"])
    return grouped


def get_eastern_date(timestamp: datetime) -> date:
    """Return the US Eastern date of a timestamp Spark collected."""
    return timestamp.astimezone(EASTERN).date()


def make_summary_input(
    make_table: Callable[..., DataFrame],
    payment_rows: list[dict[str, Any]],
    refund_rows: list[dict[str, Any]],
) -> tuple[DataFrame, DataFrame]:
    """Make hand-made refunds and the payments they refund."""
    return (
        make_table(SUMMARY_REFUND_COLUMN_TYPES, refund_rows),
        make_table(SUMMARY_PAYMENT_COLUMN_TYPES, payment_rows),
    )


SETTLED_PAYMENT = {
    "payment_id": "pay_A",
    "event_ts": datetime(2026, 3, 10, 15, 0, tzinfo=UTC),
    "path": PaymentPath.CAPTURED.value,
    "captured_amount": Decimal("65.00"),
    "settlement_date": date(2026, 3, 12),
}
"""A settled $65.00 payment, as the refunds report reads it."""


class TestRefundBuilder:
    """Tests of RefundBuilder: the ordinary refunds and the refunds report."""

    def test_build_refunds_columns_in_order(self, month_refunds: DataFrame) -> None:
        """The refunds table has the columns of REFUND_COLUMN_TYPES, in order."""
        assert [
            (field.name, field.dataType) for field in month_refunds.schema.fields
        ] == list(REFUND_COLUMN_TYPES.items())

    def test_build_refunds_only_settled_payments(
        self, refund_rows: list[Any], payment_rows_by_id: dict[str, Any]
    ) -> None:
        """SRC-4.2: every refund is of a payment on the captured path, with a
        settlement date; no declined, expired or voided payment has one."""
        assert refund_rows
        for row in refund_rows:
            payment = payment_rows_by_id[row["payment_id"]]
            assert payment["path"] == PaymentPath.CAPTURED, row
            assert payment["settlement_date"] is not None, row
            assert row["merchant_id"] == payment["merchant_id"], row

    def test_build_refunds_after_settlement(
        self,
        refunds_by_payment: dict[str, list[Any]],
        payment_rows_by_id: dict[str, Any],
    ) -> None:
        """SRC-4.3, SRC-4.4, SRC-G.1: a first refund is 1 to 30 Eastern days after
        its payment's settlement date; a second one 1 to 30 days after the first."""
        for payment_id, refunds in refunds_by_payment.items():
            assert len(refunds) <= 2, payment_id
            start_date = payment_rows_by_id[payment_id]["settlement_date"]
            for refund in refunds:
                refund_date = get_eastern_date(refund["refund_ts"])
                delay_days = (refund_date - start_date).days
                assert 1 <= delay_days <= 30, refund
                start_date = refund_date

    def test_build_refunds_amounts_within_captured(
        self,
        refunds_by_payment: dict[str, list[Any]],
        payment_rows_by_id: dict[str, Any],
    ) -> None:
        """SRC-4.4, SRC-G.4: a full refund is the captured amount, a partial one
        10% to 90% of it; a second refund 10% to 100% of what the first left; a
        payment's refunds add up to at most the captured amount; every amount is
        positive, with two decimals."""
        for payment_id, refunds in refunds_by_payment.items():
            captured_amount = payment_rows_by_id[payment_id]["captured_amount"]
            first_amount = refunds[0]["refund_amount"]
            for refund in refunds:
                assert refund["refund_amount"] > 0, refund
                assert refund["refund_amount"].as_tuple().exponent == -2, refund
            total_amount = sum(refund["refund_amount"] for refund in refunds)
            assert total_amount <= captured_amount, payment_id
            if first_amount == captured_amount:
                assert len(refunds) == 1, payment_id
                continue
            assert captured_amount * Decimal("0.10") - Decimal("0.01") <= first_amount
            assert first_amount <= captured_amount * Decimal("0.90") + Decimal("0.01")
            if len(refunds) == 1:
                continue
            amount_left = captured_amount - first_amount
            second_amount = refunds[1]["refund_amount"]
            assert amount_left * Decimal("0.10") - Decimal("0.01") <= second_amount
            assert second_amount <= amount_left, payment_id

    def test_build_refunds_ids_unique(self, refund_rows: list[Any]) -> None:
        """SRC-C.12: refund IDs are ref_ and 10 characters, and unique, the second
        refunds' included."""
        refund_ids = [row["refund_id"] for row in refund_rows]
        assert len(set(refund_ids)) == len(refund_ids)
        for refund_id in refund_ids:
            assert re.fullmatch(r"ref_[0-9A-Z]{10}", refund_id), refund_id

    def test_build_refunds_ordinary_reasons(self, refund_rows: list[Any]) -> None:
        """SRC-4.1: each reason is one of the four ordinary ones, never
        dispute_alert, and every one is used."""
        assert {row["reason"] for row in refund_rows} == ORDINARY_REASONS

    def test_build_refunds_settles_with_merchant_batch(
        self,
        refund_rows: list[Any],
        month_payment_path_rows: list[Any],
    ) -> None:
        """SRC-5.5, SRC-G.3, SRC-5.2: a refund joins its merchant's batch of the
        Eastern day it's issued, the next day's at 23:00 or later, and settles
        on the same date as that batch's sales."""
        sale_settlement_dates = {
            row["batch_id"]: row["settlement_date"]
            for row in month_payment_path_rows
            if row["settlement_date"] is not None
        }
        shared_batch_count = 0
        for row in refund_rows:
            eastern_ts = row["refund_ts"].astimezone(EASTERN)
            batch_date = eastern_ts.date() + timedelta(days=eastern_ts.hour >= 23)
            assert row["batch_id"] == (
                f"bat_{batch_date:%Y%m%d}_{row['merchant_id'][4:]}"
            ), row
            assert 1 <= (row["settlement_date"] - batch_date).days <= 6, row
            if row["batch_id"] in sale_settlement_dates:
                shared_batch_count += 1
                assert row["settlement_date"] == sale_settlement_dates[row["batch_id"]]
        assert shared_batch_count > 0

    def test_build_refunds_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """Payments without settlement_date are rejected, naming the column."""
        with pytest.raises(KeyError, match="settlement_date"):
            RefundBuilder(month_scenario, month_calendar).build_refunds(
                month_payment_paths.drop("settlement_date")
            )

    def test_summarize_refunds_counts(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_refunds: DataFrame,
        month_payment_paths: DataFrame,
    ) -> None:
        """SRC-4.3, SRC-4.4: the report's lines on the hand-made month."""
        report = RefundBuilder(month_scenario, month_calendar).summarize_refunds(
            month_refunds, month_payment_paths
        )
        assert report.title == "refunds report"
        assert report.list_lines() == [
            "refunds per day: 13.2 over 31 days (the spec's 14.0 a day at this "
            "scale, alert refunds included)",
            "refunded payments: 403 (expected 426, range 345 to 507) ok",
            "partial refunds: 123 (expected 128, range 83 to 173) ok",
            "second refunds: 7 (expected 13, range 0 to 27) ok",
        ]

    def test_summarize_refunds_ignores_alert_refunds_in_shares(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
        month_refunds: DataFrame,
        refund_rows: list[Any],
        month_payment_path_rows: list[Any],
        month_payment_paths: DataFrame,
    ) -> None:
        """SRC-4.3, SRC-4.4: a dispute_alert refund joined into the table counts in
        the daily rate, but the refunded, partial and second refunds count the
        ordinary refunds alone."""
        refunded_ids = {row["payment_id"] for row in refund_rows}
        payment = next(
            row
            for row in month_payment_path_rows
            if row["settlement_date"] is not None
            and row["payment_id"] not in refunded_ids
        )
        alert_refund = make_table(
            REFUND_COLUMN_TYPES,
            [
                {
                    "refund_id": "ref_ALERT00001",
                    "payment_id": payment["payment_id"],
                    "merchant_id": payment["merchant_id"],
                    "refund_ts": datetime(2026, 3, 25, 15, 0, tzinfo=UTC),
                    "refund_amount": payment["captured_amount"],
                    "reason": "dispute_alert",
                    "batch_id": "bat_20260325_00101",
                    "settlement_date": date(2026, 3, 26),
                }
            ],
        )
        report = RefundBuilder(month_scenario, month_calendar).summarize_refunds(
            month_refunds.unionByName(alert_refund), month_payment_paths
        )
        assert report.list_lines()[1:] == [
            "refunded payments: 403 (expected 426, range 345 to 507) ok",
            "partial refunds: 123 (expected 128, range 83 to 173) ok",
            "second refunds: 7 (expected 13, range 0 to 27) ok",
        ]
        assert report.list_lines()[0].startswith("refunds per day: 13.3 over 31 days")

    def test_summarize_refunds_beyond_captured_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-4.4: refunds adding up to more than the captured amount stop the
        run, with the counts."""
        refunds, payments = make_summary_input(
            make_table,
            [SETTLED_PAYMENT],
            [
                {
                    "payment_id": "pay_A",
                    "refund_amount": Decimal("40.00"),
                    "reason": "goodwill",
                },
                {
                    "payment_id": "pay_A",
                    "refund_amount": Decimal("25.01"),
                    "reason": "goodwill",
                },
            ],
        )
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the refunds table's payments refunded beyond their captured "
                "amount: 1, expected 0"
            ),
        ):
            RefundBuilder(month_scenario, month_calendar).summarize_refunds(
                refunds, payments
            )

    def test_summarize_refunds_unsettled_payment_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-4.2: a refund of an expired payment stops the run, with the counts."""
        expired_payment = {
            **SETTLED_PAYMENT,
            "path": PaymentPath.EXPIRED.value,
            "captured_amount": None,
            "settlement_date": None,
        }
        refunds, payments = make_summary_input(
            make_table,
            [expired_payment],
            [
                {
                    "payment_id": "pay_A",
                    "refund_amount": Decimal("10.00"),
                    "reason": "goodwill",
                }
            ],
        )
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the refunds table's refunds of unsettled payments: 1, expected 0"
            ),
        ):
            RefundBuilder(month_scenario, month_calendar).summarize_refunds(
                refunds, payments
            )
