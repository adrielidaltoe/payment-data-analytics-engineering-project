import re
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame

from corvella.generator.business_rules.captures import CaptureBuilder
from corvella.generator.business_rules.payment_path_format import (
    CAPTURE_COLUMN_TYPES,
    PATH_COLUMN_TYPES,
    PATHS_WITH_VOID,
    PaymentPath,
)
from corvella.generator.business_rules.payment_paths import PaymentPathAssigner
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.business_rules.voids import VoidBuilder
from corvella.generator.core.calendar import EASTERN_TIME_ZONE, BusinessCalendar
from corvella.generator.scenario import GenerationScenario

VOID_INPUT_COLUMN_TYPES = {
    **{
        column_name: PAYMENT_COLUMN_TYPES[column_name]
        for column_name in ("payment_id", "event_ts", "amount", "sequence_number")
    },
    **PATH_COLUMN_TYPES,
    **{
        column_name: CAPTURE_COLUMN_TYPES[column_name]
        for column_name in (
            "capture_due_ts",
            "capture_ts",
            "captured_amount",
            "batch_date",
        )
    },
}
"""The columns the void step reads."""


EASTERN = ZoneInfo(EASTERN_TIME_ZONE)


def get_batch_close(batch_date: date) -> datetime:
    """Return the UTC time of a batch's 23:00 Eastern close."""
    eastern_close = datetime.combine(batch_date, time(23), EASTERN)
    return eastern_close.astimezone(UTC)


def make_void_input(
    make_table: Callable[..., DataFrame], row: dict[str, Any]
) -> DataFrame:
    """Make one voided payment, its missing columns taking a default."""
    return make_table(
        VOID_INPUT_COLUMN_TYPES,
        [
            {
                "payment_id": "pay_A",
                "amount": Decimal("45.00"),
                "sequence_number": 1,
                "captured_amount": Decimal("49.95"),
                **row,
            }
        ],
    )


@pytest.fixture(scope="module")
def void_rows(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_payments: DataFrame,
) -> Iterator[list[Any]]:
    """Return the hand-made month's voided payments after the void step, hidden
    columns included, collected."""
    payments_with_paths = PaymentPathAssigner(month_scenario).assign_paths(month_payments)
    payments_with_captures = CaptureBuilder(
        month_scenario, month_calendar
    ).build_captures(payments_with_paths)
    yield (
        VoidBuilder(month_scenario, month_calendar)
        .build_voids(payments_with_captures)
        .where("void_id is not null")
        .collect()
    )


class TestVoidBuilder:
    """Tests of VoidBuilder: the void of each voided payment and the report."""

    def test_build_voids_columns_follow_path(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-G.1: the void columns are filled on the two void paths only."""
        for row in month_payment_path_rows:
            is_voided = row["path"] in PATHS_WITH_VOID
            for column_name in ("void_id", "void_ts", "void_amount", "void_reason"):
                assert (row[column_name] is not None) == is_voided, (column_name, row)

    def test_build_voids_before_capture(self, void_rows: list[Any]) -> None:
        """SRC-3.2, SRC-3.4: voided from the authorization up to the time it would
        have been captured, for the authorized amount, out of stock or cancelled."""
        before = [
            row for row in void_rows if row["path"] == PaymentPath.VOIDED_BEFORE_CAPTURE
        ]
        assert before
        for row in before:
            assert row["event_ts"] <= row["void_ts"] < row["capture_due_ts"], row
            assert row["capture_id"] is None, row
            assert row["void_amount"] == row["amount"], row
            assert row["void_reason"] in ("out_of_stock", "order_cancelled"), row
        assert {row["void_reason"] for row in before} == {
            "out_of_stock",
            "order_cancelled",
        }

    def test_build_voids_after_capture(self, void_rows: list[Any]) -> None:
        """SRC-3.3, SRC-3.4, SRC-G.3: voided from the capture, the same Eastern day
        and before its batch's 23:00 close, for the captured amount, wrong amount
        or duplicate."""
        after = [
            row for row in void_rows if row["path"] == PaymentPath.VOIDED_AFTER_CAPTURE
        ]
        assert after
        for row in after:
            batch_close = get_batch_close(row["batch_date"])
            capture_ts = row["capture_ts"].astimezone(UTC)
            void_ts = row["void_ts"].astimezone(UTC)
            assert capture_ts <= void_ts < batch_close, row
            assert void_ts.astimezone(EASTERN).date() == (
                capture_ts.astimezone(EASTERN).date()
            ), row
            assert row["void_amount"] == row["captured_amount"], row
            assert row["void_reason"] in ("wrong_amount", "duplicate_charge"), row
        assert {row["void_reason"] for row in after} == {
            "wrong_amount",
            "duplicate_charge",
        }

    @pytest.mark.parametrize(
        ("capture_ts", "batch_date", "window_end"),
        [
            (
                datetime(2026, 8, 15, 3, 40, 5, tzinfo=UTC),
                date(2026, 8, 15),
                datetime(2026, 8, 15, 4, 0, 0, tzinfo=UTC),
            ),
            (
                datetime(2026, 8, 15, 2, 59, 59, tzinfo=UTC),
                date(2026, 8, 14),
                datetime(2026, 8, 15, 3, 0, 0, tzinfo=UTC),
            ),
        ],
        ids=["captured_after_close", "captured_one_second_before_close"],
    )
    def test_build_voids_after_capture_same_day_before_batch_close(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
        capture_ts: datetime,
        batch_date: date,
        window_end: datetime,
    ) -> None:
        """SRC-3.3, SRC-G.3: a capture at 23:40 Eastern, in the next day's batch, is
        voided before midnight Eastern; one at 22:59:59 in its own second."""
        payments = make_void_input(
            make_table,
            {
                "event_ts": capture_ts,
                "path": PaymentPath.VOIDED_AFTER_CAPTURE.value,
                "capture_due_ts": capture_ts,
                "capture_ts": capture_ts,
                "batch_date": batch_date,
            },
        )
        row = (
            VoidBuilder(month_scenario, month_calendar).build_voids(payments).collect()[0]
        )
        assert capture_ts <= row["void_ts"].astimezone(UTC) < window_end
        assert row["void_amount"] == Decimal("49.95")

    def test_build_voids_empty_window_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """A void before capture whose capture was due at the authorization's own
        second has no time to happen: the job stops, naming the payment."""
        authorized_at = datetime(2026, 8, 14, 15, 0, tzinfo=UTC)
        payments = make_void_input(
            make_table,
            {
                "event_ts": authorized_at,
                "path": PaymentPath.VOIDED_BEFORE_CAPTURE.value,
                "capture_due_ts": authorized_at,
            },
        )
        with pytest.raises(
            SparkRuntimeException, match="payment pay_A has no time left to be voided"
        ):
            VoidBuilder(month_scenario, month_calendar).build_voids(payments).collect()

    def test_build_voids_ids_unique_and_formatted(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-C.12: void IDs are void_ and 10 characters, and unique."""
        void_ids = [row["void_id"] for row in month_payment_path_rows if row["void_id"]]
        assert void_ids
        assert len(set(void_ids)) == len(void_ids)
        for void_id in void_ids:
            assert re.fullmatch(r"void_[0-9A-Z]{10}", void_id), void_id

    def test_summarize_voids_counts(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """The report's line on the hand-made month."""
        report = VoidBuilder(month_scenario, month_calendar).summarize_voids(
            month_payment_paths, 31
        )
        assert report.title == "voids report"
        assert report.list_lines() == [
            "voids per day: 3.3 over 31 days (the spec's 3.6 a day at this scale)"
        ]

    def test_summarize_voids_no_days_reports_zero(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """A table covering no day reports 0 voids a day."""
        report = VoidBuilder(month_scenario, month_calendar).summarize_voids(
            month_payment_paths.limit(0), 0
        )
        assert report.info_lines[0].startswith("voids per day: 0.0 over 0 days")

    def test_build_voids_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """Payments without the hidden capture columns, such as capture_due_ts, are
        rejected."""
        with pytest.raises(KeyError, match="capture_due_ts"):
            VoidBuilder(month_scenario, month_calendar).build_voids(month_payment_paths)
