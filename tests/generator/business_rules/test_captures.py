import math
import re
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame
from pyspark.sql.types import TimestampType

from corvella.generator.business_rules.captures import (
    CaptureBuilder,
    get_batch_date,
)
from corvella.generator.business_rules.payment_path_format import (
    CAPTURE_DUE_TS_COLUMN,
    PATH_COLUMN_TYPES,
    PATHS_WITH_CAPTURE,
    PaymentPath,
)
from corvella.generator.business_rules.payment_paths import PaymentPathAssigner
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

SPREAD_STANDARD_DEVIATIONS = 4
"""Width of a share's allowed range, in standard deviations."""

CAPTURE_INPUT_COLUMN_TYPES = {
    **{
        column_name: PAYMENT_COLUMN_TYPES[column_name]
        for column_name in (
            "payment_id",
            "merchant_id",
            "event_ts",
            "amount",
            "segment",
            "sequence_number",
        )
    },
    **PATH_COLUMN_TYPES,
}
"""The columns the capture step reads."""


@pytest.fixture(scope="module")
def capture_rows(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_payments: DataFrame,
) -> Iterator[list[Any]]:
    """Return the hand-made month after the path and capture steps, hidden columns
    included, collected."""
    payments_with_paths = PaymentPathAssigner(month_scenario).assign_paths(month_payments)
    yield (
        CaptureBuilder(month_scenario, month_calendar)
        .build_captures(payments_with_paths)
        .collect()
    )


def make_capture_input(
    make_table: Callable[..., DataFrame], event_ts: datetime, segment: str = "retail"
) -> DataFrame:
    """Make one captured payment authorized at `event_ts` (UTC)."""
    return make_table(
        CAPTURE_INPUT_COLUMN_TYPES,
        [
            {
                "payment_id": "pay_A",
                "merchant_id": "mer_00412",
                "event_ts": event_ts,
                "amount": Decimal("10.00"),
                "segment": segment,
                "sequence_number": 1,
                "path": PaymentPath.CAPTURED.value,
            }
        ],
    )


class TestCaptureBuilder:
    """Tests of CaptureBuilder: each payment's capture, batch and the report."""

    def test_build_captures_columns_follow_path(self, capture_rows: list[Any]) -> None:
        """SRC-G.1, SRC-2.2: the capture columns are filled on the paths with a
        capture only, and capture_due_ts also on voided_before_capture."""
        capture_columns = (
            "capture_id",
            "capture_ts",
            "captured_amount",
            "capture_type",
            "batch_id",
            "batch_date",
        )
        for row in capture_rows:
            has_capture = row["path"] in PATHS_WITH_CAPTURE
            for column_name in capture_columns:
                assert (row[column_name] is not None) == has_capture, (column_name, row)
            has_due_time = has_capture or (
                row["path"] == PaymentPath.VOIDED_BEFORE_CAPTURE
            )
            assert (row[CAPTURE_DUE_TS_COLUMN] is not None) == has_due_time, row

    def test_build_captures_timing_by_segment(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-2.3: subscriptions and retail are captured in the authorization's
        second, e-commerce 1 second to 5 days later, restaurants 1 second to 6
        hours later."""
        longest_wait = {
            "subscriptions": timedelta(0),
            "retail": timedelta(0),
            "ecommerce": timedelta(days=5),
            "restaurants": timedelta(hours=6),
        }
        for row in month_payment_path_rows:
            if row["capture_ts"] is None:
                continue
            wait = row["capture_ts"] - row["event_ts"]
            if longest_wait[row["segment"]] == timedelta(0):
                assert wait == timedelta(0), row
                continue
            assert timedelta(seconds=1) <= wait <= longest_wait[row["segment"]], row

    def test_build_captures_amounts(self, month_payment_path_rows: list[Any]) -> None:
        """SRC-2.4, SRC-G.4, SRC-C.7: e-commerce about 3% partial, for 10% to 90%
        of the amount; restaurants full with a tip of up to 25%; the others the
        amount; all positive, with two decimals."""
        captured = [row for row in month_payment_path_rows if row["capture_id"]]
        ecommerce = [row for row in captured if row["segment"] == "ecommerce"]
        partial = [row for row in ecommerce if row["capture_type"] == "partial"]
        share_spread = SPREAD_STANDARD_DEVIATIONS * math.sqrt(
            len(ecommerce) * 0.03 * 0.97
        )
        assert abs(len(partial) - len(ecommerce) * 0.03) <= share_spread
        for row in captured:
            amount = row["amount"]
            captured_amount = row["captured_amount"]
            assert captured_amount > 0, row
            assert captured_amount.as_tuple().exponent == -2, row
            if row["capture_type"] == "partial":
                assert row["segment"] == "ecommerce", row
                assert amount * Decimal("0.10") - Decimal("0.01") <= captured_amount
                assert captured_amount <= amount * Decimal("0.90") + Decimal("0.01")
                continue
            assert row["capture_type"] == "full", row
            if row["segment"] == "restaurants":
                assert amount <= captured_amount, row
                assert captured_amount <= amount * Decimal("1.25") + Decimal("0.01")
                continue
            assert captured_amount == amount, row
        tipped = [row for row in captured if row["segment"] == "restaurants"]
        assert any(row["captured_amount"] > row["amount"] for row in tipped)

    @pytest.mark.parametrize(
        ("event_ts", "batch_date"),
        [
            (datetime(2026, 8, 15, 2, 59, 59, tzinfo=UTC), date(2026, 8, 14)),
            (datetime(2026, 8, 15, 3, 0, 0, tzinfo=UTC), date(2026, 8, 15)),
            (datetime(2026, 1, 16, 3, 59, 59, tzinfo=UTC), date(2026, 1, 15)),
            (datetime(2026, 1, 16, 4, 0, 0, tzinfo=UTC), date(2026, 1, 16)),
        ],
        ids=["summer_22_59_59", "summer_23_00", "winter_22_59_59", "winter_23_00"],
    )
    def test_build_captures_batch_closes_at_23_eastern(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
        event_ts: datetime,
        batch_date: date,
    ) -> None:
        """SRC-G.3, SRC-C.12: a capture before 23:00 Eastern is in that day's batch,
        one at 23:00 in the next day's, in summer and winter time."""
        row = (
            CaptureBuilder(month_scenario, month_calendar)
            .build_captures(make_capture_input(make_table, event_ts))
            .collect()[0]
        )
        assert row["capture_ts"].astimezone(UTC) == event_ts
        assert row["batch_date"] == batch_date
        assert row["batch_id"] == f"bat_{batch_date:%Y%m%d}_00412"

    def test_build_captures_ids_unique_and_formatted(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-C.12: capture IDs are cap_ and 10 characters, and unique."""
        capture_ids = [
            row["capture_id"] for row in month_payment_path_rows if row["capture_id"]
        ]
        assert len(set(capture_ids)) == len(capture_ids)
        for capture_id in capture_ids:
            assert re.fullmatch(r"cap_[0-9A-Z]{10}", capture_id), capture_id

    def test_summarize_captures_counts(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """The report's lines on the hand-made month."""
        report = CaptureBuilder(month_scenario, month_calendar).summarize_captures(
            month_payment_paths, 31
        )
        assert report.title == "captures report"
        assert report.list_lines() == [
            "captures per day: 459 over 31 days (the spec's 453 a day at this scale)",
            "partial captures: 103 (expected 107, range 66 to 147) ok",
        ]

    def test_summarize_captures_no_days_reports_zero(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """A table covering no day reports 0 captures a day."""
        report = CaptureBuilder(month_scenario, month_calendar).summarize_captures(
            month_payment_paths.limit(0), 0
        )
        assert report.info_lines[0].startswith("captures per day: 0 over 0 days")

    def test_build_captures_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payments: DataFrame,
    ) -> None:
        """Payments without path (the assigner hasn't run) are rejected."""
        with pytest.raises(KeyError, match="path"):
            CaptureBuilder(month_scenario, month_calendar).build_captures(month_payments)

    def test_build_captures_unknown_segment_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """A captured payment of a segment without a capture delay stops the job."""
        payments = make_capture_input(
            make_table, datetime(2026, 8, 14, 15, 0, tzinfo=UTC), segment="travel"
        )
        with pytest.raises(
            SparkRuntimeException, match="no capture delay for segment travel"
        ):
            CaptureBuilder(month_scenario, month_calendar).build_captures(
                payments
            ).collect()


class TestGetBatchDate:
    """Tests of get_batch_date: the batch an event joins, shared by captures and
    refunds."""

    @pytest.mark.parametrize(
        ("event_ts", "batch_date"),
        [
            (datetime(2026, 3, 18, 2, 59, 59, tzinfo=UTC), date(2026, 3, 17)),
            (datetime(2026, 3, 18, 3, 0, 0, tzinfo=UTC), date(2026, 3, 18)),
        ],
        ids=["22_59_59", "23_00"],
    )
    def test_get_batch_date_closes_at_23_eastern(
        self,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
        event_ts: datetime,
        batch_date: date,
    ) -> None:
        """SRC-G.3, SRC-5.5: an event at 22:59:59 Eastern, such as a refund,
        joins that day's batch; one at 23:00 the next day's."""
        events = make_table({"event_ts": TimestampType()}, [{"event_ts": event_ts}])
        row = events.select(
            get_batch_date(month_calendar, events["event_ts"]).alias("batch_date")
        ).collect()[0]
        assert row["batch_date"] == batch_date
