import math
from collections import Counter
from collections.abc import Callable
from typing import Any

import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame

from corvella.generator.business_rules.payment_path_format import PaymentPath
from corvella.generator.business_rules.payment_paths import PaymentPathAssigner
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.scenario import GenerationScenario

SPREAD_STANDARD_DEVIATIONS = 4
"""Width of a share's allowed range, in standard deviations."""

ASSIGNER_COLUMN_TYPES = {
    column_name: PAYMENT_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "segment", "channel", "status")
}
"""The payments columns the assigner reads."""


def assert_share_close(count: int, total: int, share: float) -> None:
    """Assert that `count` of `total` is within 4 standard deviations of `share`."""
    spread = SPREAD_STANDARD_DEVIATIONS * math.sqrt(total * share * (1 - share))
    assert abs(count - total * share) <= spread, (count, total, share)


def count_approved_paths(
    rows: list[Any], segments: tuple[str, ...] | None = None, channel: str | None = None
) -> tuple[Counter[str], int]:
    """Count the paths of the approved rows, optionally of some segments or a channel."""
    selected = [
        row
        for row in rows
        if row["status"] == "approved"
        and (segments is None or row["segment"] in segments)
        and (channel is None or row["channel"] == channel)
    ]
    return Counter(row["path"] for row in selected), len(selected)


class TestPaymentPathAssigner:
    """Tests of PaymentPathAssigner: the path of each payment and its report."""

    def test_assign_paths_declined_get_declined(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-G.1: a declined payment ends there; an approved one takes another path."""
        for row in month_payment_path_rows:
            is_declined_path = row["path"] == PaymentPath.DECLINED
            assert is_declined_path == (row["status"] == "declined"), row

    def test_assign_paths_shares(self, month_payment_path_rows: list[Any]) -> None:
        """SRC-1.9, SRC-3.2, SRC-3.3: expired 0.5% of approved, voided before capture
        1% of approved e-commerce and restaurants, voided after capture 0.5% of
        approved card-present."""
        all_paths, approved = count_approved_paths(month_payment_path_rows)
        before_paths, before_total = count_approved_paths(
            month_payment_path_rows, segments=("ecommerce", "restaurants")
        )
        after_paths, after_total = count_approved_paths(
            month_payment_path_rows, channel="card_present"
        )
        assert_share_close(all_paths[PaymentPath.EXPIRED], approved, 0.005)
        assert_share_close(
            before_paths[PaymentPath.VOIDED_BEFORE_CAPTURE], before_total, 0.01
        )
        assert_share_close(
            after_paths[PaymentPath.VOIDED_AFTER_CAPTURE], after_total, 0.005
        )

    def test_assign_paths_void_paths_only_where_allowed(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-3.2, SRC-3.3: voids before capture only for e-commerce and
        restaurants; voids after capture only for card-present payments."""
        for row in month_payment_path_rows:
            if row["path"] == PaymentPath.VOIDED_BEFORE_CAPTURE:
                assert row["segment"] in ("ecommerce", "restaurants"), row
            if row["path"] == PaymentPath.VOIDED_AFTER_CAPTURE:
                assert row["channel"] == "card_present", row

    def test_summarize_paths_counts(
        self, month_scenario: GenerationScenario, month_payment_paths: DataFrame
    ) -> None:
        """The report's lines on the hand-made month."""
        report = PaymentPathAssigner(month_scenario).summarize_paths(month_payment_paths)
        assert report.title == "payment paths report"
        assert report.list_lines() == [
            "expired: 70 (expected 72, range 38 to 106) ok",
            "voided before capture: 76 (expected 72, range 38 to 105) ok",
            "voided after capture: 27 (expected 32, range 10 to 55) ok",
        ]

    def test_assign_paths_missing_column_raises_error(
        self, month_scenario: GenerationScenario, month_payments: DataFrame
    ) -> None:
        """Payments without status are rejected, naming the column."""
        with pytest.raises(KeyError, match="status"):
            PaymentPathAssigner(month_scenario).assign_paths(
                month_payments.drop("status")
            )

    def test_assign_paths_unknown_status_raises_error(
        self, month_scenario: GenerationScenario, make_table: Callable[..., DataFrame]
    ) -> None:
        """A status other than approved or declined stops the job, naming it."""
        payments = make_table(
            ASSIGNER_COLUMN_TYPES,
            [
                {
                    "payment_id": "pay_A",
                    "segment": "retail",
                    "channel": "card_present",
                    "status": "pending",
                }
            ],
        )
        with pytest.raises(
            SparkRuntimeException, match="unknown status pending of payment pay_A"
        ):
            PaymentPathAssigner(month_scenario).assign_paths(payments).collect()
