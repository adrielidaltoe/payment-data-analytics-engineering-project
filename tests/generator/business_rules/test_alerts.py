import math
import re
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.arrival_policy import NetworkBatchFiles
from corvella.generator.business_rules.alerts import (
    ALERT_BATCH_HOURS,
    ALERT_COLUMN_TYPES,
    ALERT_SHARE,
    CHARGEBACK_SHARE,
    REFUNDED_SHARE,
    AlertBuilder,
)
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

SPREAD_STANDARD_DEVIATIONS = 4
"""Width of a share's allowed range, in standard deviations."""

SHARE_PAYMENT_COUNT = 200_000
"""Hand-made eligible payments in the shares test: about 180 alerts."""

REFUND_KEY_COLUMN_TYPES = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "reason")
}
"""The refunds columns the alert step and report read."""

SUMMARY_ALERT_COLUMN_TYPES = {
    column_name: ALERT_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "outcome", "chargeback_date")
}
"""The alerts columns the alerts report reads."""

SUMMARY_PAYMENT_COLUMN_TYPES = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "event_ts", "path", "settlement_date")
}
"""The payments columns the alerts report reads."""

SETTLED_PAYMENT = {
    "payment_id": "pay_A",
    "event_ts": datetime(2026, 3, 10, 15, 0, tzinfo=UTC),
    "path": PaymentPath.CAPTURED.value,
    "settlement_date": date(2026, 3, 12),
}
"""A settled payment, as the alerts report reads it."""

EXPIRED_ALERT = {"payment_id": "pay_A", "outcome": "expired"}
"""An expired alert without a chargeback, as the alerts report reads it."""


@pytest.fixture(scope="module")
def month_refunds(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_payment_paths: DataFrame,
) -> Iterator[DataFrame]:
    """Return the hand-made month's ordinary refunds, cached."""
    refunds = (
        RefundBuilder(month_scenario, month_calendar)
        .build_refunds(month_payment_paths)
        .cache()
    )
    yield refunds
    refunds.unpersist()


@pytest.fixture(scope="module")
def month_alerts(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_payment_paths: DataFrame,
    month_refunds: DataFrame,
) -> Iterator[DataFrame]:
    """Return the hand-made month's alerts, cached."""
    alerts = (
        AlertBuilder(month_scenario, month_calendar)
        .build_alerts(month_payment_paths, month_refunds)
        .cache()
    )
    yield alerts
    alerts.unpersist()


@pytest.fixture(scope="module")
def alert_rows(month_alerts: DataFrame) -> list[Any]:
    """Return the hand-made month's alerts, collected."""
    return month_alerts.collect()


@pytest.fixture(scope="module")
def alert_refund_rows(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_alerts: DataFrame,
) -> list[Any]:
    """Return the hand-made month's alert refunds, collected."""
    return (
        AlertBuilder(month_scenario, month_calendar)
        .build_alert_refunds(month_alerts)
        .collect()
    )


@pytest.fixture(scope="module")
def payment_rows_by_id(month_payment_path_rows: list[Any]) -> dict[str, Any]:
    """Return the hand-made month's payments, by payment ID."""
    return {row["payment_id"]: row for row in month_payment_path_rows}


def get_eastern_date(timestamp: datetime) -> date:
    """Return the US Eastern date of a timestamp Spark collected."""
    return timestamp.astimezone(EASTERN).date()


def make_eligible_payments(
    spark: SparkSession,
    payment_count: int,
    settlement_date: date = date(2026, 3, 11),
) -> DataFrame:
    """Make settled payments without a refund, sold on 10 March 2026, with only
    the columns the alert step reads."""
    return spark.range(payment_count).select(
        F.concat(F.lit("pay_"), F.col("id").cast("string")).alias("payment_id"),
        F.lit("mer_00412").alias("merchant_id"),
        F.lit(datetime(2026, 3, 10, 15, 0, tzinfo=UTC)).alias("event_ts"),
        F.lit("visa").alias("card_brand"),
        F.lit(PaymentPath.CAPTURED.value).alias("path"),
        F.lit(Decimal("50.00")).cast("decimal(18,2)").alias("captured_amount"),
        F.lit(settlement_date).alias("settlement_date"),
        F.lit("24692166229000012345671").alias("acquirer_reference"),
        (F.col("id") + 1).alias("sequence_number"),
    )


def assert_share(actual_count: int, chance_count: int, share: float) -> None:
    """Assert a count is within 4 standard deviations of its share."""
    spread = SPREAD_STANDARD_DEVIATIONS * math.sqrt(chance_count * share * (1 - share))
    assert abs(actual_count - chance_count * share) <= spread, (
        actual_count,
        chance_count * share,
    )


class TestAlertBuilder:
    """Tests of AlertBuilder: the alerts, their refunds and the alerts report."""

    def test_build_alerts_columns_in_order(self, month_alerts: DataFrame) -> None:
        """The alerts table has the columns of ALERT_COLUMN_TYPES, in order."""
        assert [
            (field.name, field.dataType) for field in month_alerts.schema.fields
        ] == list(ALERT_COLUMN_TYPES.items())

    def test_build_alerts_only_settled_unrefunded_payments(
        self,
        alert_rows: list[Any],
        payment_rows_by_id: dict[str, Any],
        month_refunds: DataFrame,
    ) -> None:
        """SRC-4.2, SRC-4.4: every alert is on a payment on the captured path,
        with a settlement date and no ordinary refund; at most one alert per
        payment."""
        assert alert_rows
        refunded_ids = {row["payment_id"] for row in month_refunds.collect()}
        alerted_ids = [row["payment_id"] for row in alert_rows]
        assert len(set(alerted_ids)) == len(alerted_ids)
        for row in alert_rows:
            payment = payment_rows_by_id[row["payment_id"]]
            assert payment["path"] == PaymentPath.CAPTURED, row
            assert payment["settlement_date"] is not None, row
            assert row["payment_id"] not in refunded_ids, row
            assert row["merchant_id"] == payment["merchant_id"], row

    def test_build_alerts_received_age(
        self, alert_rows: list[Any], payment_rows_by_id: dict[str, Any]
    ) -> None:
        """SRC-7.2: an alert arrives 1 to 60 Eastern days after the sale, after
        its settlement date, at one of the batches of 02, 08, 14 and 20 UTC."""
        for row in alert_rows:
            payment = payment_rows_by_id[row["payment_id"]]
            received_date = get_eastern_date(row["received_ts"])
            sale_date = get_eastern_date(payment["event_ts"])
            assert 1 <= (received_date - sale_date).days <= 60, row
            assert received_date > payment["settlement_date"], row
            received_utc = row["received_ts"].astimezone(UTC)
            assert received_utc.hour in ALERT_BATCH_HOURS, row
            assert (received_utc.minute, received_utc.second) == (0, 0), row

    def test_build_alerts_refunded_timing(self, alert_rows: list[Any]) -> None:
        """SRC-7.3: a refunded alert's refund is 24 to 72 hours after it arrives;
        alert_refunded comes in the first batch at or after the refund; no
        expiry and no chargeback."""
        refunded = [row for row in alert_rows if row["outcome"] == "refunded"]
        assert refunded
        for row in refunded:
            delay = row["refund_ts"] - row["received_ts"]
            assert timedelta(hours=24) <= delay <= timedelta(hours=72), row
            batch_wait = row["refunded_ts"] - row["refund_ts"]
            assert timedelta(0) <= batch_wait < timedelta(hours=6), row
            assert row["refunded_ts"].astimezone(UTC).hour in ALERT_BATCH_HOURS, row
            assert row["refunded_ts"].astimezone(UTC).minute == 0, row
            assert row["expired_ts"] is None, row
            assert row["chargeback_date"] is None, row

    def test_build_alerts_expired_timing(self, alert_rows: list[Any]) -> None:
        """SRC-7.4: an expired alert expires exactly 72 hours after it arrives;
        its chargeback, when it has one, is 3 to 20 days after the expiry's
        Eastern date; no refund."""
        expired = [row for row in alert_rows if row["outcome"] == "expired"]
        assert expired
        for row in expired:
            assert row["expired_ts"] - row["received_ts"] == timedelta(hours=72), row
            assert row["refund_ts"] is None, row
            assert row["refunded_ts"] is None, row
            if row["chargeback_date"] is None:
                continue
            expiry_date = get_eastern_date(row["expired_ts"])
            assert 3 <= (row["chargeback_date"] - expiry_date).days <= 20, row
        assert any(row["chargeback_date"] for row in expired)

    def test_build_alerts_shares(
        self,
        spark: SparkSession,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-7.2, SRC-7.3, SRC-7.4: about ALERT_SHARE of eligible sales get an
        alert, about 60% of alerts are refunded, and about 80% of expired ones
        become a chargeback."""
        payments = make_eligible_payments(spark, SHARE_PAYMENT_COUNT)
        no_refunds = make_table(REFUND_KEY_COLUMN_TYPES, [])
        rows = (
            AlertBuilder(month_scenario, month_calendar)
            .build_alerts(payments, no_refunds)
            .select("outcome", "chargeback_date")
            .collect()
        )
        refunded_count = sum(row["outcome"] == "refunded" for row in rows)
        expired_count = len(rows) - refunded_count
        chargeback_count = sum(row["chargeback_date"] is not None for row in rows)
        assert_share(len(rows), SHARE_PAYMENT_COUNT, ALERT_SHARE)
        assert_share(refunded_count, len(rows), REFUNDED_SHARE)
        assert_share(chargeback_count, expired_count, CHARGEBACK_SHARE)

    def test_build_alerts_batch_times_match_network_batch_files(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_alerts: DataFrame,
    ) -> None:
        """SRC-7.3, SRC-7.4, SRC-F.1: received_ts, refunded_ts and expired_ts are
        the batch times NetworkBatchFiles gives with ALERT_BATCH_HOURS, so the
        alerts table agrees with the files task 21 writes."""
        policy = NetworkBatchFiles(
            month_scenario,
            month_calendar,
            "early_alerts",
            "alert_ts",
            ALERT_BATCH_HOURS,
            is_business_days_only=False,
        )
        rows = month_alerts.select(
            "received_ts",
            policy.get_batch_time(F.col("received_ts")).alias("received_batch"),
            "refunded_ts",
            F.when(
                F.col("refund_ts").isNotNull(),
                policy.get_batch_time(F.col("refund_ts")),
            ).alias("refund_batch"),
            "expired_ts",
            F.when(
                F.col("expired_ts").isNotNull(),
                policy.get_batch_time(F.col("expired_ts")),
            ).alias("expired_batch"),
        ).collect()
        assert any(row["refunded_ts"] for row in rows)
        for row in rows:
            assert row["received_ts"] == row["received_batch"], row
            assert row["refunded_ts"] == row["refund_batch"], row
            assert row["expired_ts"] == row["expired_batch"], row

    def test_build_alerts_settled_too_late_raises_error(
        self,
        spark: SparkSession,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-7.2: an alerted payment settled 61 days after its sale leaves no
        day for an alert within 60 days, and stops the job naming the payment.
        About 18 of the 20,000 payments are alerted."""
        payments = make_eligible_payments(spark, 20_000, date(2026, 5, 10))
        alerts = AlertBuilder(month_scenario, month_calendar).build_alerts(
            payments, make_table(REFUND_KEY_COLUMN_TYPES, [])
        )
        with pytest.raises(
            SparkRuntimeException,
            match=r"payment pay_\d+ settled on 2026-05-10, too late for an alert "
            r"within 60 days",
        ):
            alerts.collect()

    def test_build_alerts_network_amount_reference(
        self, alert_rows: list[Any], payment_rows_by_id: dict[str, Any]
    ) -> None:
        """SRC-7.1: an alert's network is its payment's card brand, its amount
        the captured amount, its acquirer reference the payment's."""
        for row in alert_rows:
            payment = payment_rows_by_id[row["payment_id"]]
            assert row["network"] == payment["card_brand"], row
            assert row["network"] in {"visa", "mastercard"}, row
            assert row["amount"] == payment["captured_amount"], row
            assert row["acquirer_reference"] == payment["acquirer_reference"], row

    def test_build_alerts_ids_unique(self, alert_rows: list[Any]) -> None:
        """SRC-C.12: alert IDs are alr_ and 10 characters, and unique."""
        alert_ids = [row["alert_id"] for row in alert_rows]
        assert len(set(alert_ids)) == len(alert_ids)
        for alert_id in alert_ids:
            assert re.fullmatch(r"alr_[0-9A-Z]{10}", alert_id), alert_id

    def test_build_alerts_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
        month_refunds: DataFrame,
    ) -> None:
        """Payments without acquirer_reference are rejected, naming the column."""
        with pytest.raises(KeyError, match="acquirer_reference"):
            AlertBuilder(month_scenario, month_calendar).build_alerts(
                month_payment_paths.drop("acquirer_reference"), month_refunds
            )

    def test_build_alert_refunds_columns_and_values(
        self,
        alert_rows: list[Any],
        alert_refund_rows: list[Any],
        month_refunds: DataFrame,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_alerts: DataFrame,
    ) -> None:
        """SRC-4.5, SRC-C.12: one refund per refunded alert, in the refunds
        table's columns, for the alert's amount at its refund time, with
        reason dispute_alert and a ref_ ID no ordinary refund has."""
        alert_refunds = AlertBuilder(month_scenario, month_calendar).build_alert_refunds(
            month_alerts
        )
        assert [
            (field.name, field.dataType) for field in alert_refunds.schema.fields
        ] == list(REFUND_COLUMN_TYPES.items())
        refunded_alerts = {
            row["payment_id"]: row for row in alert_rows if row["outcome"] == "refunded"
        }
        assert {row["payment_id"] for row in alert_refund_rows} == set(refunded_alerts)
        assert len(alert_refund_rows) == len(refunded_alerts)
        ordinary_ids = {row["refund_id"] for row in month_refunds.collect()}
        for row in alert_refund_rows:
            alert = refunded_alerts[row["payment_id"]]
            assert row["refund_amount"] == alert["amount"], row
            assert row["refund_ts"] == alert["refund_ts"], row
            assert row["reason"] == "dispute_alert", row
            assert row["merchant_id"] == alert["merchant_id"], row
            assert re.fullmatch(r"ref_[0-9A-Z]{10}", row["refund_id"]), row
            assert row["refund_id"] not in ordinary_ids, row

    def test_build_alert_refunds_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_alerts: DataFrame,
    ) -> None:
        """Alerts without refund_ts are rejected, naming the column."""
        with pytest.raises(KeyError, match="refund_ts"):
            AlertBuilder(month_scenario, month_calendar).build_alert_refunds(
                month_alerts.drop("refund_ts")
            )

    def test_build_alert_refunds_settles_with_merchant_batch(
        self, alert_refund_rows: list[Any]
    ) -> None:
        """SRC-5.5: an alert refund joins its merchant's batch of the Eastern day
        it's issued, the next day's at 23:00 or later, and settles 1 or 2
        business days later."""
        assert alert_refund_rows
        for row in alert_refund_rows:
            eastern_ts = row["refund_ts"].astimezone(EASTERN)
            batch_date = eastern_ts.date() + timedelta(days=eastern_ts.hour >= 23)
            assert row["batch_id"] == (
                f"bat_{batch_date:%Y%m%d}_{row['merchant_id'][4:]}"
            ), row
            assert 1 <= (row["settlement_date"] - batch_date).days <= 4, row
            assert row["settlement_date"].weekday() < 5, row

    def test_summarize_alerts_counts(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_alerts: DataFrame,
        month_payment_paths: DataFrame,
        month_refunds: DataFrame,
    ) -> None:
        """SRC-7.2, SRC-7.3, SRC-7.4: the report's lines on the hand-made month."""
        report = AlertBuilder(month_scenario, month_calendar).summarize_alerts(
            month_alerts, month_payment_paths, month_refunds
        )
        assert report.title == "alerts report"
        assert report.list_lines() == [
            "alerts per day: 0.5 over 31 days (the spec's 0.4 a day at this scale)",
            "alerts: 15 (expected 12, range 0 to 27) ok",
            "refunded alerts: 8 (expected 9, range 1 to 17) ok",
            "chargebacks after expired alerts: 6 (expected 6, range 1 to 10) ok",
        ]

    def test_summarize_alerts_unsettled_payment_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-4.2: an alert on an expired payment stops the run, with the counts."""
        expired_payment = {
            **SETTLED_PAYMENT,
            "path": PaymentPath.EXPIRED.value,
            "settlement_date": None,
        }
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the alerts table's alerts on unsettled payments: 1, expected 0"
            ),
        ):
            AlertBuilder(month_scenario, month_calendar).summarize_alerts(
                make_table(SUMMARY_ALERT_COLUMN_TYPES, [EXPIRED_ALERT]),
                make_table(SUMMARY_PAYMENT_COLUMN_TYPES, [expired_payment]),
                make_table(REFUND_KEY_COLUMN_TYPES, []),
            )

    def test_summarize_alerts_refunded_payment_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-4.4: an alert on a payment with an ordinary refund stops the run,
        with the counts."""
        with pytest.raises(
            ValueError,
            match=re.escape(
                "the alerts table's alerts on refunded payments: 1, expected 0"
            ),
        ):
            AlertBuilder(month_scenario, month_calendar).summarize_alerts(
                make_table(SUMMARY_ALERT_COLUMN_TYPES, [EXPIRED_ALERT]),
                make_table(SUMMARY_PAYMENT_COLUMN_TYPES, [SETTLED_PAYMENT]),
                make_table(
                    REFUND_KEY_COLUMN_TYPES,
                    [{"payment_id": "pay_A", "reason": "goodwill"}],
                ),
            )
