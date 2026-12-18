import math
import re
from collections import Counter
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.business_rules.alerts import ALERT_COLUMN_TYPES
from corvella.generator.business_rules.disputes import (
    ALERT_ORIGIN,
    CATEGORY_SHARES_BY_SEGMENT,
    DISPUTE_BATCH_HOURS,
    DISPUTE_COLUMN_TYPES,
    HIGHEST_PARTIAL_SHARE,
    LOWEST_PARTIAL_SHARE,
    PARTIAL_CHANCE_BY_CATEGORY,
    SALE_ORIGIN,
    UNMATCHED_REFERENCE_SHARE,
    DisputeBuilder,
)
from corvella.generator.business_rules.payment_path_format import PaymentPath
from corvella.generator.business_rules.payments import RISK_SCORE_MEAN
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.identifiers import IdFactory
from corvella.generator.reference.seed_reader import REASON_CATEGORIES, ReasonCode
from corvella.generator.scenario import GenerationScenario

EASTERN = ZoneInfo("America/New_York")

SPREAD_STANDARD_DEVIATIONS = 4

SHARE_ROW_COUNT = 20_000

FIRST_SALE_DATE = date(2026, 3, 1)


def get_eastern_date(timestamp: datetime) -> date:
    """Return the US Eastern date of a timestamp Spark collected."""
    return timestamp.astimezone(EASTERN).date()


def assert_share(actual_count: int, chance_count: int, share: float) -> None:
    """Assert a count is within 4 standard deviations of its share."""
    spread = SPREAD_STANDARD_DEVIATIONS * math.sqrt(chance_count * share * (1 - share))
    assert abs(actual_count - chance_count * share) <= spread, (
        actual_count,
        chance_count * share,
    )


def is_luhn_valid(digits: str) -> bool:
    """Check a number's last digit is its Luhn check digit."""
    digit_sum = 0
    for position, digit in enumerate(reversed(digits)):
        value = int(digit)
        if position % 2 == 1:
            value = value * 2 - 9 if value > 4 else value * 2
        digit_sum += value
    return digit_sum % 10 == 0


def make_disputed_sales(
    spark: SparkSession,
    calendar: BusinessCalendar,
    row_count: int,
    segment: str = "ecommerce",
    risk_score: str = "0.1200",
    days_of_sales: int = 31,
) -> DataFrame:
    """Make disputed sales with the columns the builder's steps read: sold at
    15:00 UTC on one of the first `days_of_sales` days of March 2026, settled
    the next business day, visa and mastercard alternating."""
    sale_date = F.date_add(
        F.lit(FIRST_SALE_DATE), (F.col("id") % days_of_sales).cast("int")
    )
    settlement_date = calendar.add_business_days(sale_date, 1)
    sequence_number = F.col("id") + 1_000
    return spark.range(row_count).select(
        "id",
        F.concat(F.lit("pay_"), F.col("id").cast("string")).alias("payment_id"),
        F.lit("mer_00412").alias("merchant_id"),
        F.timestamp_seconds(
            F.unix_date(sale_date).cast("bigint") * 86_400 + 15 * 3_600
        ).alias("event_ts"),
        F.when(F.col("id") % 2 == 0, F.lit("visa"))
        .otherwise(F.lit("mastercard"))
        .alias("card_brand"),
        F.lit(Decimal(risk_score)).cast("decimal(5,4)").alias("risk_score"),
        F.lit(segment).alias("segment"),
        F.lit(Decimal("80.00")).cast("decimal(18,2)").alias("captured_amount"),
        F.lit(Decimal("80.00")).cast("decimal(18,2)").alias("full_amount"),
        settlement_date.alias("settlement_date"),
        IdFactory()
        .build_acquirer_reference(settlement_date, sequence_number)
        .alias("acquirer_reference"),
        sequence_number.alias("sequence_number"),
        F.lit(SALE_ORIGIN).alias("origin"),
        F.timestamp_seconds(
            (F.unix_date(sale_date).cast("bigint") + 20) * 86_400 + 14 * 3_600
        ).alias("received_ts"),
    )


def get_expected_category_shares(segment: str) -> dict[str, float]:
    """Return a segment's category shares at a risk score of 0.12."""
    weights = dict(CATEGORY_SHARES_BY_SEGMENT[segment])
    weights["fraud"] *= 0.12 / RISK_SCORE_MEAN
    total_weight = sum(weights.values())
    return {category: weight / total_weight for category, weight in weights.items()}


@pytest.fixture(scope="module")
def dispute_rows(month_disputes: DataFrame) -> list[Any]:
    """Return the hand-made month's disputes, collected."""
    return month_disputes.collect()


@pytest.fixture(scope="module")
def share_builder(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    reason_codes: tuple[ReasonCode, ...],
) -> DisputeBuilder:
    """Return a builder for the steps run on hand-made rows."""
    return DisputeBuilder(month_scenario, month_calendar, reason_codes)


@pytest.fixture(scope="module")
def reasoned_rows(
    spark: SparkSession, month_calendar: BusinessCalendar, share_builder: DisputeBuilder
) -> list[Any]:
    """Return 20,000 hand-made disputes per segment with their reason drawn."""
    disputed_sales = None
    for segment in CATEGORY_SHARES_BY_SEGMENT:
        segment_sales = make_disputed_sales(
            spark, month_calendar, SHARE_ROW_COUNT, segment
        ).withColumn("payment_id", F.concat(F.col("payment_id"), F.lit(f"_{segment}")))
        disputed_sales = (
            segment_sales
            if disputed_sales is None
            else disputed_sales.unionByName(segment_sales)
        )
    assert disputed_sales is not None
    return (
        share_builder._add_reason(disputed_sales)
        .select("segment", "card_brand", "reason_category", "reason_code")
        .collect()
    )


class TestDisputeBuilder:
    """Tests of DisputeBuilder: the disputes and the disputes report."""

    def test_build_disputes_columns_in_order(self, month_disputes: DataFrame) -> None:
        """The disputes table has the columns of DISPUTE_COLUMN_TYPES, in order."""
        assert month_disputes.columns == list(DISPUTE_COLUMN_TYPES)
        for field in month_disputes.schema.fields:
            assert field.dataType == DISPUTE_COLUMN_TYPES[field.name], field.name

    def test_build_disputes_only_eligible_sales(
        self,
        dispute_rows: list[Any],
        month_payment_path_rows: list[Any],
        month_all_refunds: DataFrame,
        month_alerts: DataFrame,
    ) -> None:
        """SRC-6.4: every sale dispute is on a settled payment, not fully
        refunded and without an alert (decision H1); a payment has at most one
        dispute."""
        payments_by_id = {row["payment_id"]: row for row in month_payment_path_rows}
        refunded_amounts: Counter[str] = Counter()
        for refund in month_all_refunds.select("payment_id", "refund_amount").collect():
            refunded_amounts[refund["payment_id"]] += refund["refund_amount"]
        alerted_payments = {
            row["payment_id"] for row in month_alerts.select("payment_id").collect()
        }
        sale_disputes = [row for row in dispute_rows if row["origin"] == SALE_ORIGIN]

        assert sale_disputes
        for dispute in sale_disputes:
            payment = payments_by_id[dispute["payment_id"]]
            assert payment["path"] == PaymentPath.CAPTURED
            assert payment["settlement_date"] is not None
            assert refunded_amounts[dispute["payment_id"]] < payment["captured_amount"]
            assert dispute["payment_id"] not in alerted_payments
            assert dispute["captured_amount"] == payment["captured_amount"]
            assert dispute["merchant_id"] == payment["merchant_id"]
        payment_ids = [row["payment_id"] for row in dispute_rows]
        assert len(payment_ids) == len(set(payment_ids))

    def test_add_received_ts_delay_shares(
        self,
        spark: SparkSession,
        month_calendar: BusinessCalendar,
        share_builder: DisputeBuilder,
    ) -> None:
        """SRC-6.5: 1 to 120 days after the sale, about 60% within 30 days
        (a little less, as weekends past day 30 roll to day 31 or 32) and 85%
        within 60; always after the settlement date (decision J1), on a business
        day, at 14, 16, 18 or 20 UTC."""
        rows = (
            share_builder._add_received_ts(
                make_disputed_sales(spark, month_calendar, SHARE_ROW_COUNT).drop(
                    "received_ts"
                )
            )
            .select("event_ts", "settlement_date", "received_ts")
            .collect()
        )
        delays = []
        for row in rows:
            received_date = get_eastern_date(row["received_ts"])
            delays.append((received_date - get_eastern_date(row["event_ts"])).days)
            assert received_date > row["settlement_date"]
            assert received_date.weekday() < 5
            assert row["received_ts"].astimezone(UTC).hour in DISPUTE_BATCH_HOURS
            assert row["received_ts"].astimezone(UTC).minute == 0

        assert min(delays) >= 1
        assert max(delays) <= 120
        within_30_share = sum(delay <= 30 for delay in delays) / len(delays)
        within_60_share = sum(delay <= 60 for delay in delays) / len(delays)
        assert 0.575 <= within_30_share <= 0.61
        assert 0.835 <= within_60_share <= 0.865

    def test_add_received_ts_weekend_near_window_end_rolls_back(
        self,
        spark: SparkSession,
        month_calendar: BusinessCalendar,
        share_builder: DisputeBuilder,
    ) -> None:
        """SRC-6.5: a sale of Friday 6 March 2026 reaches its 120th day on
        Saturday 4 July; a delay landing there rolls back to Friday 3 July
        (decision F1), which then gets about twice as many disputes as
        Thursday, and none arrives after the window."""
        rows = (
            share_builder._add_received_ts(
                make_disputed_sales(
                    spark, month_calendar, SHARE_ROW_COUNT * 2, days_of_sales=1
                )
                .withColumn("event_ts", F.lit(datetime(2026, 3, 6, 15, 0, tzinfo=UTC)))
                .drop("received_ts")
            )
            .select("received_ts")
            .collect()
        )
        received_dates = Counter(get_eastern_date(row["received_ts"]) for row in rows)
        sale_date = date(2026, 3, 6)
        window_end = sale_date + timedelta(days=120)

        assert window_end.weekday() == 5
        assert max(received_dates) == window_end - timedelta(days=1)
        assert (
            received_dates[window_end - timedelta(days=1)]
            > 1.5 * received_dates[window_end - timedelta(days=2)]
        )

    def test_add_reason_category_mix_by_segment(self, reasoned_rows: list[Any]) -> None:
        """SRC-6.7: each segment's categories follow decision D1's shares:
        e-commerce mostly fraud and merchandise_not_received, subscriptions
        mostly subscription_cancelled, restaurants and retail mostly
        processing_error and fraud."""
        for segment in CATEGORY_SHARES_BY_SEGMENT:
            counts = Counter(
                row["reason_category"]
                for row in reasoned_rows
                if row["segment"] == segment
            )
            for category, share in get_expected_category_shares(segment).items():
                assert_share(counts[category], SHARE_ROW_COUNT, share)

    def test_add_reason_code_of_network_and_category(
        self, reasoned_rows: list[Any], reason_codes: tuple[ReasonCode, ...]
    ) -> None:
        """SRC-6.7: every code is in the seed, of the dispute's network and
        category, and each network's codes of a category are all used."""
        seed_codes = {
            (code.network, code.reason_category, code.reason_code)
            for code in reason_codes
        }
        used_codes = {
            (row["card_brand"], row["reason_category"], row["reason_code"])
            for row in reasoned_rows
        }

        assert used_codes <= seed_codes
        assert used_codes == seed_codes

    def test_add_reason_fraud_has_higher_risk_score(
        self,
        spark: SparkSession,
        month_calendar: BusinessCalendar,
        share_builder: DisputeBuilder,
    ) -> None:
        """SRC-1.8: the fraud weight grows with the risk score (decision E1), so
        fraud disputes have a higher mean risk score than the others."""
        disputed_sales = make_disputed_sales(
            spark, month_calendar, SHARE_ROW_COUNT
        ).withColumn(
            "risk_score",
            ((F.col("id") % 50) / 100 + 0.005).cast("decimal(5,4)"),
        )
        rows = (
            share_builder._add_reason(disputed_sales)
            .select("reason_category", "risk_score")
            .collect()
        )
        fraud_scores = [
            row["risk_score"] for row in rows if row["reason_category"] == "fraud"
        ]
        other_scores = [
            row["risk_score"] for row in rows if row["reason_category"] != "fraud"
        ]

        assert sum(fraud_scores) / len(fraud_scores) > Decimal("1.5") * (
            sum(other_scores) / len(other_scores)
        )

    def test_add_amount_partial_amounts(
        self,
        spark: SparkSession,
        month_calendar: BusinessCalendar,
        share_builder: DisputeBuilder,
    ) -> None:
        """SRC-6.6: about 8% of sale disputes are partial, most of them
        processing_error; each is 10% to 90% of the captured amount, in cents;
        an alert chargeback is never partial."""
        others = [
            category for category in REASON_CATEGORIES if category != "processing_error"
        ]
        category = F.when(F.col("id") % 100 < 14, F.lit("processing_error"))
        for position, other in enumerate(others):
            category = category.when(F.col("id") % 4 == position, F.lit(other))
        disputes = (
            make_disputed_sales(spark, month_calendar, SHARE_ROW_COUNT + 2_000)
            .withColumn("reason_category", category)
            .withColumn(
                "origin",
                F.when(F.col("id") < SHARE_ROW_COUNT, F.lit(SALE_ORIGIN)).otherwise(
                    F.lit(ALERT_ORIGIN)
                ),
            )
        )
        rows = (
            share_builder._add_amount(disputes)
            .select("origin", "reason_category", "captured_amount", "dispute_amount")
            .collect()
        )
        sale_rows = [row for row in rows if row["origin"] == SALE_ORIGIN]
        partial_rows = [
            row for row in sale_rows if row["dispute_amount"] != row["captured_amount"]
        ]
        processing_error_count = sum(
            row["reason_category"] == "processing_error" for row in sale_rows
        )
        expected_partial = (
            processing_error_count * PARTIAL_CHANCE_BY_CATEGORY["processing_error"]
            + (len(sale_rows) - processing_error_count)
            * PARTIAL_CHANCE_BY_CATEGORY["fraud"]
        )

        assert len(partial_rows) == pytest.approx(expected_partial, rel=0.15)
        assert 0.07 <= len(partial_rows) / len(sale_rows) <= 0.09
        assert (
            sum(row["reason_category"] == "processing_error" for row in partial_rows)
            > len(partial_rows) / 2
        )
        for row in partial_rows:
            share = row["dispute_amount"] / row["captured_amount"]
            assert Decimal(str(LOWEST_PARTIAL_SHARE)) - Decimal("0.0001") <= share
            assert share <= Decimal(str(HIGHEST_PARTIAL_SHARE)) + Decimal("0.0001")
            assert row["dispute_amount"] >= Decimal("0.01")
            assert row["dispute_amount"] == row["dispute_amount"].quantize(
                Decimal("0.01")
            )
        assert all(
            row["dispute_amount"] == row["captured_amount"]
            for row in rows
            if row["origin"] == ALERT_ORIGIN
        )

    def test_build_disputes_alert_chargebacks(
        self, dispute_rows: list[Any], month_alerts: DataFrame
    ) -> None:
        """SRC-7.4: each alert with a chargeback_date gets one dispute, in the
        first batch of that day or of the next business day, with the alert's
        amount, network and reference."""
        alerts_by_payment = {
            row["payment_id"]: row
            for row in month_alerts.where(F.col("chargeback_date").isNotNull()).collect()
        }
        alert_disputes = [row for row in dispute_rows if row["origin"] == ALERT_ORIGIN]

        assert alerts_by_payment
        assert {row["payment_id"] for row in alert_disputes} == set(alerts_by_payment)
        assert len(alert_disputes) == len(alerts_by_payment)
        for dispute in alert_disputes:
            alert = alerts_by_payment[dispute["payment_id"]]
            expected_date = alert["chargeback_date"]
            while expected_date.weekday() > 4:
                expected_date += timedelta(days=1)
            assert dispute["received_ts"].astimezone(UTC) == datetime.combine(
                expected_date, datetime.min.time(), UTC
            ) + timedelta(hours=DISPUTE_BATCH_HOURS[0])
            assert dispute["dispute_amount"] == alert["amount"]
            assert dispute["network"] == alert["network"]
            if not dispute["is_unmatched_reference"]:
                assert dispute["acquirer_reference"] == alert["acquirer_reference"]

    def test_add_network_reference_unmatched_references(
        self,
        spark: SparkSession,
        month_calendar: BusinessCalendar,
        share_builder: DisputeBuilder,
    ) -> None:
        """SRC-T.2: about 0.3% of disputes carry a reference that matches no
        sale: 23 digits with a valid check digit, the sale's one business day
        later (decision G1)."""
        disputes = make_disputed_sales(spark, month_calendar, SHARE_ROW_COUNT)
        sale_references = {
            row["acquirer_reference"]
            for row in disputes.select("acquirer_reference").collect()
        }
        rows = (
            share_builder._add_network_reference(disputes)
            .select(
                "network", "card_brand", "acquirer_reference", "is_unmatched_reference"
            )
            .collect()
        )
        flagged_rows = [row for row in rows if row["is_unmatched_reference"]]

        assert_share(len(flagged_rows), SHARE_ROW_COUNT, UNMATCHED_REFERENCE_SHARE)
        assert flagged_rows
        for row in flagged_rows:
            reference = row["acquirer_reference"]
            assert re.fullmatch(r"\d{23}", reference)
            assert is_luhn_valid(reference)
            assert reference not in sale_references
        assert all(
            row["acquirer_reference"] in sale_references
            for row in rows
            if not row["is_unmatched_reference"]
        )
        assert all(row["network"] == row["card_brand"] for row in rows)

    def test_build_disputes_ids_unique(self, dispute_rows: list[Any]) -> None:
        """SRC-C.12: dispute IDs are dsp_ and a 10-character code, unique."""
        dispute_ids = [row["dispute_id"] for row in dispute_rows]

        assert all(
            re.fullmatch(r"dsp_[0-9A-Z]{10}", dispute_id) for dispute_id in dispute_ids
        )
        assert len(dispute_ids) == len(set(dispute_ids))

    def test_build_disputes_same_inputs_same_disputes(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        reason_codes: tuple[ReasonCode, ...],
        dispute_rows: list[Any],
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_alerts: DataFrame,
        month_versions: DataFrame,
        month_drift_plans: DataFrame,
    ) -> None:
        """SRC-C.4: built again by another builder, from the payments split
        into other partitions, the disputes are the same."""
        rebuilt_rows = (
            DisputeBuilder(month_scenario, month_calendar, reason_codes)
            .build_disputes(
                month_payment_paths.repartition(5),
                month_all_refunds,
                month_alerts,
                month_versions,
                month_drift_plans,
            )
            .collect()
        )

        assert sorted(rebuilt_rows) == sorted(dispute_rows)

    def test_add_reason_no_valid_reason_code_stops_the_job(
        self,
        spark: SparkSession,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        reason_codes: tuple[ReasonCode, ...],
    ) -> None:
        without_mastercard_fraud = [
            code
            for code in reason_codes
            if not (code.network == "mastercard" and code.reason_category == "fraud")
        ]
        builder = DisputeBuilder(month_scenario, month_calendar, without_mastercard_fraud)
        disputes = builder._add_reason(
            make_disputed_sales(spark, month_calendar, 2_000).withColumn(
                "card_brand", F.lit("mastercard")
            )
        )

        with pytest.raises(
            SparkRuntimeException,
            match=r"no reason code of network mastercard for category fraud valid on "
            r"2026-\d\d-\d\d",
        ):
            disputes.collect()

    def test_build_alert_chargebacks_payment_missing_stops_the_job(
        self,
        share_builder: DisputeBuilder,
        make_table: Callable[..., DataFrame],
        month_payment_paths: DataFrame,
    ) -> None:
        alert = {
            "payment_id": "pay_missing",
            "amount": Decimal("10.00"),
            "chargeback_date": date(2026, 4, 1),
        }
        chargebacks = share_builder._build_alert_chargebacks(
            make_table({name: ALERT_COLUMN_TYPES[name] for name in alert}, [alert]),
            month_payment_paths,
        )

        with pytest.raises(
            SparkRuntimeException,
            match="alert chargeback of payment pay_missing has no row in the payments",
        ):
            chargebacks.collect()

    def test_build_disputes_missing_column_raises_error(
        self,
        share_builder: DisputeBuilder,
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_alerts: DataFrame,
        month_versions: DataFrame,
        month_drift_plans: DataFrame,
    ) -> None:
        with pytest.raises(KeyError, match="chargeback_date"):
            share_builder.build_disputes(
                month_payment_paths,
                month_all_refunds,
                month_alerts.drop("chargeback_date"),
                month_versions,
                month_drift_plans,
            )

    def test_create_window_within_second_band_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        reason_codes: tuple[ReasonCode, ...],
    ) -> None:
        short_window = GenerationScenario(
            start_date=month_scenario.start_date,
            end_date=month_scenario.end_date,
            scale=month_scenario.scale,
            seed=month_scenario.seed,
            dispute_window_days=60,
        )

        with pytest.raises(
            ValueError,
            match="dispute_window_days must be above 60 for the third delay band, got 60",
        ):
            DisputeBuilder(short_window, month_calendar, reason_codes)

    def test_summarize_disputes_counts(
        self,
        month_dispute_builder: DisputeBuilder,
        month_disputes: DataFrame,
        month_payment_paths: DataFrame,
    ) -> None:
        """SRC-6.4 to SRC-6.6, SRC-7.4, SRC-T.2, SRC-B.1: the report's lines on
        the hand-made month."""
        report = month_dispute_builder.summarize_disputes(
            month_disputes, month_payment_paths
        )

        assert report.title == "disputes report"
        assert report.list_lines() == [
            "disputes: 57 (51 sale, 6 alert); month's scale 0.002921",
            "month's target: 53.7 disputes over the sales of 2026-03-01 to 2026-03-31",
            "categories: 12 fraud, 12 merchandise_not_received, 5 not_as_described, "
            "12 subscription_cancelled, 16 processing_error",
            "mean risk score: fraud 0.24, others 0.05",
            "received within 30 days: 36 (expected 31, range 17 to 45) ok",
            "received within 60 days: 43 (expected 43, range 33 to 54) ok",
            "partial disputes: 5 (expected 6, range 0 to 15) ok",
            "unmatched references: 0 (expected 0, range 0 to 2) ok",
            "sale disputes: 51 (expected 48, range 20 to 75) ok",
            "alert chargebacks: 6 (expected 6) ok",
        ]

    def test_summarize_disputes_two_disputes_on_one_payment_raises_error(
        self,
        month_dispute_builder: DisputeBuilder,
        month_disputes: DataFrame,
        month_payment_paths: DataFrame,
    ) -> None:
        doubled_disputes = month_disputes.unionByName(
            month_disputes.orderBy("dispute_id").limit(1)
        )

        with pytest.raises(
            ValueError,
            match=r"the disputes table's payments disputed: \d+, expected \d+; a "
            r"payment has at most one dispute",
        ):
            month_dispute_builder.summarize_disputes(
                doubled_disputes, month_payment_paths
            )

    def test_summarize_disputes_unsettled_payment_raises_error(
        self,
        month_dispute_builder: DisputeBuilder,
        month_disputes: DataFrame,
        month_payment_paths: DataFrame,
    ) -> None:
        declined_payment_id = (
            month_payment_paths.where(F.col("path") == PaymentPath.DECLINED)
            .orderBy("payment_id")
            .first()["payment_id"]
        )
        disputes = month_disputes.unionByName(
            month_disputes.orderBy("dispute_id")
            .limit(1)
            .withColumn("payment_id", F.lit(declined_payment_id))
        )

        with pytest.raises(
            ValueError,
            match=r"disputes on unsettled payments: 1, expected 0; a dispute is only "
            r"on a settled sale",
        ):
            month_dispute_builder.summarize_disputes(disputes, month_payment_paths)

    def test_summarize_disputes_missing_alert_chargebacks_raises_error(
        self,
        month_dispute_builder: DisputeBuilder,
        month_disputes: DataFrame,
        month_payment_paths: DataFrame,
    ) -> None:
        with pytest.raises(
            ValueError,
            match=r"alert chargebacks: 0, expected \d+; each alert with a "
            r"chargeback_date gets one dispute",
        ):
            month_dispute_builder.summarize_disputes(
                month_disputes.where(F.col("origin") == SALE_ORIGIN), month_payment_paths
            )

    def test_summarize_disputes_before_build_raises_error(
        self,
        share_builder: DisputeBuilder,
        month_disputes: DataFrame,
        month_payment_paths: DataFrame,
    ) -> None:
        with pytest.raises(ValueError, match="no month calibrated yet"):
            share_builder.summarize_disputes(month_disputes, month_payment_paths)
