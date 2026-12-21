import math
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from statistics import NormalDist
from typing import Any

import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.business_rules.dispute_probability import (
    DISPUTE_PROBABILITY_COLUMN,
    SEGMENT_WEIGHTS,
    SETTLED_SALE_COLUMN_TYPES,
    TIER_WEIGHTS,
    TREND_END_RATE,
    TREND_RISE_END,
    TREND_RISE_START,
    TREND_START_RATE,
    DisputeProbability,
)
from corvella.generator.business_rules.merchant_changes import CHANGE_COLUMN_TYPES
from corvella.generator.business_rules.merchant_drift import (
    DISPUTE_DELAY_DAYS,
    DRIFT_PLAN_COLUMN_TYPES,
    DRIFT_START_RATE,
)
from corvella.generator.business_rules.merchants import SEGMENT_SHARES
from corvella.generator.business_rules.payments import (
    MEAN_TICKET_BY_SEGMENT,
    TICKET_SPREAD,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

VERSION_KEY_COLUMN_TYPES = {
    column_name: CHANGE_COLUMN_TYPES[column_name]
    for column_name in ("merchant_id", "updated_at", "risk_tier", "change_kind")
}

FIRST_VERSION_TS = datetime(2024, 7, 1, 4, 0, tzinfo=UTC)

DRIFTING_PLAN = {
    "merchant_id": "mer_drift",
    "drift_start_date": date(2026, 3, 10),
    "peak_date": date(2026, 5, 9),
    "peak_dispute_rate": Decimal("0.0100"),
    "watch_line_date": date(2026, 4, 1),
    "tier_raise_date": date(2026, 6, 8),
    "recovery_end_date": date(2026, 9, 1),
}


def make_sale(
    payment_id: str,
    merchant_id: str,
    sale_date: date,
    segment: str = "ecommerce",
    is_eligible: bool = True,
    captured_amount: Decimal | None = None,
) -> dict[str, Any]:
    """Make one settled sale, sold at 15:00 UTC (the same Eastern date).

    The amount defaults to the segment's mean ticket, so its amount factor is 1
    ($50 for a segment without one, which the tests of unknown segments use).
    """
    if captured_amount is None:
        captured_amount = Decimal(
            str(MEAN_TICKET_BY_SEGMENT.get(segment, 50.0))
        ).quantize(Decimal("0.01"))
    return {
        "payment_id": payment_id,
        "merchant_id": merchant_id,
        "event_ts": datetime.combine(sale_date, datetime.min.time(), UTC)
        + timedelta(hours=15),
        "segment": segment,
        "is_eligible": is_eligible,
        "captured_amount": captured_amount,
    }


def make_version(
    merchant_id: str,
    risk_tier: str = "medium",
    updated_at: datetime = FIRST_VERSION_TS,
    change_kind: str = "initial_extract",
) -> dict[str, Any]:
    """Make one merchant version with the columns the probability reads."""
    return {
        "merchant_id": merchant_id,
        "updated_at": updated_at,
        "risk_tier": risk_tier,
        "change_kind": change_kind,
    }


def get_trend_rate(sale_date: date) -> float:
    """Return the expected target of a sale: the trend DISPUTE_DELAY_DAYS later."""
    target_date = sale_date + timedelta(days=DISPUTE_DELAY_DAYS)
    rise_days = (TREND_RISE_END - TREND_RISE_START).days
    risen_share = min(max((target_date - TREND_RISE_START).days / rise_days, 0.0), 1.0)
    return TREND_START_RATE + (TREND_END_RATE - TREND_START_RATE) * risen_share


def collect_probabilities(eligible_sales: DataFrame) -> dict[str, float]:
    """Collect each sale's probability by payment ID."""
    return {
        row["payment_id"]: row[DISPUTE_PROBABILITY_COLUMN]
        for row in eligible_sales.collect()
    }


def get_merchant_factors(
    spark: SparkSession, probability: DisputeProbability, merchant_ids: list[str]
) -> dict[str, float]:
    """Return the dispute factor of each merchant."""
    merchants = spark.createDataFrame([(merchant_id,) for merchant_id in merchant_ids])
    rows = merchants.toDF("merchant_id").select(
        "merchant_id", probability.build_merchant_factor().alias("factor")
    )
    return {row["merchant_id"]: row["factor"] for row in rows.collect()}


@pytest.fixture
def dispute_probability(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> DisputeProbability:
    """Return a new probability step for the test month's scenario."""
    return DisputeProbability(month_scenario, month_calendar)


@pytest.fixture
def no_drift_plans(make_table: Callable[..., DataFrame]) -> DataFrame:
    """Return an empty drift plans table."""
    return make_table(DRIFT_PLAN_COLUMN_TYPES, [])


class TestDisputeProbability:
    """Tests of DisputeProbability: the targets, weights and calibration."""

    def test_add_dispute_probability_expected_count_meets_target(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-B.1, SRC-6.4: the eligible sales' probabilities, plus the alert
        chargebacks, add up to the targets of all the settled sales, the
        non-eligible ones included (decision I1); only eligible sales come back."""
        merchant_ids = [f"mer_{number:05d}" for number in range(1, 9)]
        segments = list(SEGMENT_WEIGHTS)
        sales = [
            make_sale(
                f"pay_{number}",
                merchant_ids[number % len(merchant_ids)],
                date(2026, 3, 1) + timedelta(days=number % 31),
                segments[number % len(segments)],
                is_eligible=number % 10 != 0,
            )
            for number in range(2_000)
        ]
        versions = [
            make_version(merchant_id, list(TIER_WEIGHTS)[position % 3])
            for position, merchant_id in enumerate(merchant_ids)
        ]
        drift_plan = {**DRIFTING_PLAN, "merchant_id": merchant_ids[0]}
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(VERSION_KEY_COLUMN_TYPES, versions),
            make_table(DRIFT_PLAN_COLUMN_TYPES, [drift_plan]),
            alert_chargeback_count=1,
        )
        probabilities = collect_probabilities(eligible_sales)
        target_count = sum(get_trend_rate(sale["event_ts"].date()) for sale in sales)
        totals = dispute_probability.get_month_totals()
        assert len(probabilities) == 1_800
        assert sum(probabilities.values()) + 1 == pytest.approx(target_count)
        assert totals.target_count == pytest.approx(target_count)
        assert totals.expected_sale_count == pytest.approx(sum(probabilities.values()))
        assert totals.sale_count_variance == pytest.approx(
            sum(value * (1 - value) for value in probabilities.values())
        )
        assert totals.first_sale_date == date(2026, 3, 1)
        assert totals.last_sale_date == date(2026, 3, 31)

    @pytest.mark.parametrize(
        ("sale_date", "expected_rate"),
        [
            (date(2025, 9, 15), TREND_START_RATE),
            (date(2025, 10, 1), TREND_START_RATE),
            (date(2026, 4, 1), 0.0031 + 0.0015 * 182 / 365),
            (date(2026, 10, 1), TREND_END_RATE),
            (date(2026, 10, 31), TREND_END_RATE),
        ],
    )
    def test_add_dispute_probability_trend_flat_then_rising(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
        sale_date: date,
        expected_rate: float,
    ) -> None:
        """SRC-B.1: a sale's target is the trend on its date plus
        DISPUTE_DELAY_DAYS: flat at 0.31% through October 2025, rising in a
        straight line to 0.46% at the end of October 2026, flat after."""
        dispute_probability.add_dispute_probability(
            make_table(
                SETTLED_SALE_COLUMN_TYPES, [make_sale("pay_1", "mer_1", sale_date)]
            ),
            make_table(VERSION_KEY_COLUMN_TYPES, [make_version("mer_1")]),
            no_drift_plans,
            alert_chargeback_count=0,
        )

        target_count = dispute_probability.get_month_totals().target_count

        assert target_count == pytest.approx(expected_rate)

    def test_add_dispute_probability_segment_and_tier_order(
        self,
        spark: SparkSession,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        """SRC-6.4: each probability is the month's scale × segment weight ×
        tier weight × merchant factor: subscriptions highest, restaurants and
        retail lowest; low, medium, high in order."""
        tiers = list(TIER_WEIGHTS)
        merchant_ids = [f"mer_{tier}" for tier in tiers]
        sales = [
            make_sale(f"pay_{tier}_{segment}", f"mer_{tier}", date(2026, 3, 10), segment)
            for tier in tiers
            for segment in SEGMENT_WEIGHTS
        ]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(
                VERSION_KEY_COLUMN_TYPES,
                [make_version(f"mer_{tier}", tier) for tier in tiers],
            ),
            no_drift_plans,
            alert_chargeback_count=0,
        )
        probabilities = collect_probabilities(eligible_sales)
        scale = dispute_probability.get_month_totals().scale
        factors = get_merchant_factors(spark, dispute_probability, merchant_ids)

        for tier in tiers:
            for segment, segment_weight in SEGMENT_WEIGHTS.items():
                assert probabilities[f"pay_{tier}_{segment}"] == pytest.approx(
                    scale * segment_weight * TIER_WEIGHTS[tier] * factors[f"mer_{tier}"]
                )
        assert SEGMENT_WEIGHTS["subscriptions"] == max(SEGMENT_WEIGHTS.values())
        assert SEGMENT_WEIGHTS["restaurants"] == min(SEGMENT_WEIGHTS.values())
        assert SEGMENT_WEIGHTS["retail"] == min(SEGMENT_WEIGHTS.values())
        assert TIER_WEIGHTS["low"] < TIER_WEIGHTS["medium"] < TIER_WEIGHTS["high"]

    def test_add_dispute_probability_amount_factor(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        """SRC-6.4: a sale's probability grows with its amount over its
        segment's mean ticket (task 24's decision A1): $20, $40 and $80 sales of
        one merchant on one day double each time."""
        sales = [
            make_sale(
                f"pay_{amount}",
                "mer_1",
                date(2026, 3, 10),
                captured_amount=Decimal(amount),
            )
            for amount in ("20.00", "40.00", "80.00")
        ]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(VERSION_KEY_COLUMN_TYPES, [make_version("mer_1")]),
            no_drift_plans,
            alert_chargeback_count=0,
        )

        probabilities = collect_probabilities(eligible_sales)

        assert probabilities["pay_40.00"] == pytest.approx(2 * probabilities["pay_20.00"])
        assert probabilities["pay_80.00"] == pytest.approx(2 * probabilities["pay_40.00"])

    def test_add_dispute_probability_amount_factor_capped(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        """SRC-6.4: an amount counts at most 10 times its segment's mean ticket
        (task 24's review finding): an ecommerce sale of $850 is 10 times as
        likely to be disputed as one of $85, and a sale of $5,000 no more
        likely than one of $850."""
        sales = [
            make_sale(
                f"pay_{amount}",
                "mer_1",
                date(2026, 3, 10),
                captured_amount=Decimal(amount),
            )
            for amount in ("85.00", "850.00", "5000.00")
        ]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(VERSION_KEY_COLUMN_TYPES, [make_version("mer_1")]),
            no_drift_plans,
            alert_chargeback_count=0,
        )

        probabilities = collect_probabilities(eligible_sales)

        assert probabilities["pay_850.00"] == pytest.approx(
            10 * probabilities["pay_85.00"]
        )
        assert probabilities["pay_5000.00"] == pytest.approx(probabilities["pay_850.00"])

    def test_add_dispute_probability_under_limit_share(
        self,
        spark: SparkSession,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        """SRC-6.9: with the segment mix of SEGMENT_SHARES and each segment's
        amounts at 1,000 evenly spaced points of its log-normal ticket, about 12%
        of the expected disputes come from sales under the $25 auto-accept limit
        (about 32% without the amount factor, task 24's decision A1)."""
        quantiles = [NormalDist().inv_cdf((point + 0.5) / 1000) for point in range(1000)]
        sales = []
        for segment, share in SEGMENT_SHARES.items():
            log_mean = math.log(MEAN_TICKET_BY_SEGMENT[segment]) - TICKET_SPREAD**2 / 2
            for repeat in range(share // 10):
                for point, quantile in enumerate(quantiles):
                    amount = math.exp(log_mean + TICKET_SPREAD * quantile)
                    sales.append(
                        make_sale(
                            f"pay_{segment}_{repeat}_{point}",
                            f"mer_{segment}",
                            date(2026, 3, 10),
                            segment,
                            captured_amount=Decimal(f"{min(amount, 5000.0):.2f}"),
                        )
                    )
        merchant_ids = [f"mer_{segment}" for segment in SEGMENT_SHARES]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(
                VERSION_KEY_COLUMN_TYPES,
                [make_version(merchant_id) for merchant_id in merchant_ids],
            ),
            no_drift_plans,
            alert_chargeback_count=0,
        )
        factors = get_merchant_factors(spark, dispute_probability, merchant_ids)

        # Each segment has one merchant: its factor is taken out, so the segments
        # weigh as their weights and shares say.
        rows = eligible_sales.collect()
        weights = [
            (
                row["captured_amount"],
                row[DISPUTE_PROBABILITY_COLUMN] / factors[row["merchant_id"]],
            )
            for row in rows
        ]
        under_limit = sum(weight for amount, weight in weights if amount < Decimal(25))
        total = sum(weight for _, weight in weights)

        assert under_limit / total == pytest.approx(0.12, abs=0.015)

    def test_add_dispute_probability_tier_at_sale_time(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        """SRC-6.4: a sale counts with the tier its merchant has at the time of
        the sale (decision B1): raised from medium to high on 15 March, the
        merchant's later sales weigh 1.8 times its earlier ones. Of two versions
        at the same time, the later kind in ChangeKind holds."""
        raise_ts = datetime(2026, 3, 15, 14, 0, tzinfo=UTC)
        versions = [
            make_version("mer_1"),
            make_version("mer_1", "low", raise_ts, "tier_review"),
            make_version("mer_1", "high", raise_ts, "drift_tier_raise"),
        ]
        sales = [
            make_sale("pay_before", "mer_1", date(2026, 3, 10)),
            make_sale("pay_after", "mer_1", date(2026, 3, 20)),
        ]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(VERSION_KEY_COLUMN_TYPES, versions),
            no_drift_plans,
            alert_chargeback_count=0,
        )

        probabilities = collect_probabilities(eligible_sales)

        assert probabilities["pay_after"] / probabilities["pay_before"] == pytest.approx(
            TIER_WEIGHTS["high"] / TIER_WEIGHTS["medium"]
        )

    def test_add_dispute_probability_merchant_factor_mean_one(
        self, spark: SparkSession, dispute_probability: DisputeProbability
    ) -> None:
        """SRC-6.4, SRC-C.4: over 20,000 merchants the factors average about 1
        (standard error 0.003), and each merchant gets the same factor again."""
        merchant_ids = [f"mer_{number:05d}" for number in range(20_000)]

        factors = get_merchant_factors(spark, dispute_probability, merchant_ids)
        factors_again = get_merchant_factors(spark, dispute_probability, merchant_ids)

        assert sum(factors.values()) / len(factors) == pytest.approx(1.0, abs=0.012)
        assert factors == factors_again

    def test_add_dispute_probability_drifting_merchant_follows_plan(
        self,
        spark: SparkSession,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-B.2: while its drift plan gives a rate, a drifting merchant's
        sale takes it as its probability; before its drift starts, the sale
        has its normal probability."""
        sales = [
            make_sale("pay_before", "mer_drift", date(2026, 3, 5)),
            make_sale("pay_during", "mer_drift", date(2026, 3, 20)),
            make_sale("pay_other", "mer_other", date(2026, 3, 20)),
        ]
        versions = [make_version("mer_drift"), make_version("mer_other")]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(VERSION_KEY_COLUMN_TYPES, versions),
            make_table(DRIFT_PLAN_COLUMN_TYPES, [DRIFTING_PLAN]),
            alert_chargeback_count=0,
        )
        probabilities = collect_probabilities(eligible_sales)
        scale = dispute_probability.get_month_totals().scale
        factors = get_merchant_factors(spark, dispute_probability, ["mer_drift"])
        climbed_share = 10 / 60
        planned_rate = float(DRIFT_START_RATE) + (0.0100 - float(DRIFT_START_RATE)) * (
            climbed_share
        )

        assert probabilities["pay_during"] == pytest.approx(planned_rate)
        assert probabilities["pay_before"] == pytest.approx(
            scale * SEGMENT_WEIGHTS["ecommerce"] * factors["mer_drift"]
        )

    def test_add_dispute_probability_drifting_merchant_counts_all_settled_sales(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
    ) -> None:
        """SRC-B.2: M3 divides by all the merchant's settled sales, so with 2 of
        its 10 drifting sales not eligible, the 8 eligible ones bring the
        planned rate × 10 disputes (review finding 2)."""
        sales = [
            make_sale(
                f"pay_{number}", "mer_drift", date(2026, 3, 20), is_eligible=number >= 2
            )
            for number in range(10)
        ]
        sales.extend(
            make_sale(f"other_{number}", "mer_other", date(2026, 3, 20))
            for number in range(100)
        )
        versions = [make_version("mer_drift"), make_version("mer_other")]
        eligible_sales = dispute_probability.add_dispute_probability(
            make_table(SETTLED_SALE_COLUMN_TYPES, sales),
            make_table(VERSION_KEY_COLUMN_TYPES, versions),
            make_table(DRIFT_PLAN_COLUMN_TYPES, [DRIFTING_PLAN]),
            alert_chargeback_count=0,
        )
        probabilities = collect_probabilities(eligible_sales)
        planned_rate = float(DRIFT_START_RATE) + (0.0100 - float(DRIFT_START_RATE)) * (
            10 / 60
        )
        drifting_probabilities = [
            value
            for payment_id, value in probabilities.items()
            if payment_id.startswith("pay_")
        ]

        assert len(drifting_probabilities) == 8
        assert sum(drifting_probabilities) == pytest.approx(planned_rate * 10)

    def test_add_dispute_probability_no_ordinary_sale_for_remaining_target_raises_error(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
    ) -> None:
        sales = [
            make_sale(f"pay_{number}", "mer_drift", date(2026, 3, 5))
            for number in range(3)
        ]
        sales.append(make_sale("pay_late", "mer_drift", date(2026, 3, 20)))

        with pytest.raises(
            ValueError,
            match=r"the sales of 2026-03-05 to 2026-03-20 leave 0\.\d+ disputes of their "
            r"target to the ordinary sales, but none is eligible",
        ):
            dispute_probability.add_dispute_probability(
                make_table(
                    SETTLED_SALE_COLUMN_TYPES,
                    [
                        {**sale, "is_eligible": sale["payment_id"] == "pay_late"}
                        for sale in sales
                    ],
                ),
                make_table(VERSION_KEY_COLUMN_TYPES, [make_version("mer_drift")]),
                make_table(DRIFT_PLAN_COLUMN_TYPES, [DRIFTING_PLAN]),
                alert_chargeback_count=0,
            )

    def test_add_dispute_probability_target_below_fixed_disputes_raises_error(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        sales = [
            make_sale(f"pay_{number}", "mer_1", date(2026, 3, 10)) for number in range(10)
        ]

        with pytest.raises(
            ValueError,
            match=r"the sales of 2026-03-10 to 2026-03-10 have a target of 0\.04 "
            r"disputes, but the drifting merchants and the alert chargebacks already "
            r"bring 5\.00",
        ):
            dispute_probability.add_dispute_probability(
                make_table(SETTLED_SALE_COLUMN_TYPES, sales),
                make_table(VERSION_KEY_COLUMN_TYPES, [make_version("mer_1")]),
                no_drift_plans,
                alert_chargeback_count=5,
            )

    def test_add_dispute_probability_negative_alert_count_raises_error(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        with pytest.raises(
            ValueError, match="alert_chargeback_count must be 0 or more, got -1"
        ):
            dispute_probability.add_dispute_probability(
                make_table(SETTLED_SALE_COLUMN_TYPES, []),
                make_table(VERSION_KEY_COLUMN_TYPES, []),
                no_drift_plans,
                alert_chargeback_count=-1,
            )

    @pytest.mark.parametrize(
        ("segment", "risk_tier", "expected_message"),
        [
            ("travel", "medium", "no dispute weight for segment travel of payment pay_1"),
            (
                "retail",
                "extreme",
                "no dispute weight for sale_risk_tier extreme of payment pay_1",
            ),
        ],
    )
    def test_add_dispute_probability_unknown_segment_stops_the_job(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
        segment: str,
        risk_tier: str,
        expected_message: str,
    ) -> None:
        with pytest.raises(SparkRuntimeException, match=expected_message):
            dispute_probability.add_dispute_probability(
                make_table(
                    SETTLED_SALE_COLUMN_TYPES,
                    [make_sale("pay_1", "mer_1", date(2026, 3, 10), segment)],
                ),
                make_table(VERSION_KEY_COLUMN_TYPES, [make_version("mer_1", risk_tier)]),
                no_drift_plans,
                alert_chargeback_count=0,
            )

    def test_add_dispute_probability_sale_without_version_stops_the_job(
        self,
        dispute_probability: DisputeProbability,
        make_table: Callable[..., DataFrame],
        no_drift_plans: DataFrame,
    ) -> None:
        late_version = make_version(
            "mer_1", updated_at=datetime(2026, 3, 12, 14, 0, tzinfo=UTC)
        )

        with pytest.raises(
            SparkRuntimeException,
            match="payment pay_1 of merchant mer_1 has no merchant version at its "
            "sale time 2026-03-10 15:00:00",
        ):
            dispute_probability.add_dispute_probability(
                make_table(
                    SETTLED_SALE_COLUMN_TYPES,
                    [make_sale("pay_1", "mer_1", date(2026, 3, 10))],
                ),
                make_table(VERSION_KEY_COLUMN_TYPES, [late_version]),
                no_drift_plans,
                alert_chargeback_count=0,
            )

    def test_get_month_totals_before_calibration_raises_error(
        self, dispute_probability: DisputeProbability
    ) -> None:
        with pytest.raises(
            ValueError,
            match="no month calibrated yet: call add_dispute_probability first",
        ):
            dispute_probability.get_month_totals()
