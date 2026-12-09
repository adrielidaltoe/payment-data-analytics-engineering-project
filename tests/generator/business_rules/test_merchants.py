import re
from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from dateutil.relativedelta import relativedelta
from pyspark.sql import Row, SparkSession

from corvella.generator.business_rules.merchants import (
    MERCHANT_COLUMNS,
    NAME_NOUNS_BY_SEGMENT,
    NAME_SUFFIXES,
    NAME_WORDS,
    MerchantPopulation,
    pick_merchants,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.reference.seed_reader import MerchantCategory, SeedReader
from corvella.generator.scenario import GenerationScenario

SPEC_SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's full run: payments start on 2024-07-04."""

TEST_RUN_SCENARIO = GenerationScenario(
    start_date=date(2026, 9, 1),
    end_date=date(2026, 10, 31),
    scale=0.001,
    seed=42,
    dispute_window_days=120,
)
"""The test run of config/generator_runs.toml: payments start on 2026-05-04."""


@pytest.fixture(scope="module")
def merchant_categories(repository_root: Path) -> tuple[MerchantCategory, ...]:
    """Return the real merchant categories seed."""
    return SeedReader(repository_root / "dbt" / "seeds").get_merchant_categories()


@pytest.fixture(scope="module")
def merchants(
    spark: SparkSession, merchant_categories: tuple[MerchantCategory, ...]
) -> list[Row]:
    """Build the spec scenario's merchants once, sorted by merchant ID."""
    population = MerchantPopulation(SPEC_SCENARIO, merchant_categories)
    return population.build_merchants(spark).orderBy("merchant_id").collect()


def get_shares(values: list[str]) -> dict[str, float]:
    """Return the share of each value among `values`."""
    return {value: count / len(values) for value, count in Counter(values).items()}


class TestMerchantPopulation:
    """Tests of MerchantPopulation, on the spec's scenario at 1%."""

    def test_build_merchants_counts_follow_scale(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        merchants: list[Row],
    ) -> None:
        """SRC-9.3: 300 merchants live at the start and about 1 new a day, at 1%."""
        spec_population = MerchantPopulation(SPEC_SCENARIO, merchant_categories)
        test_population = MerchantPopulation(TEST_RUN_SCENARIO, merchant_categories)

        assert spec_population.count_merchants_at_start() == 300
        assert spec_population.count_new_merchants() == 850
        assert len(merchants) == 1150
        assert test_population.count_merchants_at_start() == 30
        assert test_population.count_new_merchants() == 18
        assert test_population.build_merchants(spark).count() == 48

    def test_build_merchants_onboarding_dates_in_range(
        self, merchants: list[Row]
    ) -> None:
        """SRC-9.3: old merchants went live in the 3 years before payments start, new
        ones about one a day after."""
        payments_start = SPEC_SCENARIO.payments_start
        established = merchants[:300]
        new = merchants[300:]

        assert all(
            payments_start - relativedelta(years=3) <= merchant.onboarding_date
            and merchant.onboarding_date < payments_start
            for merchant in established
        )
        assert all(
            payments_start <= merchant.onboarding_date <= SPEC_SCENARIO.end_date
            for merchant in new
        )
        new_by_month = Counter(
            merchant.onboarding_date.replace(day=1) for merchant in new
        )
        whole_months = [
            month
            for month in new_by_month
            if payments_start < month and month.replace(day=28) < SPEC_SCENARIO.end_date
        ]
        assert len(whole_months) == 27
        assert all(15 <= new_by_month[month] <= 50 for month in whole_months)

    def test_build_merchants_ids_follow_onboarding_order(
        self, merchants: list[Row]
    ) -> None:
        """SRC-C.12: merchant IDs are mer_ and 5 digits, numbered by onboarding date."""
        merchant_ids = [merchant.merchant_id for merchant in merchants]
        onboarding_dates = [merchant.onboarding_date for merchant in merchants]

        assert merchant_ids == [f"mer_{number:05d}" for number in range(1, 1151)]
        assert onboarding_dates == sorted(onboarding_dates)
        assert list(merchants[0].asDict()) == list(MERCHANT_COLUMNS)

    def test_build_merchants_segment_mix_matches_weights(
        self, merchants: list[Row]
    ) -> None:
        """SRC-9.3: 40% e-commerce, 20% each of subscriptions, restaurants, retail."""
        shares = get_shares([merchant.segment for merchant in merchants])

        assert shares["ecommerce"] == pytest.approx(0.40, abs=0.05)
        for segment in ("subscriptions", "restaurants", "retail"):
            assert shares[segment] == pytest.approx(0.20, abs=0.05)

    def test_build_merchants_mcc_belongs_to_segment(
        self, merchants: list[Row], merchant_categories: tuple[MerchantCategory, ...]
    ) -> None:
        """SRC-R.1: each MCC is a seed MCC of the merchant's segment; all are used."""
        segment_by_mcc = {
            category.mcc: category.segment for category in merchant_categories
        }

        assert all(
            segment_by_mcc[merchant.mcc] == merchant.segment for merchant in merchants
        )
        assert {merchant.mcc for merchant in merchants} == set(segment_by_mcc)

    def test_build_merchants_starting_tier_and_reserve(
        self, merchants: list[Row]
    ) -> None:
        """SRC-9.4: 80% start medium, 10% low, 10% high, each with its reserve rate."""
        shares = get_shares([merchant.starting_risk_tier for merchant in merchants])
        reserve_rate_by_tier = {
            "low": Decimal("0.0000"),
            "medium": Decimal("0.0500"),
            "high": Decimal("0.1000"),
        }

        assert shares["medium"] == pytest.approx(0.80, abs=0.04)
        assert shares["low"] == pytest.approx(0.10, abs=0.03)
        assert shares["high"] == pytest.approx(0.10, abs=0.03)
        assert all(
            merchant.starting_reserve_rate
            == reserve_rate_by_tier[merchant.starting_risk_tier]
            for merchant in merchants
        )

    def test_build_merchants_largest_tenth_hold_about_half(
        self, merchants: list[Row]
    ) -> None:
        """SRC-9.3: the largest 10% of merchants hold about half the size weight."""
        weights = sorted((merchant.size_weight for merchant in merchants), reverse=True)
        largest_tenth = weights[: len(weights) // 10]

        assert all(weight > 0 for weight in weights)
        assert 0.40 <= sum(largest_tenth) / sum(weights) <= 0.60

    def test_build_merchants_names_contacts_and_managers(
        self, merchants: list[Row]
    ) -> None:
        """SRC-C.9, SRC-C.12: fake emails from the merchant number; 20 managers,
        acm_001 to acm_020; names of a word, a segment noun and a suffix."""
        assert all(
            merchant.contact_email == f"owner_{merchant.merchant_id[4:]}@example.com"
            for merchant in merchants
        )
        assert {merchant.account_manager_id for merchant in merchants} == {
            f"acm_{number:03d}" for number in range(1, 21)
        }
        for merchant in merchants:
            word, noun_and_suffix = merchant.legal_name.split(" ", 1)
            noun, suffix = noun_and_suffix.rsplit(" ", 1)
            assert word in NAME_WORDS
            assert noun in NAME_NOUNS_BY_SEGMENT[merchant.segment]
            assert suffix in NAME_SUFFIXES

    def test_build_merchants_same_seed_same_rows(
        self,
        spark: SparkSession,
        merchant_categories: tuple[MerchantCategory, ...],
        merchants: list[Row],
    ) -> None:
        """SRC-C.4: the same seed gives the same merchants; another seed, other ones."""
        rebuilt = (
            MerchantPopulation(SPEC_SCENARIO, merchant_categories)
            .build_merchants(spark)
            .orderBy("merchant_id")
            .collect()
        )
        other_seed_scenario = GenerationScenario(
            start_date=SPEC_SCENARIO.start_date,
            end_date=SPEC_SCENARIO.end_date,
            scale=SPEC_SCENARIO.scale,
            seed=43,
            dispute_window_days=SPEC_SCENARIO.dispute_window_days,
        )
        other_seed = (
            MerchantPopulation(other_seed_scenario, merchant_categories)
            .build_merchants(spark)
            .orderBy("merchant_id")
            .collect()
        )

        assert rebuilt == merchants
        different_count = sum(
            first.size_weight != second.size_weight
            for first, second in zip(merchants, other_seed, strict=True)
        )
        assert different_count / len(merchants) >= 0.99

    def test_create_scale_too_large_raises_error(
        self, merchant_categories: tuple[MerchantCategory, ...]
    ) -> None:
        """A scale giving more merchants than the IDs can hold is rejected."""
        full_scale_scenario = GenerationScenario(
            start_date=SPEC_SCENARIO.start_date,
            end_date=SPEC_SCENARIO.end_date,
            scale=1.0,
            seed=42,
            dispute_window_days=120,
        )

        with pytest.raises(
            ValueError,
            match=re.escape(
                "scale 1.0 gives 115,000 merchants; mer_ IDs hold at most 99999"
            ),
        ):
            MerchantPopulation(full_scale_scenario, merchant_categories)

    @pytest.mark.parametrize(
        ("categories", "expected_message"),
        [
            (
                (
                    MerchantCategory("5651", "Family Clothing Stores", "ecommerce"),
                    MerchantCategory("4899", "Cable", "subscriptions"),
                    MerchantCategory("5812", "Eating Places", "restaurants"),
                ),
                "segment 'retail' has no merchant category in the seed",
            ),
            (
                (MerchantCategory("5812", "Eating Places", "food"),),
                "merchant category 5812 has segment 'food', not one of "
                "['ecommerce', 'restaurants', 'retail', 'subscriptions']",
            ),
        ],
    )
    def test_create_invalid_categories_raises_error(
        self, categories: tuple[MerchantCategory, ...], expected_message: str
    ) -> None:
        """A seed missing a segment, or with an unknown one, is rejected."""
        with pytest.raises(ValueError, match=re.escape(expected_message)):
            MerchantPopulation(SPEC_SCENARIO, categories)


class TestPickMerchants:
    """Tests of pick_merchants."""

    def test_pick_merchants_exact_count_eligible_only(self, spark: SparkSession) -> None:
        """Picks exactly the count among eligible merchants, the same on every run."""
        merchant_plans = spark.createDataFrame(
            [(f"mer_{number:05d}", number) for number in range(1, 101)],
            "merchant_id string, merchant_number int",
        )
        random_values = RandomValueGenerator(SPEC_SCENARIO)

        def collect_picks() -> dict[str, object]:
            """Pick 10 of the even-numbered merchants, by merchant ID."""
            picked = pick_merchants(
                merchant_plans,
                random_values,
                F.date_add(F.lit(date(2025, 1, 1)), F.col("merchant_number")),
                F.col("merchant_number") % 2 == 0,
                "change_date",
                10,
            )
            return {row.merchant_id: row.change_date for row in picked.collect()}

        picks = collect_picks()
        picked_numbers = [
            int(merchant_id[4:])
            for merchant_id, change_date in picks.items()
            if change_date is not None
        ]

        assert len(picks) == 100
        assert len(picked_numbers) == 10
        assert all(number % 2 == 0 for number in picked_numbers)
        assert all(
            picks[f"mer_{number:05d}"] == date(2025, 1, 1) + relativedelta(days=number)
            for number in picked_numbers
        )
        assert collect_picks() == picks
