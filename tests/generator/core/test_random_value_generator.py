import re
from collections.abc import Callable
from datetime import date

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import Column, DataFrame, SparkSession

from corvella.generator.core.random_value_generator import (
    ColumnNames,
    RandomValueGenerator,
)
from corvella.generator.scenario import GenerationScenario

PAYMENT_COUNT = 10_000

DrawMaker = Callable[[RandomValueGenerator, ColumnNames, str], Column]
"""Builds one method's draw from a generator, a key and a salt."""

DRAW_MAKERS: dict[str, DrawMaker] = {
    "draw_uniform": lambda generator, key, salt: generator.draw_uniform(key, salt),
    "draw_integer": lambda generator, key, salt: generator.draw_integer(
        key, salt, low=1, high=30
    ),
    "choose_weighted": lambda generator, key, salt: generator.choose_weighted(
        key, salt, {"51": 50, "05": 30, "91": 20}
    ),
    "draw_normal": lambda generator, key, salt: generator.draw_normal(
        key, salt, mean=0.0, standard_deviation=1.0
    ),
}
"""One draw per method, for the tests that run on each method."""

MIN_DIFFERENT_SHARES = {
    "draw_uniform": 0.99,
    "draw_integer": 0.90,
    "choose_weighted": 0.40,
    "draw_normal": 0.99,
}
"""Share of values that must differ when the seed or salt changes. Methods with few
possible values repeat a value by chance more often: 1 in 30 integers, about 4 in 10
for the 50/30/20 choices."""


def create_scenario(seed: int = 42) -> GenerationScenario:
    """Create a scenario with the spec's settings and the given seed."""
    return GenerationScenario(
        start_date=date(2024, 11, 1),
        end_date=date(2026, 10, 31),
        scale=0.01,
        seed=seed,
        dispute_window_days=120,
    )


@pytest.fixture(scope="module")
def generator() -> RandomValueGenerator:
    """Return the generator of a run with seed 42."""
    return RandomValueGenerator(create_scenario())


@pytest.fixture(scope="module")
def payments(spark: SparkSession) -> DataFrame:
    """Return a table of 10,000 payment IDs, from pay_00000 to pay_09999."""
    return spark.range(PAYMENT_COUNT).select(
        F.concat(F.lit("pay_"), F.lpad(F.col("id").cast("string"), 5, "0")).alias(
            "payment_id"
        )
    )


def collect_values(
    table: DataFrame, key_column: str, draw: Column
) -> dict[object, object]:
    """Compute `draw` on `table` and return the value of each row, by its key column."""
    return {row[0]: row[1] for row in table.select(key_column, draw).collect()}


def get_different_share(first_values: dict, second_values: dict) -> float:
    """Return the share of keys whose value differs between the two collections."""
    different_count = sum(first_values[key] != second_values[key] for key in first_values)
    return different_count / len(first_values)


class TestRandomValueGenerator:
    """Tests of RandomValueGenerator: reproducibility, distributions and checks."""

    @pytest.mark.parametrize("method_name", DRAW_MAKERS)
    def test_draw_same_inputs_give_same_values_whatever_the_partitioning(
        self, generator: RandomValueGenerator, payments: DataFrame, method_name: str
    ) -> None:
        """SRC-C.4: the same IDs in 1 partition and in 8 get the same value."""
        draw = DRAW_MAKERS[method_name](generator, "payment_id", "refund")

        values_in_one = collect_values(payments.repartition(1), "payment_id", draw)
        values_in_eight = collect_values(payments.repartition(8), "payment_id", draw)

        assert len(values_in_one) == PAYMENT_COUNT
        assert values_in_one == values_in_eight

    def test_draw_key_of_two_columns_gives_same_values_whatever_the_partitioning(
        self, spark: SparkSession, generator: RandomValueGenerator
    ) -> None:
        """SRC-C.4: a two-column key gives the same values in 1 and 8 partitions."""
        merchant_days = spark.range(PAYMENT_COUNT).select(
            F.concat(F.lit("mer_"), (F.col("id") % 100).cast("string")).alias(
                "merchant_id"
            ),
            F.date_add(F.lit(date(2025, 1, 1)), (F.col("id") / 100).cast("int")).alias(
                "on_date"
            ),
            F.col("id").alias("row_id"),
        )
        two_column_draw = generator.draw_uniform(["merchant_id", "on_date"], "volume")

        values_in_one = collect_values(
            merchant_days.repartition(1), "row_id", two_column_draw
        )
        values_in_eight = collect_values(
            merchant_days.repartition(8), "row_id", two_column_draw
        )
        merchant_values = collect_values(
            merchant_days, "row_id", generator.draw_uniform("merchant_id", "volume")
        )
        day_values = collect_values(
            merchant_days, "row_id", generator.draw_uniform("on_date", "volume")
        )

        assert values_in_one == values_in_eight
        assert get_different_share(values_in_one, merchant_values) >= 0.99
        assert get_different_share(values_in_one, day_values) >= 0.99

    @pytest.mark.parametrize("method_name", DRAW_MAKERS)
    def test_draw_different_seed_gives_different_values(
        self, payments: DataFrame, method_name: str
    ) -> None:
        """SRC-C.4: seeds 42 and 43 give different values for the same IDs."""
        make_draw = DRAW_MAKERS[method_name]
        seed_42_generator = RandomValueGenerator(create_scenario(seed=42))
        seed_43_generator = RandomValueGenerator(create_scenario(seed=43))

        seed_42_values = collect_values(
            payments, "payment_id", make_draw(seed_42_generator, "payment_id", "refund")
        )
        seed_43_values = collect_values(
            payments, "payment_id", make_draw(seed_43_generator, "payment_id", "refund")
        )

        different_share = get_different_share(seed_42_values, seed_43_values)
        assert different_share >= MIN_DIFFERENT_SHARES[method_name]

    @pytest.mark.parametrize("method_name", DRAW_MAKERS)
    def test_draw_different_salt_gives_different_values(
        self, generator: RandomValueGenerator, payments: DataFrame, method_name: str
    ) -> None:
        make_draw = DRAW_MAKERS[method_name]

        refund_values = collect_values(
            payments, "payment_id", make_draw(generator, "payment_id", "refund")
        )
        void_values = collect_values(
            payments, "payment_id", make_draw(generator, "payment_id", "void")
        )

        different_share = get_different_share(refund_values, void_values)
        assert different_share >= MIN_DIFFERENT_SHARES[method_name]

    @pytest.mark.parametrize(("low", "high"), [(0.0, 1.0), (10.0, 90.0)])
    def test_draw_uniform_stays_in_range_and_spreads_evenly(
        self,
        generator: RandomValueGenerator,
        payments: DataFrame,
        low: float,
        high: float,
    ) -> None:
        values = list(
            collect_values(
                payments,
                "payment_id",
                generator.draw_uniform("payment_id", "share", low, high),
            ).values()
        )

        assert all(low <= value < high for value in values)
        tenth_width = (high - low) / 10
        for tenth in range(10):
            tenth_low = low + tenth * tenth_width
            tenth_count = sum(
                tenth_low <= value < tenth_low + tenth_width for value in values
            )
            assert tenth_count / PAYMENT_COUNT == pytest.approx(0.10, abs=0.01)

    def test_draw_integer_covers_every_value_in_range(
        self, generator: RandomValueGenerator, payments: DataFrame
    ) -> None:
        values = list(
            collect_values(
                payments,
                "payment_id",
                generator.draw_integer("payment_id", "delay", 1, 30),
            ).values()
        )

        assert set(values) == set(range(1, 31))
        for whole_number in range(1, 31):
            share = values.count(whole_number) / PAYMENT_COUNT
            assert share == pytest.approx(1 / 30, abs=0.01)

    def test_choose_weighted_shares_follow_weights(
        self, generator: RandomValueGenerator, payments: DataFrame
    ) -> None:
        weights = {"approved": 60, "declined": 30, "blocked": 10}

        values = list(
            collect_values(
                payments,
                "payment_id",
                generator.choose_weighted("payment_id", "outcome", weights),
            ).values()
        )

        assert None not in values
        for choice, weight in weights.items():
            assert values.count(choice) / PAYMENT_COUNT == pytest.approx(
                weight / 100, abs=0.02
            )

    def test_choose_weighted_weight_order_does_not_change_picks(
        self, generator: RandomValueGenerator, payments: DataFrame
    ) -> None:
        written_order = {"51": 50, "05": 30, "91": 20}
        other_order = {"91": 20, "51": 50, "05": 30}

        written_order_values = collect_values(
            payments,
            "payment_id",
            generator.choose_weighted("payment_id", "reason", written_order),
        )
        other_order_values = collect_values(
            payments,
            "payment_id",
            generator.choose_weighted("payment_id", "reason", other_order),
        )

        assert written_order_values == other_order_values

    @pytest.mark.parametrize("method_name", DRAW_MAKERS)
    def test_draw_null_key_raises_error(
        self, spark: SparkSession, generator: RandomValueGenerator, method_name: str
    ) -> None:
        payments_with_null = spark.createDataFrame(
            [("pay_00001",), (None,)], "payment_id string"
        )
        draw = DRAW_MAKERS[method_name](generator, "payment_id", "refund")

        with pytest.raises(
            SparkRuntimeException, match="key column payment_id is null for salt 'refund'"
        ):
            payments_with_null.select(draw).collect()

    @pytest.mark.parametrize("method_name", DRAW_MAKERS)
    @pytest.mark.parametrize(
        ("key", "salt", "expected_error", "expected_message"),
        [
            ([], "refund", ValueError, r"key must name at least one column, got \[\]"),
            ([7], "refund", TypeError, "key column names must be strings, got 7"),
            (
                7,
                "refund",
                TypeError,
                "key must be a column name or a list of them, got 7",
            ),
            ("payment_id", 7, TypeError, "salt must be a string, got 7"),
            ("payment_id", "", ValueError, "salt must not be empty"),
        ],
    )
    def test_draw_invalid_key_or_salt_raises_error(
        self,
        generator: RandomValueGenerator,
        method_name: str,
        key: object,
        salt: object,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        with pytest.raises(expected_error, match=expected_message):
            DRAW_MAKERS[method_name](generator, key, salt)

    @pytest.mark.parametrize(
        ("low", "high", "expected_message"),
        [
            (0.0, float("nan"), "low and high must be finite, got low=0.0, high=nan"),
            (float("nan"), 1.0, "low and high must be finite, got low=nan, high=1.0"),
            (0.0, float("inf"), "low and high must be finite, got low=0.0, high=inf"),
            (float("-inf"), 1.0, "low and high must be finite, got low=-inf, high=1.0"),
        ],
    )
    def test_draw_uniform_low_or_high_not_finite_raises_error(
        self,
        generator: RandomValueGenerator,
        low: float,
        high: float,
        expected_message: str,
    ) -> None:
        with pytest.raises(ValueError, match=expected_message):
            generator.draw_uniform("payment_id", "share", low, high)

    @pytest.mark.parametrize(("low", "high"), [(1.0, 1.0), (2.0, 1.0)])
    def test_draw_uniform_low_not_below_high_raises_error(
        self, generator: RandomValueGenerator, low: float, high: float
    ) -> None:
        with pytest.raises(
            ValueError, match=f"low must be below high, got low={low}, high={high}"
        ):
            generator.draw_uniform("payment_id", "share", low, high)

    @pytest.mark.parametrize(
        ("low", "high", "expected_message"),
        [
            (1.5, 30, "low and high must be whole numbers, got low=1.5, high=30"),
            (1, 30.0, "low and high must be whole numbers, got low=1, high=30.0"),
            (True, 30, "low and high must be whole numbers, got low=True, high=30"),
        ],
    )
    def test_draw_integer_low_or_high_not_whole_number_raises_error(
        self,
        generator: RandomValueGenerator,
        low: object,
        high: object,
        expected_message: str,
    ) -> None:
        with pytest.raises(TypeError, match=expected_message):
            generator.draw_integer("payment_id", "delay", low, high)

    def test_draw_integer_low_above_high_raises_error(
        self, generator: RandomValueGenerator
    ) -> None:
        with pytest.raises(
            ValueError, match="low must be at most high, got low=31, high=30"
        ):
            generator.draw_integer("payment_id", "delay", 31, 30)

    @pytest.mark.parametrize(
        ("weights", "expected_message"),
        [
            ({}, r"weights must have at least one choice, got \{\}"),
            ({"51": 50, "05": 0}, "every weight must be above 0, got '05': 0"),
            ({"51": 50, "05": -1}, "every weight must be above 0, got '05': -1"),
            (
                {"51": 50, "05": float("nan")},
                "every weight must be finite, got '05': nan",
            ),
            (
                {"51": 50, "05": float("inf")},
                "every weight must be finite, got '05': inf",
            ),
        ],
    )
    def test_choose_weighted_invalid_weights_raises_error(
        self,
        generator: RandomValueGenerator,
        weights: dict[str, float],
        expected_message: str,
    ) -> None:
        with pytest.raises(ValueError, match=expected_message):
            generator.choose_weighted("payment_id", "reason", weights)

    @pytest.mark.parametrize(
        ("weights", "expected_message"),
        [
            ({51: 50, "05": 30}, "every choice must be a string, got 51"),
            ({"51": 50, "05": True}, "every weight must be a number, got '05': True"),
            ({"51": 50, "05": "30"}, "every weight must be a number, got '05': '30'"),
        ],
    )
    def test_choose_weighted_choice_or_weight_of_wrong_type_raises_error(
        self, generator: RandomValueGenerator, weights: dict, expected_message: str
    ) -> None:
        with pytest.raises(TypeError, match=expected_message):
            generator.choose_weighted("payment_id", "reason", weights)

    def test_choose_weighted_single_choice_picks_it_for_every_row(
        self, generator: RandomValueGenerator, payments: DataFrame
    ) -> None:
        values = set(
            collect_values(
                payments,
                "payment_id",
                generator.choose_weighted("payment_id", "reason", {"51": 1}),
            ).values()
        )

        assert values == {"51"}

    def test_choose_weighted_single_choice_null_key_raises_error(
        self, spark: SparkSession, generator: RandomValueGenerator
    ) -> None:
        payments_with_null = spark.createDataFrame(
            [("pay_00001",), (None,)], "payment_id string"
        )
        draw = generator.choose_weighted("payment_id", "reason", {"51": 1})

        with pytest.raises(
            SparkRuntimeException, match="key column payment_id is null for salt 'reason'"
        ):
            payments_with_null.select(draw).collect()

    def test_draw_normal_matches_mean_and_spread(
        self, spark: SparkSession, generator: RandomValueGenerator
    ) -> None:
        draws = spark.range(100_000).select(
            generator.draw_normal("id", "amount", 3.0, 1.5).alias("value")
        )

        summary = draws.select(
            F.mean("value").alias("mean"),
            F.stddev("value").alias("spread"),
            F.mean((F.abs(F.col("value") - 3.0) <= 1.5).cast("int")).alias("within_one"),
        ).first()

        assert summary is not None
        assert summary["mean"] == pytest.approx(3.0, abs=0.02)
        assert summary["spread"] == pytest.approx(1.5, rel=0.02)
        # A normal distribution holds 68.3% of its values within one deviation.
        assert summary["within_one"] == pytest.approx(0.683, abs=0.01)

    @pytest.mark.parametrize(
        ("mean", "standard_deviation", "expected_message"),
        [
            (0.0, 0.0, "standard_deviation must be above 0, got 0.0"),
            (0.0, -1.0, "standard_deviation must be above 0, got -1.0"),
            (
                float("nan"),
                1.0,
                "mean and standard_deviation must be finite, "
                "got mean=nan, standard_deviation=1.0",
            ),
            (
                0.0,
                float("inf"),
                "mean and standard_deviation must be finite, "
                "got mean=0.0, standard_deviation=inf",
            ),
        ],
    )
    def test_draw_normal_invalid_arguments_raise_error(
        self,
        generator: RandomValueGenerator,
        mean: float,
        standard_deviation: float,
        expected_message: str,
    ) -> None:
        with pytest.raises(ValueError, match=re.escape(expected_message)):
            generator.draw_normal("payment_id", "amount", mean, standard_deviation)
