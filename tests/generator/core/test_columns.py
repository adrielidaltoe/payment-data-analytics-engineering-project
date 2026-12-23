from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, SparkSession

from corvella.generator.core.columns import (
    MONEY_TYPE,
    evaluate_once,
    map_values,
    round_to_cent,
)


def build_names(spark: SparkSession) -> DataFrame:
    """Build a table with a `name` column: two names and a null."""
    return spark.createDataFrame([("ada",), ("grace",), (None,)], "name string")


def repeat_three_times(value: Column) -> Column:
    """Build a formula that reads its input three times."""
    return F.concat_ws("-", value, value, value)


class TestEvaluateOnce:
    """Tests of evaluate_once."""

    def test_evaluate_once_values_match_formula(self, spark: SparkSession) -> None:
        names = build_names(spark)
        upper_name = F.upper(F.col("name"))

        rows = names.select(
            evaluate_once(upper_name, repeat_three_times).alias("once"),
            repeat_three_times(upper_name).alias("direct"),
        ).collect()

        assert [(row.once, row.direct) for row in rows] == [
            ("ADA-ADA-ADA", "ADA-ADA-ADA"),
            ("GRACE-GRACE-GRACE", "GRACE-GRACE-GRACE"),
            ("", ""),
        ]

    def test_evaluate_once_input_written_once_in_plan(self, spark: SparkSession) -> None:
        names = build_names(spark).withColumn("upper_name", F.upper(F.col("name")))

        def count_upper_calls(formula: Column) -> int:
            """Count the `upper` calls in the plan of a filter on the formula."""
            filtered = names.where(formula != F.lit("x"))
            return (
                filtered._jdf.queryExecution().optimizedPlan().toString().count("upper(")
            )

        once_count = count_upper_calls(
            evaluate_once(F.col("upper_name"), repeat_three_times)
        )
        direct_count = count_upper_calls(repeat_three_times(F.col("upper_name")))

        assert (once_count, direct_count) == (2, 4)


class TestMapValues:
    """Tests of map_values."""

    def test_map_values_unknown_and_null_keys_give_null(
        self, spark: SparkSession
    ) -> None:
        stages = spark.createDataFrame(
            [("first_chargeback",), ("arbitration",), ("final_appeal",), (None,)],
            "stage string",
        )

        rows = stages.select(
            map_values(F.col("stage"), {"first_chargeback": 0, "arbitration": 10})
        ).collect()

        assert [row[0] for row in rows] == [0, 10, None, None]


class TestRoundToCent:
    """Tests of round_to_cent."""

    def test_round_to_cent_half_up_to_money_type(self, spark: SparkSession) -> None:
        """SRC-C.7: amounts round half up to the cent, as `decimal(18,2)`."""
        amounts = spark.createDataFrame(
            [(Decimal("0.425"),), (Decimal("0.424"),), (Decimal("-0.425"),)],
            "amount decimal(10,3)",
        )

        rounded = amounts.select(round_to_cent(F.col("amount")).alias("rounded"))

        assert rounded.schema["rounded"].dataType == MONEY_TYPE
        assert [row["rounded"] for row in rounded.collect()] == [
            Decimal("0.43"),
            Decimal("0.42"),
            Decimal("-0.43"),
        ]
