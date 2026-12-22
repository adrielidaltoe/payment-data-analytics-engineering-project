"""Tests of the shared test fixtures in conftest.py."""

from collections.abc import Callable

import pyspark.sql.functions as F
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession


def make_numbers(spark: SparkSession) -> DataFrame:
    """Build a small table whose plan has a filter and a computed column."""
    return (
        spark.range(10).where(F.col("id") % 2 == 0).withColumn("doubled", F.col("id") * 2)
    )


class TestSaveTable:
    """Tests of save_table: the rows kept, and the cache left empty."""

    def test_save_table_keeps_rows(
        self, spark: SparkSession, save_table: Callable[[DataFrame], DataFrame]
    ) -> None:
        """The saved table has the same columns and rows as the table given."""
        numbers = make_numbers(spark)

        saved = save_table(numbers)

        assert saved.columns == ["id", "doubled"]
        assert sorted(saved.collect()) == sorted(numbers.collect())

    def test_save_table_not_in_cache(
        self, spark: SparkSession, save_table: Callable[[DataFrame], DataFrame]
    ) -> None:
        """The saved table is not in Spark's cache, and its plan no longer holds
        the operations it was built with."""
        saved = save_table(make_numbers(spark))

        plan = saved._jdf.queryExecution().optimizedPlan().toString()
        assert saved.storageLevel == StorageLevel.NONE
        assert "Filter" not in plan
        assert "LogicalRDD" in plan
