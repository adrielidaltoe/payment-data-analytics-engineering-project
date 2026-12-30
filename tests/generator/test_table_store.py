from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.scenario import SaleMonth
from corvella.generator.table_store import (
    SALE_MONTH_COLUMN,
    FolderTableStore,
    UnityCatalogTableStore,
)

FIRST_MONTH = SaleMonth(first_day=date(2026, 2, 14), last_day=date(2026, 2, 28))
"""A run's first month, starting on the day payments start."""

SECOND_MONTH = SaleMonth(first_day=date(2026, 3, 1), last_day=date(2026, 3, 31))


@pytest.fixture
def table_store(spark: SparkSession, tmp_path: Path) -> FolderTableStore:
    """Return an empty store in a temporary folder."""
    return FolderTableStore(spark, tmp_path / "tables")


def make_payments(spark: SparkSession, *payment_ids: str) -> DataFrame:
    """Make a one-column payments table; no ID gives no rows."""
    return spark.createDataFrame(
        [(payment_id,) for payment_id in payment_ids], "payment_id string"
    )


def list_payment_ids(payments: DataFrame) -> list[str]:
    """List a table's payment IDs, sorted, checking it has no other column."""
    assert payments.columns == ["payment_id"]
    return sorted(row.payment_id for row in payments.collect())


class TestFolderTableStore:
    """Tests of FolderTableStore, and of the checks every store shares."""

    def test_save_then_read_same_rows(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        table_store.save("payments", make_payments(spark, "pay_1", "pay_2"))

        assert list_payment_ids(table_store.read("payments")) == ["pay_1", "pay_2"]

    def test_save_replaces_table(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        table_store.save("payments", make_payments(spark, "pay_1"))
        table_store.save("payments", make_payments(spark, "pay_2"))

        assert list_payment_ids(table_store.read("payments")) == ["pay_2"]

    def test_save_month_read_month_one_month_only(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        """Each month is read back alone, without the hidden sale_month column."""
        table_store.save_month("payments", make_payments(spark, "pay_1"), FIRST_MONTH)
        table_store.save_month("payments", make_payments(spark, "pay_2"), SECOND_MONTH)

        first_month = table_store.read_month("payments", FIRST_MONTH)
        second_month = table_store.read_month("payments", SECOND_MONTH)

        assert list_payment_ids(first_month) == ["pay_1"]
        assert list_payment_ids(second_month) == ["pay_2"]

    def test_read_whole_table_every_month(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        table_store.save_month("payments", make_payments(spark, "pay_1"), FIRST_MONTH)
        table_store.save_month("payments", make_payments(spark, "pay_2"), SECOND_MONTH)

        assert list_payment_ids(table_store.read("payments")) == ["pay_1", "pay_2"]

    def test_save_month_twice_replaces_only_that_month(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        table_store.save_month("payments", make_payments(spark, "pay_1"), FIRST_MONTH)
        table_store.save_month("payments", make_payments(spark, "pay_2"), SECOND_MONTH)

        table_store.save_month("payments", make_payments(spark, "pay_3"), SECOND_MONTH)

        assert list_payment_ids(table_store.read("payments")) == ["pay_1", "pay_3"]

    def test_save_month_no_rows_reads_empty_table(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        """A month saved with no rows is saved: it reads back with its columns."""
        table_store.save_month("payments", make_payments(spark), FIRST_MONTH)

        assert list_payment_ids(table_store.read_month("payments", FIRST_MONTH)) == []
        assert list_payment_ids(table_store.read("payments")) == []

    def test_clear_drops_every_table(
        self, spark: SparkSession, table_store: FolderTableStore, tmp_path: Path
    ) -> None:
        """Clearing drops the store's tables, and leaves other folders alone."""
        other_folder = tmp_path / "tables" / "inbox"
        other_folder.mkdir(parents=True)
        table_store.save("merchants", make_payments(spark, "pay_1"))
        table_store.save_month("payments", make_payments(spark, "pay_1"), FIRST_MONTH)

        table_store.clear()

        assert list((tmp_path / "tables").iterdir()) == [other_folder]

    def test_drop_one_table_keeps_the_others(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        """Dropping a table that was never saved does nothing."""
        table_store.save("payments", make_payments(spark, "pay_1"))
        table_store.save("refunded_payments", make_payments(spark, "pay_2"))

        table_store.drop("payments")
        table_store.drop("disputes")

        with pytest.raises(KeyError, match="payments"):
            table_store.read("payments")
        assert list_payment_ids(table_store.read("refunded_payments")) == ["pay_2"]

    @pytest.mark.parametrize("folder_name", ["run[1]", "run{a}", "run*", "run?"])
    def test_init_folder_with_pattern_character_raises_error(
        self, spark: SparkSession, tmp_path: Path, folder_name: str
    ) -> None:
        with pytest.raises(ValueError, match="Spark reads as a search pattern"):
            FolderTableStore(spark, tmp_path / folder_name)

    def test_read_unknown_table_raises_error(self, table_store: FolderTableStore) -> None:
        with pytest.raises(KeyError, match="generator_payments was never saved"):
            table_store.read("payments")

    def test_read_month_not_saved_raises_error(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        table_store.save_month("payments", make_payments(spark, "pay_1"), FIRST_MONTH)

        with pytest.raises(
            KeyError, match="generator_payments has no sale month 2026-03"
        ):
            table_store.read_month("payments", SECOND_MONTH)

    def test_save_invalid_entity_raises_error(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        with pytest.raises(ValueError, match="entity.*'Payments; drop'"):
            table_store.save("Payments; drop", make_payments(spark, "pay_1"))

    def test_save_month_not_sale_month_raises_error(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        with pytest.raises(TypeError, match="sale_month must be a SaleMonth, got date"):
            table_store.save_month(
                "payments", make_payments(spark, "pay_1"), date(2026, 3, 1)
            )

    def test_save_month_reserved_column_raises_error(
        self, spark: SparkSession, table_store: FolderTableStore
    ) -> None:
        payments = make_payments(spark, "pay_1").withColumnRenamed(
            "payment_id", SALE_MONTH_COLUMN
        )

        with pytest.raises(ValueError, match="payments already has a sale_month column"):
            table_store.save_month("payments", payments, FIRST_MONTH)


class TestUnityCatalogTableStore:
    """Tests of UnityCatalogTableStore's names; its writes need Unity Catalog."""

    def test_get_table_name_in_landing_schema(self, spark: SparkSession) -> None:
        table_store = UnityCatalogTableStore(spark, "corvella_dev")

        table_name = table_store.get_table_name("payments")

        assert table_name == "corvella_dev.landing.generator_payments"

    def test_init_invalid_catalog_raises_error(self, spark: SparkSession) -> None:
        with pytest.raises(ValueError, match="catalog.*'corvella-dev'"):
            UnityCatalogTableStore(spark, "corvella-dev")
