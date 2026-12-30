"""Where a generator run saves its tables, and reads them back.

Spark recomputes a table's whole plan each time it is read, so the run saves
every step's table and starts the next step from the saved rows. `TableStore`
is the only class that knows the tables' names, their place and the hidden
`sale_month` column that marks each row's sale month:
`UnityCatalogTableStore` keeps Delta tables on Databricks, `FolderTableStore`
Parquet folders for local runs and tests.
"""

import shutil
from abc import ABC, abstractmethod
from datetime import date
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.core.checks import check_lowercase_name
from corvella.generator.scenario import SaleMonth

TABLE_NAME_PREFIX = "generator_"
"""Start of every table's name, as in `generator_payments`."""

LANDING_SCHEMA = "landing"
"""The Unity Catalog schema of the generator's tables."""

SALE_MONTH_COLUMN = "sale_month"
"""Hidden column of the tables saved by month: the first day of the calendar month."""

_SAVED_MONTH_PROPERTY_PREFIX = "corvella.saved_month."
"""Start of the Delta table property that records a saved month: a month saved
with no rows has no partition, so the rows alone can't tell it was saved."""

_PATTERN_CHARACTERS = frozenset("[]{}*?\\")
"""Characters Spark reads in a path as a search pattern, not as themselves."""


class TableStore(ABC):
    """Saves, reads and clears the tables of a generator run.

    The checks and the `sale_month` column are the same for every store; a
    subclass only says how its tables are written, read and dropped.

    Example:
        table_store.save_month("payments", payments, march)
        march_payments = table_store.read_month("payments", march)
    """

    def __init__(self, spark: SparkSession) -> None:
        """Create the store.

        Args:
            spark: The session that writes and reads the tables.
        """
        self._spark = spark

    @property
    def spark(self) -> SparkSession:
        """The session that writes and reads the tables."""
        return self._spark

    def save(self, entity: str, table: DataFrame) -> None:
        """Save a whole table, replacing the one saved before.

        Args:
            entity: The table's name without its prefix, such as `merchants`.
            table: The rows to save; it must not read the table it replaces.

        Raises:
            ValueError: If `entity` is not lowercase letters, digits and `_`.
        """
        check_lowercase_name(entity, "entity")
        self._write_table(entity, table)

    def save_month(self, entity: str, table: DataFrame, sale_month: SaleMonth) -> None:
        """Save one sale month's rows, replacing that month and keeping the others.

        Saving a month twice gives the same table as saving it once.

        Args:
            entity: The table's name without its prefix, such as `payments`.
            table: The month's rows; it must not read the month it replaces.
            sale_month: The month the rows belong to.

        Raises:
            ValueError: If `entity` is not lowercase letters, digits and `_`, or
                `table` already has a `sale_month` column.
            TypeError: If `sale_month` is not a `SaleMonth`.
        """
        check_lowercase_name(entity, "entity")
        month_start = _get_month_start(sale_month)
        if SALE_MONTH_COLUMN in table.columns:
            raise ValueError(
                f"{entity} already has a {SALE_MONTH_COLUMN} column, "
                "which the store adds itself"
            )
        self._write_month(entity, table, month_start)

    def read(self, entity: str) -> DataFrame:
        """Read a whole table, every sale month included.

        Args:
            entity: The table's name without its prefix.

        Returns:
            The saved rows, without the `sale_month` column.

        Raises:
            ValueError: If `entity` is not lowercase letters, digits and `_`.
            KeyError: If the table was never saved.
        """
        check_lowercase_name(entity, "entity")
        if not self._has_table(entity):
            raise KeyError(f"table {TABLE_NAME_PREFIX}{entity} was never saved")
        return self._read_table(entity).drop(SALE_MONTH_COLUMN)

    def read_month(self, entity: str, sale_month: SaleMonth) -> DataFrame:
        """Read one sale month's rows.

        Args:
            entity: The table's name without its prefix.
            sale_month: The month to read.

        Returns:
            The month's rows, without the `sale_month` column; no rows, with the
            table's columns, for a month saved empty.

        Raises:
            ValueError: If `entity` is not lowercase letters, digits and `_`.
            TypeError: If `sale_month` is not a `SaleMonth`.
            KeyError: If that month of the table was never saved.
        """
        check_lowercase_name(entity, "entity")
        month_start = _get_month_start(sale_month)
        if not self._has_month(entity, month_start):
            raise KeyError(
                f"table {TABLE_NAME_PREFIX}{entity} has no sale month "
                f"{month_start:%Y-%m}: it was never saved"
            )
        return self._read_month(entity, month_start).drop(SALE_MONTH_COLUMN)

    def drop(self, entity: str) -> None:
        """Drop one table; do nothing if it was never saved.

        Args:
            entity: The table's name without its prefix.
        """
        if self._has_table(entity):
            self._drop_table(entity)

    @abstractmethod
    def clear(self) -> None:
        """Drop every table of the store, and nothing else."""

    @abstractmethod
    def _drop_table(self, entity: str) -> None:
        """Drop a table that exists.

        Args:
            entity: The table's name without its prefix.
        """

    @abstractmethod
    def _write_table(self, entity: str, table: DataFrame) -> None:
        """Write a whole table, replacing it.

        Args:
            entity: The table's name without its prefix.
            table: The rows to write.
        """

    @abstractmethod
    def _write_month(self, entity: str, table: DataFrame, month_start: date) -> None:
        """Write one month's rows, replacing only that month.

        Args:
            entity: The table's name without its prefix.
            table: The month's rows, without the `sale_month` column.
            month_start: The first day of the calendar month.
        """

    @abstractmethod
    def _has_table(self, entity: str) -> bool:
        """Check whether a table was saved.

        Args:
            entity: The table's name without its prefix.
        """

    @abstractmethod
    def _has_month(self, entity: str, month_start: date) -> bool:
        """Check whether a month of a table was saved, even with no rows.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """

    @abstractmethod
    def _read_table(self, entity: str) -> DataFrame:
        """Read a whole saved table; it may hold the `sale_month` column.

        Args:
            entity: The table's name without its prefix.
        """

    @abstractmethod
    def _read_month(self, entity: str, month_start: date) -> DataFrame:
        """Read a saved month's rows; they may hold the `sale_month` column.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """


class UnityCatalogTableStore(TableStore):
    """Keeps the tables as Delta tables in a catalog's `landing` schema.

    The tables saved by month are partitioned by `sale_month`, and a month is
    replaced with Delta's `replaceWhere`.

    Example:
        table_store = UnityCatalogTableStore(spark, "corvella_dev")
        table_store.save("merchants", merchants)  # landing.generator_merchants
    """

    def __init__(self, spark: SparkSession, catalog: str) -> None:
        """Create the store of one catalog.

        Args:
            spark: The session that writes and reads the tables.
            catalog: The catalog, such as `corvella_dev`.

        Raises:
            ValueError: If `catalog` is not lowercase letters, digits and `_`.
        """
        super().__init__(spark)
        check_lowercase_name(catalog, "catalog")
        self._schema_name = f"{catalog}.{LANDING_SCHEMA}"

    def get_table_name(self, entity: str) -> str:
        """Get a table's full name, such as `corvella_dev.landing.generator_payments`.

        Args:
            entity: The table's name without its prefix.
        """
        return f"{self._schema_name}.{TABLE_NAME_PREFIX}{entity}"

    def clear(self) -> None:
        """Drop the schema's `generator_` tables, and nothing else."""
        for row in self._spark.sql(f"SHOW TABLES IN {self._schema_name}").collect():
            if row.tableName.startswith(TABLE_NAME_PREFIX):
                self._drop_table(row.tableName.removeprefix(TABLE_NAME_PREFIX))

    def _drop_table(self, entity: str) -> None:
        """Drop the Delta table.

        Args:
            entity: The table's name without its prefix.
        """
        self._spark.sql(f"DROP TABLE {self.get_table_name(entity)}")

    def _write_table(self, entity: str, table: DataFrame) -> None:
        """Replace the Delta table, with its columns.

        Args:
            entity: The table's name without its prefix.
            table: The rows to write.
        """
        (
            table.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(self.get_table_name(entity))
        )

    def _write_month(self, entity: str, table: DataFrame, month_start: date) -> None:
        """Replace the month's partition, and record the month as saved.

        Args:
            entity: The table's name without its prefix.
            table: The month's rows, without the `sale_month` column.
            month_start: The first day of the calendar month.
        """
        table_name = self.get_table_name(entity)
        month_writer = (
            table.withColumn(SALE_MONTH_COLUMN, F.lit(month_start))
            .write.format("delta")
            .partitionBy(SALE_MONTH_COLUMN)
        )
        if self._has_table(entity):
            month_writer = month_writer.mode("overwrite").option(
                "replaceWhere", f"{SALE_MONTH_COLUMN} = DATE'{month_start}'"
            )
        month_writer.saveAsTable(table_name)
        if not self._has_month(entity, month_start):
            self._spark.sql(
                f"ALTER TABLE {table_name} SET TBLPROPERTIES "
                f"('{_SAVED_MONTH_PROPERTY_PREFIX}{month_start}' = 'true')"
            )

    def _has_table(self, entity: str) -> bool:
        """Check whether the Delta table exists.

        Args:
            entity: The table's name without its prefix.
        """
        return self._spark.catalog.tableExists(self.get_table_name(entity))

    def _has_month(self, entity: str, month_start: date) -> bool:
        """Check whether the table's properties record the month as saved.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """
        if not self._has_table(entity):
            return False
        properties = self._spark.sql(
            f"SHOW TBLPROPERTIES {self.get_table_name(entity)}"
        ).collect()
        saved_month_property = f"{_SAVED_MONTH_PROPERTY_PREFIX}{month_start}"
        return any(row.key == saved_month_property for row in properties)

    def _read_table(self, entity: str) -> DataFrame:
        """Read the Delta table.

        Args:
            entity: The table's name without its prefix.
        """
        return self._spark.table(self.get_table_name(entity))

    def _read_month(self, entity: str, month_start: date) -> DataFrame:
        """Read the month's partition of the Delta table.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """
        return self._read_table(entity).where(
            F.col(SALE_MONTH_COLUMN) == F.lit(month_start)
        )


class FolderTableStore(TableStore):
    """Keeps the tables as Parquet folders, for local runs and tests.

    A table saved by month has one `sale_month=<first day>` folder per month,
    which Spark reads back as a column.

    Example:
        table_store = FolderTableStore(spark, Path("/tmp/corvella_run/tables"))
        table_store.save("merchants", merchants)  # tables/generator_merchants/
    """

    def __init__(self, spark: SparkSession, folder: Path) -> None:
        """Create the store of one folder.

        Args:
            spark: The session that writes and reads the tables.
            folder: The folder holding every table's folder; made if missing.

        Raises:
            ValueError: If the path has a character Spark reads as a search
                pattern: it would write the tables, then not find them.
        """
        super().__init__(spark)
        pattern_characters = sorted(_PATTERN_CHARACTERS.intersection(str(folder)))
        if pattern_characters:
            raise ValueError(
                f"folder {folder} has the characters {pattern_characters}, which "
                "Spark reads as a search pattern; choose a folder without them"
            )
        self._folder = folder

    def clear(self) -> None:
        """Delete the folder's `generator_` folders, and nothing else."""
        for table_folder in self._folder.glob(f"{TABLE_NAME_PREFIX}*"):
            shutil.rmtree(table_folder)

    def _drop_table(self, entity: str) -> None:
        """Delete the table's folder.

        Args:
            entity: The table's name without its prefix.
        """
        shutil.rmtree(self._get_table_folder(entity))

    def _get_table_folder(self, entity: str) -> Path:
        """Get a table's folder.

        Args:
            entity: The table's name without its prefix.
        """
        return self._folder / f"{TABLE_NAME_PREFIX}{entity}"

    def _get_month_folder(self, entity: str, month_start: date) -> Path:
        """Get the folder of one month of a table.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """
        return self._get_table_folder(entity) / f"{SALE_MONTH_COLUMN}={month_start}"

    def _write_table(self, entity: str, table: DataFrame) -> None:
        """Replace the table's folder.

        Args:
            entity: The table's name without its prefix.
            table: The rows to write.
        """
        table.write.mode("overwrite").parquet(str(self._get_table_folder(entity)))

    def _write_month(self, entity: str, table: DataFrame, month_start: date) -> None:
        """Replace the month's folder.

        Args:
            entity: The table's name without its prefix.
            table: The month's rows, without the `sale_month` column.
            month_start: The first day of the calendar month.
        """
        month_folder = self._get_month_folder(entity, month_start)
        table.write.mode("overwrite").parquet(str(month_folder))

    def _has_table(self, entity: str) -> bool:
        """Check whether the table's folder exists.

        Args:
            entity: The table's name without its prefix.
        """
        return self._get_table_folder(entity).exists()

    def _has_month(self, entity: str, month_start: date) -> bool:
        """Check whether the month's folder exists.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """
        return self._get_month_folder(entity, month_start).exists()

    def _read_table(self, entity: str) -> DataFrame:
        """Read the table's folder.

        Args:
            entity: The table's name without its prefix.
        """
        return self._spark.read.parquet(str(self._get_table_folder(entity)))

    def _read_month(self, entity: str, month_start: date) -> DataFrame:
        """Read the month's folder.

        Args:
            entity: The table's name without its prefix.
            month_start: The first day of the calendar month.
        """
        return self._spark.read.parquet(str(self._get_month_folder(entity, month_start)))


def _get_month_start(sale_month: SaleMonth) -> date:
    """Get the first day of a sale month's calendar month, which names it.

    The run's first sale month may start later, on the day payments start.

    Args:
        sale_month: The month.

    Raises:
        TypeError: If `sale_month` is not a `SaleMonth`.
    """
    if not isinstance(sale_month, SaleMonth):
        raise TypeError(
            f"sale_month must be a SaleMonth, got {type(sale_month).__name__} "
            f"{sale_month!r}"
        )
    return sale_month.first_day.replace(day=1)
