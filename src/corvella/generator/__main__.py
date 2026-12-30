"""The generator's entry point: `python -m corvella.generator`.

It reads the run's settings and the seeds, chooses where the tables and files
go, and starts a full or a partial `GenerationRun`:

    # local, the short test run
    uv run python -m corvella.generator --run test_run --local-folder /tmp/corvella_run
    # Databricks
    python -m corvella.generator --run full_history --catalog corvella_dev
    # rebuild one sale month, then the balances and files
    python -m corvella.generator --run full_history --catalog corvella_dev \
        --sale-months 2026-03 2026-03
"""

import argparse
import logging
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_date_order
from corvella.generator.orchestrator import GenerationRun
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.run_settings import read_run_settings
from corvella.generator.scenario import GenerationScenario, SaleMonth
from corvella.generator.table_store import (
    FolderTableStore,
    TableStore,
    UnityCatalogTableStore,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
RUNS_CONFIG_PATH = REPOSITORY_ROOT / "config" / "generator_runs.toml"
SEEDS_FOLDER = REPOSITORY_ROOT / "dbt" / "seeds"

LOCAL_DRIVER_MEMORY = "3g"
"""Driver memory of a local run: Spark's default 1 GB is too small for the plans."""

LOGGER = logging.getLogger("corvella.generator")


def parse_arguments(arguments: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse the command line.

    Args:
        arguments: The arguments; the command line's if not given.

    Returns:
        `run`, `catalog` or `local_folder` (the other is `None`), and
        `sale_months`: the first and last month to rebuild, or `None`.

    Invalid arguments stop the program with argparse's message.
    """
    parser = argparse.ArgumentParser(
        prog="python -m corvella.generator",
        description="Generate the source data history: its tables, then its files.",
    )
    parser.add_argument(
        "--run", required=True, help="a section of config/generator_runs.toml"
    )
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument(
        "--catalog", help="on Databricks: the catalog that gets the tables and files"
    )
    destination.add_argument(
        "--local-folder",
        type=Path,
        help="in a local run: the folder that gets the tables and files",
    )
    parser.add_argument(
        "--sale-months",
        nargs=2,
        type=parse_month,
        metavar=("FIRST", "LAST"),
        help="rebuild only these sale months (YYYY-MM), then all balances and files",
    )
    return parser.parse_args(arguments)


def parse_month(month_text: str) -> date:
    """Parse a month of the command line.

    Args:
        month_text: The month as `YYYY-MM`, such as `2026-03`.

    Returns:
        The month's first day.

    Raises:
        argparse.ArgumentTypeError: If the text is not a month in that format.
    """
    try:
        month_start = datetime.strptime(month_text, "%Y-%m").date()
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"{month_text!r} is not a month as YYYY-MM"
        ) from error
    return month_start


def build_scenario(
    run_name: str, runs_config_path: Path, seed_reader: SeedReader
) -> GenerationScenario:
    """Create a run's scenario from the config file and the policy thresholds.

    Args:
        run_name: The run's section in the config file.
        runs_config_path: The runs config file.
        seed_reader: The dbt seeds, for `dispute_window_days` on `start_date`.

    Returns:
        The scenario.

    Raises:
        KeyError: If the config has no such run, or the run lacks a setting.
        TypeError: If a setting has the wrong type.
        ValueError: If a setting has a wrong value, or no `dispute_window_days`
            is valid on `start_date`.
    """
    run_settings = read_run_settings(runs_config_path, run_name)
    missing_settings = [
        name
        for name in ("start_date", "end_date", "scale", "seed")
        if name not in run_settings
    ]
    if missing_settings:
        raise KeyError(f"run {run_name!r} lacks the settings {missing_settings}")
    start_date = run_settings["start_date"]
    if not isinstance(start_date, date):
        raise TypeError(f"start_date must be a date, got {start_date!r}")
    return GenerationScenario(
        **run_settings,  # type: ignore[arg-type]  # the scenario checks each type
        dispute_window_days=seed_reader.get_threshold_value_as_whole_number(
            "dispute_window_days", start_date
        ),
    )


def build_table_store(
    spark: SparkSession, catalog: str | None, local_folder: Path | None
) -> tuple[TableStore, Path]:
    """Choose where the run's tables and files go.

    Args:
        spark: The run's session.
        catalog: The catalog of a Databricks run.
        local_folder: The folder of a local run, used when there is no catalog.

    Returns:
        The table store, and the folder that gets a folder per source.

    Raises:
        ValueError: If neither is given, or `catalog` is not lowercase letters,
            digits and `_`.
    """
    if catalog is not None:
        return (
            UnityCatalogTableStore(spark, catalog),
            Path(f"/Volumes/{catalog}/landing/source_history"),
        )
    if local_folder is None:
        raise ValueError("give a catalog or a local folder")
    return FolderTableStore(spark, local_folder / "tables"), (
        local_folder / "source_history"
    )


def select_sale_months(
    scenario: GenerationScenario, first_month: date, last_month: date
) -> list[SaleMonth]:
    """Select the scenario's sale months between two months, both included.

    Args:
        scenario: The run's settings.
        first_month: The first day of the first month.
        last_month: The first day of the last month; may equal the first.

    Returns:
        The sale months, in order.

    Raises:
        ValueError: If `first_month` is after `last_month`, or one of them is not
            a sale month of the scenario.
    """
    check_date_order(first_month, last_month, "first_month", "last_month")
    months_by_start = {
        sale_month.first_day.replace(day=1): sale_month
        for sale_month in scenario.sale_months()
    }
    for month_start in (first_month, last_month):
        if month_start not in months_by_start:
            raise ValueError(
                f"{month_start:%Y-%m} is not a sale month of the run; they go from "
                f"{min(months_by_start):%Y-%m} to {max(months_by_start):%Y-%m}"
            )
    return [
        sale_month
        for month_start, sale_month in months_by_start.items()
        if first_month <= month_start <= last_month
    ]


def get_spark_session(is_local: bool) -> SparkSession:
    """Get the run's Spark session, in UTC.

    Args:
        is_local: Whether to start Spark on this machine; on Databricks, the
            job's session is used.

    Returns:
        The session.
    """
    session_builder = SparkSession.builder.appName("corvella-generator")
    if is_local:
        session_builder = (
            session_builder.master("local[*]")
            .config("spark.driver.memory", LOCAL_DRIVER_MEMORY)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
        )
    spark = session_builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def main() -> None:
    """Start the run the command line asks for."""
    arguments = parse_arguments()
    logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s")
    LOGGER.setLevel(logging.INFO)
    seed_reader = SeedReader(SEEDS_FOLDER)
    scenario = build_scenario(arguments.run, RUNS_CONFIG_PATH, seed_reader)
    is_local = arguments.local_folder is not None
    spark = get_spark_session(is_local)
    table_store, source_history_folder = build_table_store(
        spark, arguments.catalog, arguments.local_folder
    )
    if is_local:
        source_history_folder.mkdir(parents=True, exist_ok=True)
    generation_run = GenerationRun(
        scenario,
        BusinessCalendar(spark),
        seed_reader,
        table_store,
        source_history_folder,
        LOGGER,
    )
    if arguments.sale_months is None:
        generation_run.run()
        return
    generation_run.run_sale_months(select_sale_months(scenario, *arguments.sale_months))


if __name__ == "__main__":
    main()
