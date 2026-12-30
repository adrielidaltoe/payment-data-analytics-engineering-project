from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from corvella.generator.__main__ import (
    RUNS_CONFIG_PATH,
    SEEDS_FOLDER,
    build_scenario,
    build_table_store,
    parse_arguments,
    select_sale_months,
)
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.scenario import GenerationScenario, SaleMonth
from corvella.generator.table_store import FolderTableStore, UnityCatalogTableStore

SCENARIO = GenerationScenario(
    start_date=date(2026, 9, 1),
    end_date=date(2026, 10, 31),
    scale=0.001,
    seed=42,
    dispute_window_days=70,
)
"""Sale months from 2026-06 (from the 23rd) to 2026-10."""


class TestBuildScenario:
    """Tests of build_scenario, on the real config and seeds."""

    def test_build_scenario_test_run_from_config_and_seed(self) -> None:
        """SRC-C.1, SRC-C.2, SRC-C.3: the window, scale and seed come from the
        config, and the dispute window from the policy seed."""
        scenario = build_scenario("test_run", RUNS_CONFIG_PATH, SeedReader(SEEDS_FOLDER))

        assert scenario == GenerationScenario(
            start_date=date(2026, 9, 1),
            end_date=date(2026, 10, 31),
            scale=0.001,
            seed=42,
            dispute_window_days=120,
        )

    def test_build_scenario_missing_setting_raises_error(self, tmp_path: Path) -> None:
        config_path = tmp_path / "runs.toml"
        config_path.write_text("[short]\nstart_date = 2026-09-01\n", encoding="utf-8")

        with pytest.raises(KeyError, match="'short' lacks.*'end_date', 'scale', 'seed'"):
            build_scenario("short", config_path, SeedReader(SEEDS_FOLDER))

    def test_build_scenario_start_date_not_date_raises_error(
        self, tmp_path: Path
    ) -> None:
        config_path = tmp_path / "runs.toml"
        config_path.write_text(
            '[short]\nstart_date = "2026-09-01"\nend_date = 2026-10-31\n'
            "scale = 0.001\nseed = 42\n",
            encoding="utf-8",
        )

        with pytest.raises(TypeError, match="start_date must be a date, got '2026-09"):
            build_scenario("short", config_path, SeedReader(SEEDS_FOLDER))


class TestParseArguments:
    """Tests of parse_arguments."""

    def test_parse_arguments_catalog_or_folder(self) -> None:
        on_databricks = parse_arguments(["--run", "full_history", "--catalog", "dev"])
        on_laptop = parse_arguments(["--run", "test_run", "--local-folder", "/tmp/run"])

        assert (on_databricks.catalog, on_databricks.local_folder) == ("dev", None)
        assert (on_laptop.catalog, on_laptop.local_folder) == (None, Path("/tmp/run"))
        assert on_databricks.sale_months is None

    def test_parse_arguments_sale_months_first_days(self) -> None:
        arguments = parse_arguments(
            ["--run", "test_run", "--catalog", "dev", "--sale-months"]
            + ["2026-03", "2026-05"]
        )

        assert arguments.sale_months == [date(2026, 3, 1), date(2026, 5, 1)]

    @pytest.mark.parametrize(
        ("destination", "expected_message"),
        [
            ([], "one of the arguments --catalog --local-folder is required"),
            (["--catalog", "dev", "--local-folder", "/tmp/run"], "not allowed with"),
        ],
    )
    def test_parse_arguments_both_or_neither_raises_error(
        self,
        capsys: pytest.CaptureFixture[str],
        destination: list[str],
        expected_message: str,
    ) -> None:
        with pytest.raises(SystemExit):
            parse_arguments(["--run", "test_run", *destination])

        assert expected_message in capsys.readouterr().err

    def test_parse_arguments_invalid_month_raises_error(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        with pytest.raises(SystemExit):
            parse_arguments(
                ["--run", "test_run", "--catalog", "dev", "--sale-months"]
                + ["2026-03", "2026-13"]
            )

        assert "'2026-13' is not a month as YYYY-MM" in capsys.readouterr().err


class TestSelectSaleMonths:
    """Tests of select_sale_months."""

    def test_select_sale_months_first_to_last(self) -> None:
        """Both months are included; the first starts on the day payments start."""
        sale_months = select_sale_months(SCENARIO, date(2026, 6, 1), date(2026, 7, 1))

        assert sale_months == [
            SaleMonth(first_day=date(2026, 6, 23), last_day=date(2026, 6, 30)),
            SaleMonth(first_day=date(2026, 7, 1), last_day=date(2026, 7, 31)),
        ]

    def test_select_sale_months_outside_run_raises_error(self) -> None:
        with pytest.raises(
            ValueError,
            match="2026-11 is not a sale month.*from 2026-06 to 2026-10",
        ):
            select_sale_months(SCENARIO, date(2026, 10, 1), date(2026, 11, 1))

    def test_select_sale_months_first_after_last_raises_error(self) -> None:
        with pytest.raises(ValueError, match="2026-08-01.*2026-07-01"):
            select_sale_months(SCENARIO, date(2026, 8, 1), date(2026, 7, 1))


class TestBuildTableStore:
    """Tests of build_table_store."""

    def test_build_table_store_by_argument(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        catalog_store, volume_folder = build_table_store(spark, "corvella_dev", None)
        folder_store, local_files_folder = build_table_store(spark, None, tmp_path)

        assert isinstance(catalog_store, UnityCatalogTableStore)
        assert volume_folder == Path("/Volumes/corvella_dev/landing/source_history")
        assert isinstance(folder_store, FolderTableStore)
        assert local_files_folder == tmp_path / "source_history"

    def test_build_table_store_invalid_catalog_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(ValueError, match="catalog.*'Corvella'"):
            build_table_store(spark, "Corvella", None)

    def test_build_table_store_no_destination_raises_error(
        self, spark: SparkSession
    ) -> None:
        with pytest.raises(ValueError, match="give a catalog or a local folder"):
            build_table_store(spark, None, None)
