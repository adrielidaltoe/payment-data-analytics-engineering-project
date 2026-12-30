import hashlib
import logging
from collections import Counter
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.orchestrator import (
    FILE_READY_PREFIX,
    FINISHED_MONTHS_ENTITY,
    GenerationRun,
)
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.scenario import GenerationScenario
from corvella.generator.table_store import FolderTableStore

TINY_SCENARIO = GenerationScenario(
    start_date=date(2026, 10, 1),
    end_date=date(2026, 10, 31),
    scale=0.0005,
    seed=42,
    dispute_window_days=61,
)
"""One month and the shortest dispute window: payments from 1 August, three
sale months, about 20 merchants."""

SOURCE_NAMES = (
    "case_actions",
    "dispute_notifications",
    "early_alerts",
    "gateway_authorizations",
    "gateway_captures",
    "gateway_refunds",
    "gateway_voids",
    "merchant_balances",
    "merchants",
    "settlement_files",
)

STEP_ENTITIES = (
    "merchants",
    "drift_plans",
    "merchant_versions",
    "payments",
    "ordinary_refunds",
    "alerts",
    "alert_refunds",
    "disputes",
    "first_rounds",
    "merchant_balances",
)
"""The steps' tables with rows even in a run this small; a pre-arbitration or an
arbitration may not happen."""

RARE_ENTITIES = ("pre_arbitrations", "arbitrations")

REPORT_TITLES = (
    "merchant changes report",
    "merchant drift report",
    "merchant versions report",
    "payments report",
    "alerts report",
    "disputes report",
    "pre-arbitration report",
    "arbitration report",
    "gateway captures source report",
    "settlement files source report",
    "case actions source report",
)


@dataclass(frozen=True)
class CompletedRun:
    """A finished full run of the tiny scenario.

    Attributes:
        generation_run: The run, to rebuild months with.
        table_store: Its tables.
        source_history_folder: Its files.
        file_digests: Each file's SHA-256 after the full run, by relative path.
        messages: The lines it logged.
    """

    generation_run: GenerationRun
    table_store: FolderTableStore
    source_history_folder: Path
    file_digests: dict[str, str]
    messages: tuple[str, ...]


class ListHandler(logging.Handler):
    """Keeps the messages logged."""

    def __init__(self) -> None:
        """Create the handler with no message."""
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the record's message."""
        self.messages.append(record.getMessage())


def digest_files(folder: Path) -> dict[str, str]:
    """Map each file under a folder, by relative path, to its SHA-256."""
    return {
        str(file_path.relative_to(folder)): hashlib.sha256(
            file_path.read_bytes()
        ).hexdigest()
        for file_path in sorted(folder.rglob("*"))
        if file_path.is_file()
    }


def get_seeds_digest(repository_root: Path) -> str:
    """Get the digest of the real seeds, which `make_run` uses."""
    return SeedReader(repository_root / "dbt" / "seeds").get_digest()


def make_run(
    spark: SparkSession,
    repository_root: Path,
    folder: Path,
    scenario: GenerationScenario = TINY_SCENARIO,
    logger: logging.Logger | None = None,
) -> tuple[GenerationRun, FolderTableStore]:
    """Make a run whose tables and files go under `folder`."""
    table_store = FolderTableStore(spark, folder / "tables")
    (folder / "source_history").mkdir(exist_ok=True)
    generation_run = GenerationRun(
        scenario,
        BusinessCalendar(spark),
        SeedReader(repository_root / "dbt" / "seeds"),
        table_store,
        folder / "source_history",
        logger or logging.getLogger("test_orchestrator"),
    )
    return generation_run, table_store


@pytest.fixture(scope="module")
def completed_run(
    spark: SparkSession, repository_root: Path, tmp_path_factory: pytest.TempPathFactory
) -> CompletedRun:
    """Do the tiny scenario's full run once, for the tests that read it."""
    folder = tmp_path_factory.mktemp("tiny_run")
    handler = ListHandler()
    logger = logging.Logger("tiny_run", logging.INFO)
    logger.addHandler(handler)
    generation_run, table_store = make_run(spark, repository_root, folder, logger=logger)
    generation_run.run()
    source_history_folder = folder / "source_history"
    return CompletedRun(
        generation_run,
        table_store,
        source_history_folder,
        digest_files(source_history_folder),
        tuple(handler.messages),
    )


class TestGenerationRun:
    """Tests of GenerationRun, end to end on the tiny scenario."""

    @pytest.mark.end_to_end
    def test_run_writes_every_table_and_source(self, completed_run: CompletedRun) -> None:
        """SRC-F.3, SRC-C.2: every step's table is saved, and every source has
        files by arrival date, from the warm-up on."""
        for entity in STEP_ENTITIES:
            assert not completed_run.table_store.read(entity).isEmpty(), entity
        for entity in RARE_ENTITIES:
            assert "dispute_id" in completed_run.table_store.read(entity).columns
        source_folders = completed_run.source_history_folder.iterdir()
        assert sorted(folder.name for folder in source_folders) == list(SOURCE_NAMES)
        arrival_folders = {
            file_path.split("/")[1]
            for file_path in completed_run.file_digests
            if file_path.startswith("gateway_authorizations/")
        }
        assert min(arrival_folders) == "arrival_date=2026-08-01"
        assert max(arrival_folders) == "arrival_date=2026-10-31"

    @pytest.mark.end_to_end
    def test_run_writes_every_file_ready_row(self, completed_run: CompletedRun) -> None:
        """SRC-F.3: writing by arrival month leaves no row of a source out."""
        for source_name in SOURCE_NAMES:
            source_folder = completed_run.source_history_folder / source_name
            files = [path for path in source_folder.rglob("*") if path.is_file()]
            line_count = sum(
                len(path.read_text(encoding="utf-8").splitlines()) for path in files
            )
            header_count = sum(path.suffix == ".csv" for path in files)
            file_ready_table = completed_run.table_store.read(
                f"{FILE_READY_PREFIX}{source_name}"
            )

            assert line_count - header_count == file_ready_table.count(), source_name

    @pytest.mark.end_to_end
    def test_run_logs_every_report(self, completed_run: CompletedRun) -> None:
        assert set(REPORT_TITLES) <= set(completed_run.messages)

    @pytest.mark.end_to_end
    def test_run_sale_months_after_full_run_same_tables_and_files(
        self, completed_run: CompletedRun
    ) -> None:
        """SRC-C.4: rebuilding a sale month gives the same rows and files, and leaves
        alone what isn't a source's folder."""
        other_file = completed_run.source_history_folder / "notes.txt"
        other_file.write_text("kept", encoding="utf-8")
        table_store = completed_run.table_store
        month_entities = (*STEP_ENTITIES[3:9], *RARE_ENTITIES)
        rows_before = {
            entity: Counter(table_store.read(entity).collect())
            for entity in month_entities
        }

        completed_run.generation_run.run_sale_months(TINY_SCENARIO.sale_months()[-1:])

        for entity, expected_rows in rows_before.items():
            assert Counter(table_store.read(entity).collect()) == expected_rows, entity
        assert other_file.read_text(encoding="utf-8") == "kept"
        other_file.unlink()
        assert (
            digest_files(completed_run.source_history_folder)
            == completed_run.file_digests
        )

    def test_init_missing_source_history_folder_raises_error(
        self, spark: SparkSession, repository_root: Path, tmp_path: Path
    ) -> None:
        with pytest.raises(ValueError, match="source_history_folder .*missing is not"):
            GenerationRun(
                TINY_SCENARIO,
                BusinessCalendar(spark),
                SeedReader(repository_root / "dbt" / "seeds"),
                FolderTableStore(spark, tmp_path),
                tmp_path / "missing",
                logging.getLogger("test_orchestrator"),
            )


class TestPartialRunChecks:
    """Tests of the checks before a partial run, on hand-made month records."""

    @staticmethod
    def save_finished_months(
        table_store: FolderTableStore,
        scenario: GenerationScenario,
        month_count: int,
        seeds_digest: str,
    ) -> None:
        """Record the scenario's first months as finished, and the next as not."""
        settings = (
            scenario.start_date,
            scenario.end_date,
            scenario.scale,
            scenario.seed,
            scenario.dispute_window_days,
            seeds_digest,
        )
        schema = (
            "first_sale_date date, start_date date, end_date date, scale double, "
            "seed bigint, dispute_window_days int, seeds_digest string"
        )
        for position, sale_month in enumerate(scenario.sale_months()):
            rows = [(sale_month.first_day, *settings)] if position < month_count else []
            table_store.save_month(
                FINISHED_MONTHS_ENTITY,
                table_store.spark.createDataFrame(rows, schema),
                sale_month,
            )

    def test_run_sale_months_other_month_unfinished_raises_error(
        self, spark: SparkSession, repository_root: Path, tmp_path: Path
    ) -> None:
        """A run that stopped in its second month can't rebuild only the third."""
        generation_run, table_store = make_run(spark, repository_root, tmp_path)
        self.save_finished_months(
            table_store, TINY_SCENARIO, 1, get_seeds_digest(repository_root)
        )

        with pytest.raises(ValueError, match=r"\['2026-09'\] are not finished"):
            generation_run.run_sale_months(TINY_SCENARIO.sale_months()[2:])

    def test_run_sale_months_other_settings_raises_error(
        self, spark: SparkSession, repository_root: Path, tmp_path: Path
    ) -> None:
        """Months built with another seed can't be mixed with this run's."""
        generation_run, table_store = make_run(spark, repository_root, tmp_path)
        other_scenario = replace(TINY_SCENARIO, seed=43)
        self.save_finished_months(
            table_store, other_scenario, 2, get_seeds_digest(repository_root)
        )

        with pytest.raises(
            ValueError, match=r"\['2026-08', '2026-09'\] were built with other settings"
        ):
            generation_run.run_sale_months(TINY_SCENARIO.sale_months()[2:])

    def test_run_sale_months_other_seeds_raises_error(
        self, spark: SparkSession, repository_root: Path, tmp_path: Path
    ) -> None:
        """Months built before a seed file changed can't be mixed with this run's."""
        generation_run, table_store = make_run(spark, repository_root, tmp_path)
        self.save_finished_months(table_store, TINY_SCENARIO, 2, "digest of older seeds")

        with pytest.raises(
            ValueError, match=r"\['2026-08', '2026-09'\] were built with other settings"
        ):
            generation_run.run_sale_months(TINY_SCENARIO.sale_months()[2:])

    def test_run_sale_months_after_interrupted_clear_raises_error(
        self,
        spark: SparkSession,
        repository_root: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A full run that stops while clearing the store leaves no month finished,
        so a partial run can't use the tables that are left."""
        generation_run, table_store = make_run(spark, repository_root, tmp_path)
        self.save_finished_months(
            table_store, TINY_SCENARIO, 3, get_seeds_digest(repository_root)
        )

        def stop_clearing() -> None:
            raise InterruptedError("stopped while clearing")

        monkeypatch.setattr(table_store, "clear", stop_clearing)
        with pytest.raises(InterruptedError, match="stopped while clearing"):
            generation_run.run()

        with pytest.raises(KeyError, match=FINISHED_MONTHS_ENTITY):
            generation_run.run_sale_months(TINY_SCENARIO.sale_months()[2:])

    def test_run_sale_months_every_month_raises_error(
        self, spark: SparkSession, repository_root: Path, tmp_path: Path
    ) -> None:
        generation_run, _ = make_run(spark, repository_root, tmp_path)

        with pytest.raises(ValueError, match="must keep at least one sale month"):
            generation_run.run_sale_months(TINY_SCENARIO.sale_months())
