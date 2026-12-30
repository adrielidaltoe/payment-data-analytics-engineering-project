"""Runs every step of the generator in order, over the whole history.

`GenerationRun` holds no business rule: it calls the builders and the sources,
saves each step's table in the `TableStore`, reads it back for the next step,
and writes each step's report to the log. The steps run in four stages: the
merchants once, the business rules one sale month at a time, the balances once,
then each source's files one arrival month at a time.
"""

import logging
import shutil
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from corvella.generator.business_rules.alerts import AlertBuilder
from corvella.generator.business_rules.balances import BalanceBuilder
from corvella.generator.business_rules.dispute_rounds import DisputeRoundBuilder
from corvella.generator.business_rules.disputes import DisputeBuilder
from corvella.generator.business_rules.later_rounds import (
    ArbitrationBuilder,
    PreArbitrationBuilder,
)
from corvella.generator.business_rules.merchant_drift import MerchantDrift
from corvella.generator.business_rules.merchant_timeline import MerchantTimeline
from corvella.generator.business_rules.merchant_versions import MerchantVersionBuilder
from corvella.generator.business_rules.merchants import MerchantPopulation
from corvella.generator.business_rules.payment_lifecycle import (
    build_payment_paths,
    summarize_payment_paths,
)
from corvella.generator.business_rules.payment_volume import PaymentVolume
from corvella.generator.business_rules.payments import PaymentBuilder
from corvella.generator.business_rules.refunds import RefundBuilder
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_utc_session
from corvella.generator.core.count_report import CountReport
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.scenario import GenerationScenario, SaleMonth
from corvella.generator.sources.factory import SourceGeneratorFactory
from corvella.generator.table_store import TableStore

JOINED_ENTITIES = {
    "refunds": ("ordinary_refunds", "alert_refunds"),
    "dispute_rounds": ("first_rounds", "pre_arbitrations", "arbitrations"),
}
"""The tables the builders and sources read as one, each saved by several steps.

Each step has its own table, so rebuilding a month's step replaces only its own
rows (decision C of task 29)."""

FILE_READY_PREFIX = "file_ready_"
"""Start of the name of each source's file-ready table."""

FINISHED_MONTHS_ENTITY = "finished_months"
"""The run's own record of the sale months it finished (decision I of task 29)."""

_FINISHED_MONTH_COLUMN = "first_sale_date"
_FINISHED_MONTHS_SCHEMA = StructType(
    [
        StructField(_FINISHED_MONTH_COLUMN, DateType()),
        StructField("start_date", DateType()),
        StructField("end_date", DateType()),
        StructField("scale", DoubleType()),
        StructField("seed", LongType()),
        StructField("dispute_window_days", IntegerType()),
        StructField("seeds_digest", StringType()),
    ]
)
"""A finished month, then the scenario's settings and the seeds it was built with."""


class _FinishedMonths:
    """Records which sale months are finished, and with which settings and seeds.

    A run that stops in the middle of a month leaves some of its tables saved.
    Without this record, a later partial run would build the balances and files
    from that incomplete month, with no error.
    """

    def __init__(
        self, scenario: GenerationScenario, seeds_digest: str, table_store: TableStore
    ) -> None:
        """Create the record of one run.

        Args:
            scenario: The run's settings, saved with each finished month.
            seeds_digest: The fingerprint of the run's seeds, saved with them.
            table_store: Where the record is saved.
        """
        self._table_store = table_store
        self._sale_months = scenario.sale_months()
        self._settings = (
            scenario.start_date,
            scenario.end_date,
            float(scenario.scale),
            scenario.seed,
            scenario.dispute_window_days,
            seeds_digest,
        )

    def forget_months(self) -> None:
        """Delete the whole record, before a full run drops any other table.

        If the full run then stops, no table left from an earlier run looks
        finished.
        """
        self._table_store.drop(FINISHED_MONTHS_ENTITY)

    def mark_unfinished(self, sale_month: SaleMonth) -> None:
        """Remove a month's record, before its first step.

        Args:
            sale_month: The month about to be built.
        """
        self._save_rows(sale_month, [])

    def mark_finished(self, sale_month: SaleMonth) -> None:
        """Record a month as finished, after its last step.

        Args:
            sale_month: The month just built.
        """
        self._save_rows(sale_month, [(sale_month.first_day, *self._settings)])

    def check_other_months(self, rebuilt_months: Sequence[SaleMonth]) -> None:
        """Check that every month a partial run keeps is finished, with its settings.

        Args:
            rebuilt_months: The months the partial run rebuilds.

        Raises:
            KeyError: If no run saved a month in the store.
            ValueError: If the partial run keeps no month, so nothing shows which
                settings the merchants were built with; or if a kept month is
                unfinished, or was built with other settings or seeds.
        """
        kept_months = [
            month for month in self._sale_months if month not in rebuilt_months
        ]
        if not kept_months:
            raise ValueError(
                "a partial run must keep at least one sale month; "
                "to rebuild them all, do a full run"
            )
        settings_by_date = {
            row[0]: tuple(row[1:])
            for row in self._table_store.read(FINISHED_MONTHS_ENTITY).collect()
        }
        # Other settings first: they can also change the first sale month's date.
        other_settings_months = [
            f"{first_sale_date:%Y-%m}"
            for first_sale_date, settings in sorted(settings_by_date.items())
            if settings != self._settings
        ]
        if other_settings_months:
            raise ValueError(
                f"sale months {other_settings_months} were built with other settings "
                "or seeds; do a full run"
            )
        unfinished_months = [
            f"{month.first_day:%Y-%m}"
            for month in kept_months
            if month.first_day not in settings_by_date
        ]
        if unfinished_months:
            raise ValueError(
                f"sale months {unfinished_months} are not finished; "
                "rebuild them in the same partial run"
            )

    def _save_rows(self, sale_month: SaleMonth, rows: list[tuple[object, ...]]) -> None:
        """Replace a month's record.

        Args:
            sale_month: The month.
            rows: One row when it is finished, none when it isn't.
        """
        month_record = self._table_store.spark.createDataFrame(
            rows, _FINISHED_MONTHS_SCHEMA
        )
        self._table_store.save_month(FINISHED_MONTHS_ENTITY, month_record, sale_month)


class GenerationRun:
    """Builds the generator's tables and writes every source's files.

    Example:
        generation_run = GenerationRun(
            scenario, calendar, seed_reader, table_store, source_history_folder, logger
        )
        generation_run.run()
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        seed_reader: SeedReader,
        table_store: TableStore,
        source_history_folder: Path,
        logger: logging.Logger,
    ) -> None:
        """Create the run, with every builder it calls.

        Args:
            scenario: The run's settings.
            calendar: US Eastern business days and hours.
            seed_reader: The dbt seeds: merchant categories, reason codes and the
                policy thresholds, read as valid on `start_date`.
            table_store: Where the tables are saved.
            source_history_folder: The folder that gets a folder per source; it
                must exist.
            logger: The log the reports are written to.

        Raises:
            ValueError: If `source_history_folder` is not a folder, the session is
                not in UTC, or no threshold is valid on `start_date`.
            KeyError: If a threshold is not in the seed.
        """
        if not source_history_folder.is_dir():
            raise ValueError(
                f"source_history_folder {source_history_folder} is not a folder"
            )
        check_utc_session(table_store.spark)
        self._scenario = scenario
        self._calendar = calendar
        self._table_store = table_store
        self._source_history_folder = source_history_folder
        self._logger = logger
        self._finished_months = _FinishedMonths(
            scenario, seed_reader.get_digest(), table_store
        )
        self._source_factory = SourceGeneratorFactory(scenario, calendar)
        self._create_merchant_builders(seed_reader)
        self._create_sale_month_builders(seed_reader)
        self._balance_builder = BalanceBuilder.from_seeds(scenario, calendar, seed_reader)

    def run(self) -> None:
        """Do a full run: clear what an earlier run left, then the four stages.

        It drops the store's tables and deletes each source's folder in
        `source_history_folder`, and nothing else.
        """
        self._finished_months.forget_months()
        self._table_store.clear()
        self._clear_source_folders()
        self.build_merchant_tables()
        for sale_month in self._scenario.sale_months():
            self.build_sale_month_tables(sale_month)
        self._build_balances_and_files()

    def run_sale_months(self, sale_months: Sequence[SaleMonth]) -> None:
        """Do a partial run: rebuild some sale months, then the balances and files.

        The merchants and the other months are kept as they were saved. The
        balances and files are always built again in full: they read every month.

        Args:
            sale_months: The months to rebuild, from the scenario's `sale_months`.

        Raises:
            KeyError: If no run saved a month in the store.
            ValueError: If `sale_months` is every month of the scenario, or another
                month is unfinished or was built with other settings or seeds.
        """
        self._finished_months.check_other_months(sale_months)
        for sale_month in sale_months:
            self.build_sale_month_tables(sale_month)
        self._clear_source_folders()
        self._build_balances_and_files()

    def build_merchant_tables(self) -> None:
        """Build the merchants, their drift plans and their versions (stage 1).

        The merchant plans and changes are not saved: only this stage reads them.
        """
        self._logger.info("building the merchants")
        merchants = self._save_and_read(
            "merchants",
            self._merchant_population.build_merchants(self._table_store.spark),
        )
        merchant_plans = self._merchant_timeline.build_merchant_plans(merchants)
        ordinary_changes = self._merchant_timeline.build_changes(merchant_plans)
        self._log_report(self._merchant_timeline.summarize_changes(ordinary_changes))
        drift_plans = self._save_and_read(
            "drift_plans", self._merchant_drift.build_drift_plans(merchant_plans)
        )
        self._log_report(
            self._merchant_drift.summarize_drift_plans(drift_plans, ordinary_changes)
        )
        changes = self._merchant_drift.apply_drifts(ordinary_changes, drift_plans)
        versions = self._save_and_read(
            "merchant_versions", self._version_builder.build_versions(changes)
        )
        self._log_report(self._version_builder.summarize_versions(versions, changes))

    def build_sale_month_tables(self, sale_month: SaleMonth) -> None:
        """Build a sale month's payments and all that follows from them (stage 2).

        It needs only the merchant tables, never another month. The month is
        recorded as finished after its last step.

        Args:
            sale_month: The month to build.
        """
        self._logger.info(f"building the sale month {sale_month.first_day:%Y-%m}")
        self._finished_months.mark_unfinished(sale_month)
        self._build_payments(sale_month)
        self._build_refunds_and_alerts(sale_month)
        self._build_disputes(sale_month)
        self._build_dispute_rounds(sale_month)
        self._finished_months.mark_finished(sale_month)

    def build_balance_table(self) -> None:
        """Build every merchant's daily balances, from every month's tables (stage 3)."""
        self._logger.info("building the merchant balances")
        balances = self._save_and_read(
            "merchant_balances",
            self._balance_builder.build_balances(
                self._read_entity("merchant_versions"),
                self._read_entity("payments"),
                self._read_entity("refunds"),
                self._read_entity("disputes"),
                self._read_entity("dispute_rounds"),
            ),
        )
        self._log_report(self._balance_builder.summarize_balances(balances))

    def write_source_files(self, source_name: str) -> None:
        """Build a source's file-ready table and write its files (stage 4).

        The files are written one arrival month at a time, from the day payments
        start to `end_date`: the same periods as the sale months.

        Args:
            source_name: The source, such as `gateway_captures`.

        Raises:
            KeyError: If the source is not in the factory's registry.
        """
        self._logger.info(f"writing the files of {source_name}")
        source = self._source_factory.create(source_name)
        generator_tables = {
            entity: self._read_entity(entity) for entity in source.input_entities
        }
        file_ready_table = self._save_and_read(
            f"{FILE_READY_PREFIX}{source_name}",
            source.build_source_table(generator_tables),
        )
        self._log_report(
            source.summarize_source_table(file_ready_table, generator_tables)
        )
        file_count = 0
        for arrival_month in self._scenario.sale_months():
            written_files = source.write_files(
                file_ready_table,
                self._source_history_folder,
                arrival_month.first_day,
                arrival_month.last_day,
            )
            file_count += len(written_files)
        self._logger.info(f"{source_name}: {file_count:,} files written")

    def _create_merchant_builders(self, seed_reader: SeedReader) -> None:
        """Create the builders of stage 1.

        Args:
            seed_reader: The dbt seeds.
        """
        merchant_categories = seed_reader.get_merchant_categories()
        self._merchant_population = MerchantPopulation(
            self._scenario, merchant_categories
        )
        self._merchant_timeline = MerchantTimeline(
            self._scenario, self._calendar, merchant_categories
        )
        self._merchant_drift = MerchantDrift(
            self._scenario,
            self._calendar,
            self._merchant_population.count_merchants_at_start()
            + self._merchant_population.count_new_merchants(),
            seed_reader.get_threshold_value("watch_line", self._scenario.start_date),
            seed_reader.get_threshold_value(
                "network_merchant_limit", self._scenario.start_date
            ),
        )
        self._version_builder = MerchantVersionBuilder(self._scenario, self._calendar)

    def _create_sale_month_builders(self, seed_reader: SeedReader) -> None:
        """Create the builders of stage 2.

        Args:
            seed_reader: The dbt seeds.
        """
        self._payment_volume = PaymentVolume(self._scenario, self._calendar)
        self._payment_builder = PaymentBuilder(self._scenario, self._calendar)
        self._refund_builder = RefundBuilder(self._scenario, self._calendar)
        self._alert_builder = AlertBuilder(self._scenario, self._calendar)
        self._dispute_builder = DisputeBuilder(
            self._scenario, self._calendar, seed_reader.get_reason_codes()
        )
        self._first_round_builder = DisputeRoundBuilder(
            self._scenario,
            self._calendar,
            seed_reader.get_threshold_value(
                "auto_accept_limit", self._scenario.start_date
            ),
        )
        self._pre_arbitration_builder = PreArbitrationBuilder(
            self._scenario, self._calendar
        )
        self._arbitration_builder = ArbitrationBuilder(self._scenario, self._calendar)

    def _build_payments(self, sale_month: SaleMonth) -> None:
        """Build the month's payments, with their paths.

        Args:
            sale_month: The month to build.
        """
        merchant_days = self._payment_volume.build_merchant_payment_dates(
            self._read_entity("merchants"),
            self._read_entity("merchant_versions"),
            sale_month,
        )
        payment_counts = self._payment_volume.count_merchant_payment_dates(
            merchant_days, sale_month
        )
        new_payments = self._payment_builder.build_payments(
            self._payment_volume.build_payment_slots(payment_counts), sale_month
        )
        payments = self._save_and_read(
            "payments",
            build_payment_paths(new_payments, self._scenario, self._calendar),
            sale_month,
        )
        self._log_report(
            self._payment_builder.summarize_payments(payments, payment_counts)
        )
        for report in summarize_payment_paths(payments, self._scenario, self._calendar):
            self._log_report(report)

    def _build_refunds_and_alerts(self, sale_month: SaleMonth) -> None:
        """Build the month's ordinary refunds, its alerts, and the alerts' refunds.

        Args:
            sale_month: The month to build.
        """
        payments = self._read_entity("payments", sale_month)
        ordinary_refunds = self._save_and_read(
            "ordinary_refunds", self._refund_builder.build_refunds(payments), sale_month
        )
        alerts = self._save_and_read(
            "alerts",
            self._alert_builder.build_alerts(payments, ordinary_refunds),
            sale_month,
        )
        self._table_store.save_month(
            "alert_refunds", self._alert_builder.build_alert_refunds(alerts), sale_month
        )
        refunds = self._read_entity("refunds", sale_month)
        self._log_report(self._refund_builder.summarize_refunds(refunds, payments))
        self._log_report(self._alert_builder.summarize_alerts(alerts, payments, refunds))

    def _build_disputes(self, sale_month: SaleMonth) -> None:
        """Build the disputes on the month's sales.

        Args:
            sale_month: The month to build.
        """
        payments = self._read_entity("payments", sale_month)
        disputes = self._save_and_read(
            "disputes",
            self._dispute_builder.build_disputes(
                payments,
                self._read_entity("refunds", sale_month),
                self._read_entity("alerts", sale_month),
                self._read_entity("merchant_versions"),
                self._read_entity("drift_plans"),
            ),
            sale_month,
        )
        self._log_report(self._dispute_builder.summarize_disputes(disputes, payments))

    def _build_dispute_rounds(self, sale_month: SaleMonth) -> None:
        """Build the rounds of the month's disputes, each stage from the saved one before.

        Args:
            sale_month: The month to build.
        """
        disputes = self._read_entity("disputes", sale_month)
        first_rounds = self._save_and_read(
            "first_rounds",
            self._first_round_builder.build_first_rounds(disputes),
            sale_month,
        )
        self._log_report(
            self._first_round_builder.summarize_first_rounds(first_rounds, disputes)
        )
        pre_arbitrations = self._save_and_read(
            "pre_arbitrations",
            self._pre_arbitration_builder.build_rounds(first_rounds),
            sale_month,
        )
        self._log_report(
            self._pre_arbitration_builder.summarize_rounds(pre_arbitrations, first_rounds)
        )
        arbitrations = self._save_and_read(
            "arbitrations",
            self._arbitration_builder.build_rounds(pre_arbitrations),
            sale_month,
        )
        self._log_report(
            self._arbitration_builder.summarize_rounds(arbitrations, pre_arbitrations)
        )

    def _build_balances_and_files(self) -> None:
        """Do stages 3 and 4, which read every sale month."""
        self.build_balance_table()
        for source_name in self._source_factory.get_source_names():
            self.write_source_files(source_name)

    def _clear_source_folders(self) -> None:
        """Delete each source's folder in `source_history_folder`, and nothing else."""
        for source_name in self._source_factory.get_source_names():
            source_folder = self._source_history_folder / source_name
            if source_folder.exists():
                shutil.rmtree(source_folder)

    def _save_and_read(
        self, entity: str, table: DataFrame, sale_month: SaleMonth | None = None
    ) -> DataFrame:
        """Save a step's table and read it back, so the next step starts from its rows.

        Args:
            entity: The table's name in the store.
            table: The step's table.
            sale_month: The month it belongs to; none for a table saved once.

        Returns:
            The saved rows.
        """
        if sale_month is None:
            self._table_store.save(entity, table)
            return self._table_store.read(entity)
        self._table_store.save_month(entity, table, sale_month)
        return self._table_store.read_month(entity, sale_month)

    def _read_entity(self, entity: str, sale_month: SaleMonth | None = None) -> DataFrame:
        """Read a table as the builders and sources know it, joining its steps' tables.

        Args:
            entity: The table, such as `payments`, or one of `JOINED_ENTITIES`.
            sale_month: The month to read; none for the whole table.

        Returns:
            The rows; for `refunds` and `dispute_rounds`, those of every step.
        """
        saved_tables = [
            self._table_store.read(saved_entity)
            if sale_month is None
            else self._table_store.read_month(saved_entity, sale_month)
            for saved_entity in JOINED_ENTITIES.get(entity, (entity,))
        ]
        joined_table = saved_tables[0]
        for saved_table in saved_tables[1:]:
            joined_table = joined_table.unionByName(saved_table)
        return joined_table

    def _log_report(self, report: CountReport) -> None:
        """Write a step's report to the run's log.

        Args:
            report: The report.
        """
        report.write_to_log(self._logger)
