"""Data quality checks on the files a generator run wrote.

`SourceFiles` reads the files as the pipeline will, each value as the text in
the file. `DataQualityChecker` looks for rows that break a rule of the source
data spec: IDs, references between sources, card data, amounts, payment paths
and file folders. It reads only the files, never the generator's own tables, so
a mistake in how the steps are joined can't hide. The tests run it on small
histories; the generator job runs it on the full one.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from functools import reduce
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from corvella.generator.business_rules.disputes import UNMATCHED_REFERENCE_SHARE
from corvella.generator.business_rules.payment_path_format import BATCH_CLOSE_SECONDS
from corvella.generator.business_rules.payments import RISK_ENGINE_THRESHOLD
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import (
    CountCheck,
    CountReport,
    build_exact_count_check,
    build_share_count_check,
)
from corvella.generator.core.identifiers import (
    CODE_ALPHABET,
    CODE_LENGTH,
    CodedPrefix,
    NumberedPrefix,
)
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import SourceGeneratorFactory

SOURCE_FILE_COLUMN = "source_file"
"""Name of the file a row was read from."""

ARRIVAL_DATE_COLUMN = "arrival_date"
"""Date of the folder a row was read from, as text."""

CHECK_NAME_COLUMN = "check_name"
RECORD_ID_COLUMN = "record_id"

WINDOW_END_DAYS = 4
"""Last days of the window in which a referenced record may be missing: its file
can be 48 hours late, a merchant change 3 days, a settlement file a weekend, and
nothing that arrives after `end_date` is written (decision C2 of task 30)."""

EXAMPLE_COUNT = 5
"""How many broken rows the report names for each check."""

ROW_KEYS: Mapping[str, tuple[str, ...]] = {
    "case_actions": ("action_id",),
    "dispute_notifications": ("notification_id",),
    "early_alerts": ("alert_event_id",),
    "gateway_authorizations": ("authorization_id",),
    "gateway_captures": ("capture_id",),
    "gateway_refunds": ("refund_id",),
    "gateway_voids": ("void_id",),
    "merchant_balances": ("merchant_id", "balance_date"),
    "merchants": ("merchant_id", "updated_at"),
    "settlement_files": ("file_name", "line_number"),
}
"""The columns that identify a row of each source."""

RESENT_SOURCES = frozenset(
    {
        "dispute_notifications",
        "gateway_authorizations",
        "gateway_captures",
        "gateway_refunds",
        "gateway_voids",
    }
)
"""The sources that resend some events in a later file (SRC-T.1)."""

AMOUNT_COLUMNS = frozenset(
    {
        "acquirer_fee",
        "amount",
        "available_balance",
        "captured_amount",
        "gross_amount",
        "interchange_fee",
        "net_amount",
        "network_fee",
        "refund_amount",
        "reserve_balance",
        "void_amount",
        "written_off_amount",
    }
)

_AMOUNT_PATTERN = r"^-?[0-9]+\.[0-9]{2}$"
_CARD_NUMBER_PATTERN = r"(^|[^0-9])[0-9]{13,19}([^0-9]|$)"
"""A run of 13 to 19 digits, a card number's length. The 23-digit
`acquirer_reference` is longer."""

_TIMESTAMP_PATTERN = "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
_DATE_PATTERN = "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"

TIME_PATTERNS: Mapping[str, str] = {
    "action_ts": _TIMESTAMP_PATTERN,
    "alert_ts": _TIMESTAMP_PATTERN,
    "balance_date": _DATE_PATTERN,
    "event_ts": _TIMESTAMP_PATTERN,
    "onboarding_date": _DATE_PATTERN,
    "received_ts": _TIMESTAMP_PATTERN,
    "settlement_date": _DATE_PATTERN,
    "updated_at": _TIMESTAMP_PATTERN,
}
"""The format of each time column that is never empty, by name (SRC-C.5)."""


def _build_coded_id_pattern(prefix: CodedPrefix) -> str:
    """Build the pattern of an ID made of a prefix and a code.

    Args:
        prefix: The kind of ID.
    """
    return f"^{prefix.value}_[{CODE_ALPHABET}]{{{CODE_LENGTH}}}$"


def _build_numbered_id_pattern(prefix: NumberedPrefix) -> str:
    """Build the pattern of an ID made of a prefix and a zero-padded number.

    Args:
        prefix: The kind of ID.
    """
    return f"^{prefix.text}_[0-9]{{{prefix.width}}}$"


ID_PATTERNS: Mapping[str, str] = {
    "account_manager_id": _build_numbered_id_pattern(NumberedPrefix.ACCOUNT_MANAGER),
    "acquirer_reference": "^[0-9]{23}$",
    "action_id": _build_coded_id_pattern(CodedPrefix.CASE_ACTION),
    "actor": f"{_build_numbered_id_pattern(NumberedPrefix.ANALYST)}|^merchant$|^system$",
    "alert_event_id": _build_coded_id_pattern(CodedPrefix.ALERT_EVENT),
    "alert_id": _build_coded_id_pattern(CodedPrefix.ALERT),
    "authorization_id": _build_coded_id_pattern(CodedPrefix.AUTHORIZATION),
    "batch_id": f"^bat_[0-9]{{8}}_[0-9]{{{NumberedPrefix.MERCHANT.width}}}$",
    "capture_id": _build_coded_id_pattern(CodedPrefix.CAPTURE),
    "dispute_id": _build_coded_id_pattern(CodedPrefix.DISPUTE),
    "merchant_id": _build_numbered_id_pattern(NumberedPrefix.MERCHANT),
    "notification_id": _build_coded_id_pattern(CodedPrefix.NOTIFICATION),
    "payment_id": _build_coded_id_pattern(CodedPrefix.PAYMENT),
    "refund_id": _build_coded_id_pattern(CodedPrefix.REFUND),
    "void_id": _build_coded_id_pattern(CodedPrefix.VOID),
}
"""The format of each ID column, by name; it is the same in every source."""

NULLABLE_IDS = frozenset({("gateway_voids", "capture_id")})
"""The ID columns that may be empty: a void before capture has no capture."""


@dataclass(frozen=True)
class _Reference:
    """A column of one source that must hold a record of another.

    Attributes:
        name: The check's name, for the report.
        source_name: The source with the reference.
        time_column: Its column that says when the row happened.
        key_columns: The columns both sources share; the record must match them all,
            so a row can't point to another payment's record.
        target_name: The source with the record.
        condition: SQL condition on the referring rows; every row if not given.
        target_condition: SQL condition on the records; every row if not given.
    """

    name: str
    source_name: str
    time_column: str
    key_columns: tuple[str, ...]
    target_name: str
    condition: str = "true"
    target_condition: str = "true"


_IS_SALE = "transaction_type = 'sale'"

REFERENCES = (
    _Reference(
        "captures without their authorization",
        "gateway_captures",
        "event_ts",
        ("payment_id", "authorization_id"),
        "gateway_authorizations",
    ),
    _Reference(
        "voids without their authorization",
        "gateway_voids",
        "event_ts",
        ("payment_id", "authorization_id"),
        "gateway_authorizations",
    ),
    _Reference(
        "refunds without their authorization",
        "gateway_refunds",
        "event_ts",
        ("payment_id",),
        "gateway_authorizations",
    ),
    _Reference(
        "settlement lines without their authorization",
        "settlement_files",
        "settlement_date",
        ("payment_id",),
        "gateway_authorizations",
    ),
    _Reference(
        "voids without the capture they name",
        "gateway_voids",
        "event_ts",
        ("payment_id", "capture_id"),
        "gateway_captures",
        condition="capture_id is not null",
    ),
    _Reference(
        "settled sales without their capture",
        "settlement_files",
        "settlement_date",
        ("payment_id",),
        "gateway_captures",
        condition=_IS_SALE,
    ),
    _Reference(
        "refunds without their settled sale",
        "gateway_refunds",
        "event_ts",
        ("payment_id",),
        "settlement_files",
        target_condition=_IS_SALE,
    ),
    _Reference(
        "refund lines without their refund",
        "settlement_files",
        "settlement_date",
        ("payment_id",),
        "gateway_refunds",
        condition="transaction_type = 'refund'",
    ),
    _Reference(
        "refund and adjustment lines without their sale line",
        "settlement_files",
        "settlement_date",
        ("payment_id", "acquirer_reference"),
        "settlement_files",
        condition=f"not ({_IS_SALE})",
        target_condition=_IS_SALE,
    ),
    _Reference(
        "alerts without their sale line",
        "early_alerts",
        "alert_ts",
        ("acquirer_reference",),
        "settlement_files",
        target_condition=_IS_SALE,
    ),
    _Reference(
        "case actions without their dispute",
        "case_actions",
        "action_ts",
        ("dispute_id",),
        "dispute_notifications",
    ),
    _Reference(
        "authorizations without their merchant",
        "gateway_authorizations",
        "event_ts",
        ("merchant_id",),
        "merchants",
    ),
    _Reference(
        "balances without their merchant",
        "merchant_balances",
        "balance_date",
        ("merchant_id",),
        "merchants",
    ),
)
"""Every reference that must resolve. The disputes' reference to their sale is
checked apart, since a share of them matches none on purpose (SRC-T.2)."""


@dataclass(frozen=True)
class SourceLayout:
    """What a source's files must look like.

    Attributes:
        file_prefix: The start of each file's name.
        extension: Their extension, `json` or `csv`.
        columns: Their columns, in order.
    """

    file_prefix: str
    extension: str
    columns: tuple[str, ...]


def get_source_layouts(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> dict[str, SourceLayout]:
    """Get the layout of every source, from the source generators.

    Args:
        scenario: The settings of the run that wrote the files.
        calendar: US Eastern business days and hours.

    Returns:
        The layouts, by source name.
    """
    source_factory = SourceGeneratorFactory(scenario, calendar)
    layouts = {}
    for source_name in source_factory.get_source_names():
        generator = source_factory.create(source_name)
        layouts[source_name] = SourceLayout(
            generator.file_prefix,
            generator.writer.extension,
            tuple(generator.columns.names),
        )
    return layouts


class SourceFiles:
    """Reads the files a run wrote under `source_history`.

    Every column is read as text, exactly as written, so a check can see an
    amount such as `10.5` that a conversion to DECIMAL would turn into `10.50`.

    Example:
        layouts = get_source_layouts(scenario, calendar)
        source_files = SourceFiles(spark, source_history_folder, layouts)
        captures = source_files.read("gateway_captures")
    """

    def __init__(
        self,
        spark: SparkSession,
        source_history_folder: Path,
        layouts: Mapping[str, SourceLayout],
    ) -> None:
        """Create the reader of one history.

        Args:
            spark: The session that reads the files.
            source_history_folder: The folder with one folder per source.
            layouts: What each source's files must look like, by source name.

        Raises:
            ValueError: If `source_history_folder` is not a folder.
        """
        if not source_history_folder.is_dir():
            raise ValueError(
                f"source_history_folder {source_history_folder} is not a folder"
            )
        self._spark = spark
        self._source_history_folder = source_history_folder
        self._layouts = dict(layouts)
        self._tables: dict[str, DataFrame] = {}

    @property
    def spark(self) -> SparkSession:
        """The session that reads the files."""
        return self._spark

    def get_layout(self, source_name: str) -> SourceLayout:
        """Return what a source's files must look like.

        Args:
            source_name: The source, such as `gateway_captures`.
        """
        return self._layouts[source_name]

    def list_files(self, source_name: str) -> list[Path]:
        """List every file under a source's folder, wherever it is, sorted.

        Args:
            source_name: The source, such as `gateway_captures`.

        Returns:
            Their paths from `source_history`.
        """
        source_folder = self._source_history_folder / source_name
        return sorted(
            file_path.relative_to(self._source_history_folder)
            for file_path in source_folder.rglob("*")
            if file_path.is_file()
        )

    def read_lines(self, source_name: str) -> DataFrame:
        """Read the lines of a source's files, unparsed.

        Args:
            source_name: The source, such as `gateway_captures`.

        Returns:
            The columns `value` (the line), `source_file` and `arrival_date`.
        """
        return self._load(source_name, "text", ("value",))

    def read(self, source_name: str) -> DataFrame:
        """Read every row of a source, resent duplicates included.

        Args:
            source_name: The source, such as `gateway_captures`.

        Returns:
            The file's columns as text, then `source_file` and `arrival_date`.

        Raises:
            ValueError: If the source has no files, or a file's columns are not
                the source's.
        """
        if source_name not in self._tables:
            self._tables[source_name] = self._read_files(source_name)
        return self._tables[source_name]

    def read_events(self, source_name: str) -> DataFrame:
        """Read a source's rows once each, without the resent copies (SRC-T.1).

        Rows with the same ID and other content are all kept.

        Args:
            source_name: The source, such as `gateway_captures`.

        Returns:
            The file's columns as text.

        Raises:
            ValueError: If the source has no files.
        """
        return (
            self.read(source_name)
            .drop(SOURCE_FILE_COLUMN, ARRIVAL_DATE_COLUMN)
            .dropDuplicates()
        )

    def _read_files(self, source_name: str) -> DataFrame:
        """Read a source's files, after checking their columns.

        Args:
            source_name: The source.

        Raises:
            ValueError: As `read`.
        """
        source_folder = self._source_history_folder / source_name
        if next(source_folder.glob(f"{ARRIVAL_DATE_COLUMN}=*/*"), None) is None:
            raise ValueError(f"source {source_name!r} has no files in {source_folder}")
        self._check_columns(source_name)
        layout = self._layouts[source_name]
        return self._load(source_name, layout.extension, layout.columns)

    def _check_columns(self, source_name: str) -> None:
        """Check that every file has the source's columns.

        Spark would read a missing column as empty values, and a CSV file's
        columns by position, so the values would be checked under other names.

        Args:
            source_name: The source.

        Raises:
            ValueError: If a file's columns differ, naming the first ones.
        """
        layout = self._layouts[source_name]
        if layout.extension == "csv":
            has_columns = F.max(F.col("value") == ",".join(layout.columns))
        else:
            line_columns = F.array_sort(F.json_object_keys("value"))
            expected_columns = F.array(*[F.lit(name) for name in sorted(layout.columns)])
            has_columns = F.min(line_columns.eqNullSafe(expected_columns))
        wrong_files = (
            self.read_lines(source_name)
            .groupBy(SOURCE_FILE_COLUMN)
            .agg(has_columns.alias("has_columns"))
            .where("not has_columns")
            .orderBy(SOURCE_FILE_COLUMN)
            .limit(EXAMPLE_COUNT)
            .collect()
        )
        if wrong_files:
            file_names = [row[SOURCE_FILE_COLUMN] for row in wrong_files]
            raise ValueError(
                f"files {file_names} of source {source_name!r} don't have its columns "
                f"{list(layout.columns)}"
            )

    def _load(
        self, source_name: str, file_format: str, columns: tuple[str, ...]
    ) -> DataFrame:
        """Load the files in a source's date folders, every column as text.

        Args:
            source_name: The source.
            file_format: The Spark reader, such as `json`.
            columns: The columns to read.

        Returns:
            The columns, then `source_file` and `arrival_date`.
        """
        # The folder's date is in the schema so Spark keeps it as text too.
        text_schema = StructType(
            [StructField(name, StringType()) for name in (*columns, ARRIVAL_DATE_COLUMN)]
        )
        return (
            self._spark.read.schema(text_schema)
            .option("header", str(file_format == "csv").lower())
            .format(file_format)
            .load(str(self._source_history_folder / source_name))
            .select(
                *columns,
                F.col("_metadata.file_name").alias(SOURCE_FILE_COLUMN),
                ARRIVAL_DATE_COLUMN,
            )
        )


class DataQualityChecker:
    """Looks for rows of a generated history that break a rule of the spec.

    Each `find_` method returns the broken rows as a table with the check's name
    and the record; an empty table means its rules hold.

    Example:
        checker = DataQualityChecker(source_files, scenario)
        report = checker.summarize()
        report.write_to_log(logger)
        checker.check_report(report)  # stops the job if a rule is broken
    """

    def __init__(self, source_files: SourceFiles, scenario: GenerationScenario) -> None:
        """Create the checker of one history.

        Args:
            source_files: The history's files.
            scenario: The settings of the run that wrote them.
        """
        self._source_files = source_files
        self._scenario = scenario
        self._calendar = BusinessCalendar(source_files.spark)

    def find_repeated_ids(self) -> DataFrame:
        """Find IDs and row keys used more than once (SRC-C.12, SRC-T.1).

        A resent event is allowed: the same content, in another file, from a
        source that resends.
        """
        return _combine_checks(self._build_repeated_id_checks())

    def find_malformed_ids(self) -> DataFrame:
        """Find IDs without their prefix and code or number (SRC-C.12)."""
        return _combine_checks(self._build_malformed_id_checks())

    def find_malformed_times(self) -> DataFrame:
        """Find times that are empty, or not written as the spec says (SRC-C.5)."""
        return _combine_checks(self._build_time_checks())

    def find_unresolved_references(self) -> DataFrame:
        """Find rows that point to a record that isn't in the files (SRC-C.12).

        Rows of the window's last `WINDOW_END_DAYS` days are left out: see
        `find_window_end_references`. So are the disputes that match no sale:
        see `find_unmatched_disputes`.
        """
        return _combine_checks(self._build_reference_checks(is_window_end=False))

    def find_window_end_references(self) -> DataFrame:
        """Find unresolved references of the window's last days (SRC-C.1).

        The record may be in a file that would arrive after `end_date`, so these
        are not errors.
        """
        return _combine_checks(self._build_reference_checks(is_window_end=True))

    def find_unmatched_disputes(self) -> DataFrame:
        """Find the disputes that match no settled sale; some do on purpose (SRC-T.2)."""
        notices = self._source_files.read_events("dispute_notifications")
        unmatched = notices.join(self._read_sales(), "acquirer_reference", "left_anti")
        return _combine_checks(
            {"disputes without a sale": _select_record_ids(unmatched, "dispute_id")}
        )

    def find_exposed_card_numbers(self) -> DataFrame:
        """Find card data beyond the BIN and last four digits (SRC-C.8)."""
        return _combine_checks(self._build_card_checks())

    def find_malformed_amounts(self) -> DataFrame:
        """Find amounts not written as text with exactly two decimals (SRC-C.7)."""
        return _combine_checks(self._build_amount_checks())

    def find_wrong_response_codes(self) -> DataFrame:
        """Find authorizations that break the risk engine's rule (SRC-1.3)."""
        return _combine_checks(self._build_response_code_checks())

    def find_broken_payment_paths(self) -> DataFrame:
        """Find payments that follow none of the gateway paths.

        Rules: SRC-G.1, SRC-G.3, SRC-2.2, SRC-3.4, SRC-3.5, SRC-4.2, SRC-4.4.
        """
        return _combine_checks(self._build_payment_path_checks())

    def find_misplaced_files(self) -> DataFrame:
        """Find files that are misplaced, empty or outside the run (SRC-F.3, SRC-C.1)."""
        return _combine_checks(self._build_file_checks())

    def summarize(self) -> CountReport:
        """Run every check and count what it found.

        Returns:
            One line per check, expecting 0 broken rows, or for the disputes
            without a sale the range their share allows; and, as information,
            the first broken rows of each check and the window end's count.
        """
        info_lines: list[str] = []
        count_checks: list[CountCheck] = []
        for checks in (
            self._build_repeated_id_checks(),
            self._build_malformed_id_checks(),
            self._build_time_checks(),
            self._build_reference_checks(is_window_end=False),
            self._build_card_checks(),
            self._build_amount_checks(),
            self._build_response_code_checks(),
            self._build_payment_path_checks(),
            self._build_file_checks(),
        ):
            broken_rows = _combine_checks(checks)
            counts = _count_by_check(broken_rows)
            for check_name in checks:
                broken_count = counts.get(check_name, 0)
                count_checks.append(build_exact_count_check(check_name, broken_count, 0))
                if broken_count:
                    info_lines.append(_format_examples(broken_rows, check_name))
        window_end_count = self.find_window_end_references().count()
        info_lines.append(
            f"unresolved references in the last {WINDOW_END_DAYS} days, where the "
            f"record may arrive after the window: {window_end_count}"
        )
        count_checks.append(self._count_unmatched_disputes())
        return CountReport("data quality report", tuple(info_lines), tuple(count_checks))

    @staticmethod
    def check_report(report: CountReport) -> None:
        """Stop the job if the report shows a broken rule.

        Args:
            report: The report of `summarize`.

        Raises:
            ValueError: If a count is out of its range, naming each one.
        """
        broken_lines = [
            count_check.format_line()
            for count_check in report.count_checks
            if not count_check.is_in_range()
        ]
        if broken_lines:
            raise ValueError(
                f"the generated history breaks {len(broken_lines)} data quality "
                f"checks: {'; '.join(broken_lines)}"
            )

    def _count_unmatched_disputes(self) -> CountCheck:
        """Compare the disputes without a sale with the share made on purpose."""
        notices = self._source_files.read_events("dispute_notifications")
        dispute_count = notices.select("dispute_id").distinct().count()
        return build_share_count_check(
            "disputes without a sale",
            self.find_unmatched_disputes().count(),
            dispute_count,
            UNMATCHED_REFERENCE_SHARE,
        )

    def _read_sales(self) -> DataFrame:
        """Read the settlement lines that are sales."""
        return self._source_files.read_events("settlement_files").where(_IS_SALE)

    def _build_repeated_id_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_repeated_ids`, by name."""
        notices = self._source_files.read_events("dispute_notifications")
        alerts = self._source_files.read_events("early_alerts")
        return {
            "repeated row IDs": _union_all(
                [self._find_repeated_rows(source_name) for source_name in ROW_KEYS]
            ),
            "acquirer references on two sales": _find_repeated_values(
                self._read_sales(), "acquirer_reference"
            ),
            "payments settled twice": _find_repeated_values(
                self._read_sales(), "payment_id"
            ),
            "disputes opened twice": _find_repeated_values(
                notices.where("notification_type = 'chargeback_opened'"), "dispute_id"
            ),
            "alerts received twice": _find_repeated_values(
                alerts.where("alert_type = 'alert_received'"), "alert_id"
            ),
        }

    def _find_repeated_rows(self, source_name: str) -> DataFrame:
        """Find a source's row keys used more than once, except allowed resends.

        Args:
            source_name: The source.

        Returns:
            The `record_id` of each repeated key.
        """
        source_table = self._source_files.read(source_name)
        content = F.to_json(
            F.struct(
                *[
                    name
                    for name in source_table.columns
                    if name not in (SOURCE_FILE_COLUMN, ARRIVAL_DATE_COLUMN)
                ]
            ),
            {"ignoreNullFields": "false"},
        )
        repeated = (
            source_table.withColumn("row_content", content)
            .groupBy(*ROW_KEYS[source_name])
            .agg(
                F.count("*").alias("row_count"),
                F.countDistinct(SOURCE_FILE_COLUMN).alias("file_count"),
                F.min("row_content").alias("first_content"),
                F.max("row_content").alias("last_content"),
            )
            .where("row_count > 1")
        )
        if source_name in RESENT_SOURCES:
            repeated = repeated.where(
                "file_count < row_count or first_content != last_content"
            )
        return _select_row_keys(repeated, source_name)

    def _build_malformed_id_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_malformed_ids`, by name."""
        broken_rows = []
        for source_name in ROW_KEYS:
            source_table = self._source_files.read(source_name)
            for column_name in source_table.columns:
                if column_name not in ID_PATTERNS:
                    continue
                matches = F.col(column_name).rlike(ID_PATTERNS[column_name])
                is_nullable = (source_name, column_name) in NULLABLE_IDS
                is_valid = F.coalesce(matches, F.lit(is_nullable))
                broken_rows.append(
                    _select_named_values(
                        source_table.where(~is_valid), source_name, column_name
                    )
                )
        return {"malformed IDs": _union_all(broken_rows)}

    def _build_time_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_malformed_times`, by name."""
        broken_rows = []
        for source_name in ROW_KEYS:
            source_table = self._source_files.read(source_name)
            for column_name in source_table.columns:
                if column_name not in TIME_PATTERNS:
                    continue
                is_written_well = F.coalesce(
                    F.col(column_name).rlike(TIME_PATTERNS[column_name]), F.lit(False)
                )
                is_valid = is_written_well & _read_time(column_name).isNotNull()
                broken_rows.append(
                    _select_named_values(
                        source_table.where(~is_valid), source_name, column_name
                    )
                )
        return {"empty or malformed times": _union_all(broken_rows)}

    def _build_reference_checks(self, is_window_end: bool) -> dict[str, DataFrame]:
        """Build one check per reference, by name.

        Args:
            is_window_end: Whether to look at the rows of the window's last
                days, or at all the others.
        """
        return {
            reference.name: self._find_unresolved(reference, is_window_end)
            for reference in REFERENCES
        }

    def _find_unresolved(self, reference: _Reference, is_window_end: bool) -> DataFrame:
        """Find the rows whose record is not in the files.

        Args:
            reference: The reference to follow.
            is_window_end: As in `_build_reference_checks`.

        Returns:
            The `record_id` of each row.
        """
        last_checked_date = self._scenario.end_date - timedelta(days=WINDOW_END_DAYS)
        # A row without a valid time is checked with the others, never left out.
        is_in_window_end = F.coalesce(
            _read_time(reference.time_column).cast("date") > F.lit(last_checked_date),
            F.lit(False),
        )
        rows = (
            self._source_files.read_events(reference.source_name)
            .where(reference.condition)
            .where(is_in_window_end if is_window_end else ~is_in_window_end)
        )
        records = (
            self._source_files.read(reference.target_name)
            .where(reference.target_condition)
            .select(*reference.key_columns)
        )
        unresolved = rows.join(records, list(reference.key_columns), "left_anti")
        return _select_row_keys(unresolved, reference.source_name)

    def _build_card_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_exposed_card_numbers`, by name."""
        authorizations = self._source_files.read_events("gateway_authorizations")
        broken_rows = []
        for source_name in ROW_KEYS:
            source_table = self._source_files.read(source_name)
            row_text = F.concat_ws("|", *source_table.columns)
            broken_rows.append(
                _select_row_keys(
                    source_table.where(row_text.rlike(_CARD_NUMBER_PATTERN)), source_name
                )
            )
        return {
            "card BINs not of 6 digits": _find_mismatches(
                authorizations, "card_bin", "^[0-9]{6}$"
            ),
            "card endings not of 4 digits": _find_mismatches(
                authorizations, "card_last4", "^[0-9]{4}$"
            ),
            "rows with 13 to 19 digits in a row": _union_all(broken_rows),
        }

    def _build_amount_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_malformed_amounts`, by name."""
        broken_rows = []
        for source_name in ROW_KEYS:
            source_table = self._source_files.read(source_name)
            for column_name in source_table.columns:
                if column_name not in AMOUNT_COLUMNS:
                    continue
                is_valid = F.coalesce(
                    F.col(column_name).rlike(_AMOUNT_PATTERN), F.lit(False)
                )
                broken_rows.append(
                    _select_named_values(
                        source_table.where(~is_valid), source_name, column_name
                    )
                )
        return {
            "amounts without two decimals": _union_all(broken_rows),
            "JSON amounts written as numbers": self._find_number_amounts(),
        }

    def _find_number_amounts(self) -> DataFrame:
        """Find JSON rows with an amount that isn't between quotes.

        Returns:
            The `record_id` of each row.
        """
        broken_rows = []
        for source_name, key_columns in ROW_KEYS.items():
            layout = self._source_files.get_layout(source_name)
            amount_columns = sorted(AMOUNT_COLUMNS.intersection(layout.columns))
            if layout.extension != "json" or not amount_columns:
                continue
            number_pattern = f'"({"|".join(amount_columns)})"\\s*:\\s*[-0-9]'
            lines = self._source_files.read_lines(source_name)
            row_key = [F.get_json_object("value", f"$.{name}") for name in key_columns]
            broken_rows.append(
                lines.where(F.col("value").rlike(number_pattern)).select(
                    F.concat_ws(" ", F.lit(source_name), *row_key).alias(RECORD_ID_COLUMN)
                )
            )
        return _union_all(broken_rows)

    def _build_response_code_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_wrong_response_codes`, by name."""
        authorizations = self._source_files.read_events("gateway_authorizations")
        is_blocked = F.coalesce(F.col("decline_source") == "risk_engine", F.lit(False))
        has_code = F.col("response_code").isNotNull() | F.col("auth_code").isNotNull()
        must_block = F.coalesce(
            F.col("risk_score").try_cast("decimal(5,4)") >= F.lit(RISK_ENGINE_THRESHOLD),
            F.lit(False),
        )
        return {
            "risk engine blocks not declined": _select_record_ids(
                authorizations.where(is_blocked & (F.col("status") != "declined")),
                "authorization_id",
            ),
            "blocks that don't fit the risk score": _select_record_ids(
                authorizations.where(is_blocked != must_block), "authorization_id"
            ),
            "risk engine blocks with a code": _select_record_ids(
                authorizations.where(is_blocked & has_code), "authorization_id"
            ),
            "issuer answers without a response code": _select_record_ids(
                authorizations.where(~is_blocked & F.col("response_code").isNull()),
                "authorization_id",
            ),
        }

    def _build_payment_path_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_broken_payment_paths`, by name."""
        authorizations = self._source_files.read_events("gateway_authorizations")
        captures = self._source_files.read_events("gateway_captures")
        voids = self._source_files.read_events("gateway_voids")
        refunds = self._source_files.read_events("gateway_refunds")
        settlement_lines = self._source_files.read_events("settlement_files")
        later_events = _union_all(
            [
                table.select("payment_id")
                for table in (captures, voids, refunds, settlement_lines)
            ]
        )
        declined = authorizations.where(
            "status = 'declined' or decline_source = 'risk_engine'"
        )
        settled_or_refunded = settlement_lines.select("payment_id").union(
            refunds.select("payment_id")
        )
        return {
            "payments with two authorizations": _find_repeated_values(
                authorizations, "payment_id"
            ),
            "payments with two captures": _find_repeated_values(captures, "payment_id"),
            "payments with two voids": _find_repeated_values(voids, "payment_id"),
            "declined payments with later events": _select_record_ids(
                declined.join(later_events, "payment_id", "left_semi"), "payment_id"
            ),
            "voided payments settled or refunded": _select_record_ids(
                voids.join(settled_or_refunded, "payment_id", "left_semi"), "payment_id"
            ),
            "voids that miss their payment's capture": _select_record_ids(
                voids.where("capture_id is null").join(
                    captures, "payment_id", "left_semi"
                ),
                "void_id",
            ),
            "voids not for the full amount": self._find_partial_voids(
                authorizations, captures, voids
            ),
            "voids after the batch was sent": self._find_late_voids(captures, voids),
            "refunds not after settlement": self._find_early_refunds(refunds),
            "payments refunded above their capture": _find_excess_refunds(
                captures, refunds
            ),
        }

    @staticmethod
    def _find_partial_voids(
        authorizations: DataFrame, captures: DataFrame, voids: DataFrame
    ) -> DataFrame:
        """Find voids whose amount isn't the captured, or else authorized, amount.

        Args:
            authorizations: The authorizations.
            captures: The captures.
            voids: The voids.

        Returns:
            The `record_id` of each void.
        """
        full_amounts = voids.join(
            captures.select("capture_id", "captured_amount"), "capture_id", "left"
        ).join(authorizations.select("payment_id", "amount"), "payment_id", "left")
        full_amount = F.when(
            F.col("capture_id").isNotNull(), _read_amount("captured_amount")
        ).otherwise(_read_amount("amount"))
        return _select_record_ids(
            full_amounts.where(_read_amount("void_amount") != full_amount), "void_id"
        )

    def _find_late_voids(self, captures: DataFrame, voids: DataFrame) -> DataFrame:
        """Find voids at or after 23:00 US Eastern on their capture's batch date.

        Args:
            captures: The captures.
            voids: The voids.

        Returns:
            The `record_id` of each void.
        """
        captured_voids = voids.join(
            captures.select("capture_id", "batch_id"), "capture_id"
        )
        voided_ts = _read_time("event_ts")
        # The batch date is compared as text, so a malformed batch ID is left to
        # `find_malformed_ids` instead of stopping the job here.
        voided_on = F.date_format(
            self._calendar.get_eastern_date_or_null(voided_ts), "yyyyMMdd"
        )
        batch_date = F.substring("batch_id", len("bat_") + 1, 8)
        # The calendar stops the job on an empty time, which `find_malformed_times`
        # reports.
        is_after_close = F.when(
            voided_ts.isNotNull(),
            self._calendar.get_eastern_seconds_after_midnight(voided_ts)
            >= BATCH_CLOSE_SECONDS,
        )
        is_late = (voided_on > batch_date) | ((voided_on == batch_date) & is_after_close)
        return _select_record_ids(captured_voids.where(is_late), "void_id")

    def _find_early_refunds(self, refunds: DataFrame) -> DataFrame:
        """Find refunds issued on or before their sale's settlement date.

        Args:
            refunds: The refunds.

        Returns:
            The `record_id` of each refund.
        """
        settled_refunds = refunds.join(
            self._read_sales().select("payment_id", "settlement_date"), "payment_id"
        )
        refunded_on = self._calendar.get_eastern_date_or_null(_read_time("event_ts"))
        return _select_record_ids(
            settled_refunds.where(
                refunded_on <= _read_time("settlement_date").cast("date")
            ),
            "refund_id",
        )

    def _build_file_checks(self) -> dict[str, DataFrame]:
        """Build the checks of `find_misplaced_files`, by name.

        The files are listed from the folders, not from the rows Spark read: it
        skips a file outside the date folders, and a file with no rows.
        """
        misplaced_files: list[str] = []
        outside_files: list[str] = []
        placed_files: list[tuple[str, str, str]] = []
        for source_name in ROW_KEYS:
            layout = self._source_files.get_layout(source_name)
            for file_path in self._source_files.list_files(source_name):
                arrival_date = _read_arrival_date(file_path, layout)
                if arrival_date is None:
                    misplaced_files.append(str(file_path))
                    continue
                placed_files.append((str(file_path), file_path.name, source_name))
                if not (
                    self._scenario.payments_start
                    <= arrival_date
                    <= self._scenario.end_date
                ):
                    outside_files.append(str(file_path))
        return {
            "files not in their arrival date's folder": self._make_record_ids(
                misplaced_files
            ),
            "files that arrive outside the run": self._make_record_ids(outside_files),
            "files without rows": self._find_empty_files(placed_files),
        }

    def _find_empty_files(self, placed_files: list[tuple[str, str, str]]) -> DataFrame:
        """Find the files Spark read no row from.

        Args:
            placed_files: The path, name and source of each file in its folder.

        Returns:
            The `record_id` of each file: its path.
        """
        files = self._source_files.spark.createDataFrame(
            placed_files,
            f"{RECORD_ID_COLUMN} string, {SOURCE_FILE_COLUMN} string, source_name string",
        )
        files_with_rows = _union_all(
            [
                self._source_files.read(source_name)
                .select(SOURCE_FILE_COLUMN, F.lit(source_name).alias("source_name"))
                .distinct()
                for source_name in ROW_KEYS
            ]
        )
        empty_files = files.join(
            files_with_rows, [SOURCE_FILE_COLUMN, "source_name"], "left_anti"
        )
        return empty_files.select(RECORD_ID_COLUMN)

    def _make_record_ids(self, record_ids: list[str]) -> DataFrame:
        """Make a table of broken records from their names.

        Args:
            record_ids: The names; there may be none.
        """
        return self._source_files.spark.createDataFrame(
            [(record_id,) for record_id in record_ids], f"{RECORD_ID_COLUMN} string"
        )


def _read_arrival_date(file_path: Path, layout: SourceLayout) -> date | None:
    """Read a file's arrival date, if its folder and name agree on it.

    Args:
        file_path: Its path from `source_history`.
        layout: What its source's files must look like.

    Returns:
        The date, or None if the file isn't at
        `<source>/arrival_date=<date>/<prefix>_<YYYYMMDD>T<HH>.<extension>`.
    """
    path_match = re.fullmatch(
        rf"[^/]+/{ARRIVAL_DATE_COLUMN}=(\d{{4}}-\d{{2}}-\d{{2}})/"
        rf"{layout.file_prefix}_(\d{{8}})T([01]\d|2[0-3])\.{layout.extension}",
        file_path.as_posix(),
    )
    if path_match is None or path_match[1].replace("-", "") != path_match[2]:
        return None
    try:
        return date.fromisoformat(path_match[1])
    except ValueError:
        # Not a day of the calendar, such as 2026-02-30: the file is misplaced.
        return None


def _find_excess_refunds(captures: DataFrame, refunds: DataFrame) -> DataFrame:
    """Find payments whose refunds together exceed the captured amount.

    Args:
        captures: The captures.
        refunds: The refunds.

    Returns:
        The `record_id` of each payment.
    """
    refund_totals = refunds.groupBy("payment_id").agg(
        F.sum(_read_amount("refund_amount")).alias("refunded_total")
    )
    refunded_captures = refund_totals.join(captures, "payment_id")
    return _select_record_ids(
        refunded_captures.where(
            F.col("refunded_total") > _read_amount("captured_amount")
        ),
        "payment_id",
    )


def _read_amount(column_name: str) -> Column:
    """Read a text amount as DECIMAL, or null if it isn't a number.

    Args:
        column_name: The amount's column.
    """
    return F.col(column_name).try_cast("decimal(18,2)")


def _read_time(column_name: str) -> Column:
    """Read a text date or timestamp, or null if it isn't one.

    Args:
        column_name: The time's column.
    """
    return F.try_to_timestamp(F.col(column_name))


def _find_repeated_values(table: DataFrame, column_name: str) -> DataFrame:
    """Find the values of a column that more than one row has.

    Args:
        table: The rows.
        column_name: The column whose values must be unique.

    Returns:
        The `record_id` of each repeated value.
    """
    value_counts = table.groupBy(column_name).agg(F.count("*").alias("row_count"))
    return _select_record_ids(value_counts.where("row_count > 1"), column_name)


def _find_mismatches(
    authorizations: DataFrame, column_name: str, pattern: str
) -> DataFrame:
    """Find authorizations whose column is empty or doesn't match a pattern.

    Args:
        authorizations: The authorizations.
        column_name: The column to check.
        pattern: The regular expression its values must match.

    Returns:
        The `record_id` of each authorization.
    """
    is_valid = F.coalesce(F.col(column_name).rlike(pattern), F.lit(False))
    return _select_record_ids(authorizations.where(~is_valid), "authorization_id")


def _select_record_ids(rows: DataFrame, column_name: str) -> DataFrame:
    """Name each broken record by one column, once each.

    Args:
        rows: The broken rows.
        column_name: The column that names them.
    """
    return rows.select(F.col(column_name).alias(RECORD_ID_COLUMN)).distinct()


def _select_row_keys(rows: DataFrame, source_name: str) -> DataFrame:
    """Name each broken row by its source and its key.

    Args:
        rows: The broken rows.
        source_name: The source they are from.
    """
    return rows.select(
        F.concat_ws(" ", F.lit(source_name), *ROW_KEYS[source_name]).alias(
            RECORD_ID_COLUMN
        )
    )


def _select_named_values(
    rows: DataFrame, source_name: str, column_name: str
) -> DataFrame:
    """Name each broken value by its source, row key and column.

    Args:
        rows: The broken rows.
        source_name: The source they are from.
        column_name: The column with the broken value.
    """
    return rows.select(
        F.concat_ws(
            " ", F.lit(source_name), *ROW_KEYS[source_name], F.lit(column_name)
        ).alias(RECORD_ID_COLUMN)
    )


def _union_all(tables: list[DataFrame]) -> DataFrame:
    """Join tables with the same columns, one after the other.

    Args:
        tables: The tables, at least one.
    """
    return reduce(DataFrame.unionByName, tables)


def _combine_checks(checks: Mapping[str, DataFrame]) -> DataFrame:
    """Join the broken rows of several checks into one table.

    Args:
        checks: The `record_id` of each check's broken rows, by the check's name.

    Returns:
        The columns `check_name` and `record_id`.
    """
    return _union_all(
        [
            broken_rows.select(
                F.lit(check_name).alias(CHECK_NAME_COLUMN), RECORD_ID_COLUMN
            )
            for check_name, broken_rows in checks.items()
        ]
    )


def _count_by_check(broken_rows: DataFrame) -> dict[str, int]:
    """Count the broken rows of each check that has any.

    Args:
        broken_rows: The table of `_combine_checks`.
    """
    counts = broken_rows.groupBy(CHECK_NAME_COLUMN).agg(F.count("*").alias("row_count"))
    return {row[CHECK_NAME_COLUMN]: row["row_count"] for row in counts.collect()}


def _format_examples(broken_rows: DataFrame, check_name: str) -> str:
    """Format the first broken rows of a check as one log line.

    Args:
        broken_rows: The table of `_combine_checks`.
        check_name: The check.
    """
    examples = (
        broken_rows.where(F.col(CHECK_NAME_COLUMN) == check_name)
        .orderBy(RECORD_ID_COLUMN)
        .limit(EXAMPLE_COUNT)
        .collect()
    )
    record_ids = ", ".join(str(row[RECORD_ID_COLUMN]) for row in examples)
    return f"{check_name}, first {len(examples)}: {record_ids}"
