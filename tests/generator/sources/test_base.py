import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from corvella.generator.arrival_policy import HourlyFiles
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import CountReport
from corvella.generator.data_traps import DataQualityTrap, DuplicateResend
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.writers import ARRIVAL_COLUMN, JsonLinesWriter

SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's settings: the window ends on 2026-10-31."""

SOURCE_NAME = "test_events"

FILE_COLUMNS = ["event_id", "event_ts", "amount"]

AUGUST = (date(2026, 8, 1), date(2026, 8, 31))
SEPTEMBER = (date(2026, 9, 1), date(2026, 9, 30))


class FakeEventSource(SourceGenerator):
    """A source writing three columns of the `events` table."""

    def __init__(
        self,
        arrival_policy: HourlyFiles,
        traps: Sequence[DataQualityTrap],
        selected_columns: Sequence[str | Column] = ("event_id", "event_ts", "amount"),
    ) -> None:
        """Create the source, which keeps `selected_columns` of the `events` table."""
        super().__init__(arrival_policy, traps, JsonLinesWriter())
        self._selected_columns = list(selected_columns)

    @property
    def source_name(self) -> str:
        """The fake source's name."""
        return SOURCE_NAME

    @property
    def columns(self) -> StructType:
        """An ID, a timestamp and an amount."""
        return StructType(
            [
                StructField("event_id", StringType()),
                StructField("event_ts", TimestampType()),
                StructField("amount", DecimalType(18, 2)),
            ]
        )

    @property
    def order_columns(self) -> tuple[str, ...]:
        """The event's ID."""
        return ("event_id",)

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The `events` table."""
        return ("events",)

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Select the chosen columns of the `events` table."""
        return generator_tables["events"].select(*self._selected_columns)

    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
        """Not used by these tests."""
        raise NotImplementedError


class RecordingTrap(DataQualityTrap):
    """Records the columns it sees and the order it runs in; changes nothing."""

    def __init__(self, trap_name: str, run_order: list[str]) -> None:
        """Create the trap; it appends `trap_name` to `run_order` when applied."""
        self.trap_name = trap_name
        self.run_order = run_order
        self.seen_columns: list[str] = []

    def apply(self, table: DataFrame) -> DataFrame:
        """Record the call and return the table unchanged."""
        self.run_order.append(self.trap_name)
        self.seen_columns = table.columns
        return table


class ColumnAddingTrap(DataQualityTrap):
    """A wrong trap that adds a column."""

    def apply(self, table: DataFrame) -> DataFrame:
        """Return the table with an extra column."""
        return table.withColumn("extra", F.lit(1))


class AmountRetypingTrap(DataQualityTrap):
    """A wrong trap that turns `amount` into a double."""

    def apply(self, table: DataFrame) -> DataFrame:
        """Return the table with `amount` cast to a double."""
        return table.withColumn("amount", F.col("amount").cast("double"))


class InvalidNameSource(FakeEventSource):
    """A fake source with a name that is not lowercase."""

    @property
    def source_name(self) -> str:
        """A name with capitals and a dash."""
        return "Test-Events"


class InvalidPrefixSource(FakeEventSource):
    """A fake source with a file prefix that is not lowercase."""

    @property
    def file_prefix(self) -> str:
        """A prefix with a space."""
        return "test events"


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


@pytest.fixture(scope="module")
def policy(calendar: BusinessCalendar) -> HourlyFiles:
    """Return the fake source's policy: hourly files, none late."""
    return HourlyFiles(SCENARIO, calendar, SOURCE_NAME, "event_ts", 0.0)


def build_events(spark: SparkSession) -> DataFrame:
    """Build the worked example's `events` table, with a hidden column."""
    return spark.createDataFrame(
        [
            ("evt_1", datetime(2026, 8, 31, 22, 10, tzinfo=UTC), "10.00", "x"),
            ("evt_2", datetime(2026, 8, 31, 23, 40, tzinfo=UTC), "20.00", "y"),
            ("evt_3", datetime(2026, 9, 1, 8, 15, tzinfo=UTC), "30.00", "z"),
        ],
        "event_id string, event_ts timestamp, amount string, merchant_secret string",
    ).withColumn("amount", F.col("amount").cast("decimal(18,2)"))


def make_duplicate_trap(policy: HourlyFiles) -> DuplicateResend:
    """Make a trap that resends every event."""
    return DuplicateResend(SCENARIO, SOURCE_NAME, "event_id", 1.0, policy)


def format_utc(column_name: str, pattern: str) -> Column:
    """Format a timestamp column as text in the session's UTC zone.

    `collect()` would turn it into the test machine's local time instead.
    """
    return F.date_format(F.col(column_name), pattern)


def read_files(paths: list[Path]) -> list[dict[str, str]]:
    """Read the rows of JSON Lines files, each with the name of its file."""
    rows = []
    for path in paths:
        for line in path.read_text().splitlines():
            rows.append({**json.loads(line), "file": f"{path.parent.name}/{path.name}"})
    return rows


class TestSourceGenerator:
    """Tests of SourceGenerator, on a fake source."""

    def test_build_source_table_returns_declared_columns_and_arrival(
        self, spark: SparkSession, policy: HourlyFiles
    ) -> None:
        source = FakeEventSource(policy, [])
        source_table = source.build_source_table({"events": build_events(spark)})
        assert source_table.columns == [*FILE_COLUMNS, ARRIVAL_COLUMN]
        arrivals = {
            row.event_id: row.arrival
            for row in source_table.select(
                "event_id",
                format_utc(ARRIVAL_COLUMN, "yyyy-MM-dd HH:mm").alias("arrival"),
            ).collect()
        }
        assert arrivals == {
            "evt_1": "2026-08-31 23:05",
            "evt_2": "2026-09-01 00:05",
            "evt_3": "2026-09-01 09:05",
        }

    def test_build_source_table_keeps_declared_order(
        self, spark: SparkSession, policy: HourlyFiles
    ) -> None:
        source = FakeEventSource(
            policy,
            [],
            selected_columns=("amount", "merchant_secret", "event_ts", "event_id"),
        )
        source_table = source.build_source_table({"events": build_events(spark)})
        assert source_table.columns == [*FILE_COLUMNS, ARRIVAL_COLUMN]

    def test_build_source_table_applies_traps_after_arrival_in_order(
        self, spark: SparkSession, policy: HourlyFiles
    ) -> None:
        run_order: list[str] = []
        first_trap = RecordingTrap("first", run_order)
        second_trap = RecordingTrap("second", run_order)
        source = FakeEventSource(policy, [first_trap, second_trap])
        source.build_source_table({"events": build_events(spark)})
        assert run_order == ["first", "second"]
        assert ARRIVAL_COLUMN in first_trap.seen_columns
        assert ARRIVAL_COLUMN in second_trap.seen_columns

    def test_build_source_table_with_no_trap_keeps_every_row(
        self, spark: SparkSession, policy: HourlyFiles
    ) -> None:
        source_table = FakeEventSource(policy, []).build_source_table(
            {"events": build_events(spark)}
        )
        assert sorted(row.event_id for row in source_table.collect()) == [
            "evt_1",
            "evt_2",
            "evt_3",
        ]

    def test_build_source_table_missing_input_table_raises_error(
        self, spark: SparkSession, policy: HourlyFiles
    ) -> None:
        with pytest.raises(
            KeyError,
            match=re.escape(
                "test_events needs the tables ['events'], missing ['events']; "
                "got ['payments']"
            ),
        ):
            FakeEventSource(policy, []).build_source_table(
                {"payments": build_events(spark)}
            )

    def test_build_source_table_selected_table_missing_column_raises_error(
        self, spark: SparkSession, policy: HourlyFiles
    ) -> None:
        source = FakeEventSource(policy, [], selected_columns=("event_id", "event_ts"))
        with pytest.raises(KeyError, match="the table has no amount column"):
            source.build_source_table({"events": build_events(spark)})

    @pytest.mark.parametrize(
        ("amount_type", "type_name"),
        [("double", "double"), ("decimal(10,2)", "decimal(10,2)")],
    )
    def test_build_source_table_selected_table_wrong_type_raises_error(
        self,
        spark: SparkSession,
        policy: HourlyFiles,
        amount_type: str,
        type_name: str,
    ) -> None:
        source = FakeEventSource(
            policy,
            [],
            selected_columns=(
                "event_id",
                "event_ts",
                F.col("amount").cast(amount_type).alias("amount"),
            ),
        )
        with pytest.raises(
            TypeError,
            match=re.escape(f"amount must be a decimal(18,2), got {type_name}"),
        ):
            source.build_source_table({"events": build_events(spark)})

    @pytest.mark.parametrize(
        ("trap", "columns_after_trap"),
        [
            (
                ColumnAddingTrap(),
                "['event_id string', 'event_ts timestamp', 'amount decimal(18,2)', "
                "'arrival_ts timestamp', 'extra int']",
            ),
            (
                AmountRetypingTrap(),
                "['event_id string', 'event_ts timestamp', 'amount double', "
                "'arrival_ts timestamp']",
            ),
        ],
    )
    def test_build_source_table_trap_changing_columns_raises_error(
        self,
        spark: SparkSession,
        policy: HourlyFiles,
        trap: DataQualityTrap,
        columns_after_trap: str,
    ) -> None:
        source = FakeEventSource(policy, [trap])
        with pytest.raises(
            ValueError,
            match=re.escape(
                f"trap {type(trap).__name__} changed the columns of test_events: "
                "['event_id string', 'event_ts timestamp', 'amount decimal(18,2)', "
                f"'arrival_ts timestamp'] became {columns_after_trap}"
            ),
        ):
            source.build_source_table({"events": build_events(spark)})

    @pytest.mark.parametrize(
        ("source_class", "message"),
        [
            (
                InvalidNameSource,
                "source_name must be lowercase letters, digits and _, got 'Test-Events'",
            ),
            (
                InvalidPrefixSource,
                "file_prefix must be lowercase letters, digits and _, got 'test events'",
            ),
        ],
    )
    def test_create_invalid_name_raises_error(
        self, policy: HourlyFiles, source_class: type[FakeEventSource], message: str
    ) -> None:
        with pytest.raises(ValueError, match=re.escape(message)):
            source_class(policy, [])

    def test_write_files_writes_period_by_arrival_hour(
        self, spark: SparkSession, policy: HourlyFiles, tmp_path: Path
    ) -> None:
        """SRC-F.3: the August call writes only evt_1, in its arrival date's folder."""
        source = FakeEventSource(policy, [])
        source_table = source.build_source_table({"events": build_events(spark)})
        written = source.write_files(source_table, tmp_path, *AUGUST)
        assert written == [
            tmp_path / "test_events/arrival_date=2026-08-31/test_events_20260831T23.json"
        ]
        assert read_files(written) == [
            {
                "event_id": "evt_1",
                "event_ts": "2026-08-31T22:10:00Z",
                "amount": "10.00",
                "file": "arrival_date=2026-08-31/test_events_20260831T23.json",
            }
        ]

    def test_write_files_writes_copy_crossing_month_in_next_month(
        self, spark: SparkSession, policy: HourlyFiles, tmp_path: Path
    ) -> None:
        """SRC-F.3, SRC-T.1: a copy resent into September is written in September."""
        source = FakeEventSource(policy, [make_duplicate_trap(policy)])
        source_table = source.build_source_table({"events": build_events(spark)})
        august_rows = read_files(source.write_files(source_table, tmp_path, *AUGUST))
        september_rows = read_files(
            source.write_files(source_table, tmp_path, *SEPTEMBER)
        )
        assert [row["event_id"] for row in august_rows] == ["evt_1"]
        september_evt_1 = [row for row in september_rows if row["event_id"] == "evt_1"]
        assert len(september_evt_1) == 1
        assert september_evt_1[0]["file"].startswith("arrival_date=2026-09-01/")

    def test_write_files_consecutive_months_write_each_row_once(
        self, spark: SparkSession, policy: HourlyFiles, tmp_path: Path
    ) -> None:
        """SRC-C.4: August then September on the same rows write each row in one file."""
        source = FakeEventSource(policy, [make_duplicate_trap(policy)])
        source_table = source.build_source_table({"events": build_events(spark)})
        written = source.write_files(
            source_table, tmp_path, *AUGUST
        ) + source.write_files(source_table, tmp_path, *SEPTEMBER)
        written_rows = sorted(
            (row["event_id"], row["file"]) for row in read_files(written)
        )
        expected_file = F.concat(
            F.lit("arrival_date="),
            format_utc(ARRIVAL_COLUMN, "yyyy-MM-dd"),
            F.lit("/test_events_"),
            format_utc(ARRIVAL_COLUMN, "yyyyMMdd'T'HH"),
            F.lit(".json"),
        )
        expected_rows = sorted(
            (row.event_id, row.file)
            for row in source_table.select(
                "event_id", expected_file.alias("file")
            ).collect()
        )
        assert len(expected_rows) == 6
        assert written_rows == expected_rows

    def test_write_files_no_rows_in_period_writes_no_file(
        self, spark: SparkSession, policy: HourlyFiles, tmp_path: Path
    ) -> None:
        source = FakeEventSource(policy, [])
        source_table = source.build_source_table({"events": build_events(spark)})
        assert (
            source.write_files(
                source_table, tmp_path, date(2026, 7, 1), date(2026, 7, 31)
            )
            == []
        )

    @pytest.mark.parametrize(
        ("first_arrival_date", "last_arrival_date", "error", "message"),
        [
            (
                date(2026, 9, 1),
                date(2026, 8, 31),
                ValueError,
                "first_arrival_date 2026-09-01 is after last_arrival_date 2026-08-31",
            ),
            (
                "2026-08-01",
                date(2026, 8, 31),
                TypeError,
                "first_arrival_date must be a date, got '2026-08-01' of type str",
            ),
            (
                date(2026, 8, 1),
                "2026-08-31",
                TypeError,
                "last_arrival_date must be a date, got '2026-08-31' of type str",
            ),
        ],
    )
    def test_write_files_invalid_period_raises_error(
        self,
        spark: SparkSession,
        policy: HourlyFiles,
        tmp_path: Path,
        first_arrival_date: date,
        last_arrival_date: date,
        error: type[Exception],
        message: str,
    ) -> None:
        source = FakeEventSource(policy, [])
        source_table = source.build_source_table({"events": build_events(spark)})
        with pytest.raises(error, match=re.escape(message)):
            source.write_files(
                source_table, tmp_path, first_arrival_date, last_arrival_date
            )

    @pytest.mark.parametrize("dropped_column", [ARRIVAL_COLUMN, "amount"])
    def test_write_files_source_table_missing_column_raises_error(
        self,
        spark: SparkSession,
        policy: HourlyFiles,
        tmp_path: Path,
        dropped_column: str,
    ) -> None:
        source = FakeEventSource(policy, [])
        source_table = source.build_source_table({"events": build_events(spark)}).drop(
            dropped_column
        )
        with pytest.raises(KeyError, match=f"the table has no {dropped_column} column"):
            source.write_files(source_table, tmp_path, *AUGUST)

    @pytest.mark.parametrize(
        ("column_name", "wrong_type", "message"),
        [
            ("amount", "double", "amount must be a decimal(18,2), got double"),
            (ARRIVAL_COLUMN, "string", "arrival_ts must be a timestamp, got string"),
        ],
    )
    def test_write_files_source_table_wrong_type_raises_error(
        self,
        spark: SparkSession,
        policy: HourlyFiles,
        tmp_path: Path,
        column_name: str,
        wrong_type: str,
        message: str,
    ) -> None:
        source = FakeEventSource(policy, [])
        source_table = source.build_source_table(
            {"events": build_events(spark)}
        ).withColumn(column_name, F.col(column_name).cast(wrong_type))
        with pytest.raises(TypeError, match=re.escape(message)):
            source.write_files(source_table, tmp_path, *AUGUST)
