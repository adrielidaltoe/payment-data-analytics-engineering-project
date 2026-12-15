import json
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame, Window
from pyspark.sql.types import DataType, DecimalType, StringType, TimestampType

from corvella.generator.arrival_policy import HourlyFiles
from corvella.generator.business_rules.payment_path_format import (
    PATHS_WITH_CAPTURE,
    PAYMENT_PATH_COLUMN_TYPES,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import build_share_count_check
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import build_gateway_source
from corvella.generator.sources.gateway_captures import GatewayCapturesSource
from corvella.generator.writers import ARRIVAL_COLUMN, JsonLinesWriter

SRC_2_1_COLUMN_TYPES: dict[str, DataType] = {
    "capture_id": StringType(),
    "payment_id": StringType(),
    "authorization_id": StringType(),
    "event_ts": TimestampType(),
    "captured_amount": DecimalType(18, 2),
    "capture_type": StringType(),
    "batch_id": StringType(),
}
"""The columns of a capture, with their types, in the spec's order."""

SRC_2_1_COLUMNS = list(SRC_2_1_COLUMN_TYPES)

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""


def make_captured_payments(
    make_table: Callable[..., DataFrame], capture_times: list[str]
) -> DataFrame:
    """Make captured payments, one per capture time given as UTC text.

    Each is authorized 4 hours earlier; columns no test reads are null.
    """
    rows: list[dict[str, Any]] = []
    for position, capture_time in enumerate(capture_times, start=1):
        capture_ts = datetime.fromisoformat(capture_time).replace(tzinfo=UTC)
        rows.append(
            {
                "authorization_id": f"auth_{position}",
                "payment_id": f"pay_{position}",
                "event_ts": capture_ts - timedelta(hours=4),
                "path": "captured",
                "capture_id": f"cap_{position}",
                "capture_ts": capture_ts,
                "captured_amount": Decimal("61.20"),
                "capture_type": "full",
                "batch_id": f"bat_{capture_ts:%Y%m%d}_00412",
            }
        )
    return make_table(PAYMENT_PATH_COLUMN_TYPES, rows)


def collect_arrivals(source_table: DataFrame) -> list[tuple[str, str]]:
    """Collect each row's `event_ts` and `arrival_ts`, as UTC text, in time order."""
    rows = (
        source_table.select(
            F.date_format("event_ts", UTC_TEXT_FORMAT).alias("event_time"),
            F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival"),
        )
        .orderBy("event_time", "arrival")
        .collect()
    )
    return [(row.event_time, row.arrival) for row in rows]


def find_originals(source_table: DataFrame) -> DataFrame:
    """Keep each capture's earliest row, the original, as copies come later."""
    by_capture = Window.partitionBy("capture_id").orderBy(ARRIVAL_COLUMN)
    return (
        source_table.withColumn("row_position", F.row_number().over(by_capture))
        .where(F.col("row_position") == 1)
        .drop("row_position")
    )


@pytest.fixture(scope="module")
def captures_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayCapturesSource:
    """Return the captures source, as the factory builds it."""
    source = build_gateway_source(GatewayCapturesSource, month_scenario, month_calendar)
    assert isinstance(source, GatewayCapturesSource)
    return source


@pytest.fixture(scope="module")
def exact_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayCapturesSource:
    """Return the captures source with no late file and no duplicate."""
    arrival_policy = HourlyFiles(
        month_scenario, month_calendar, "gateway_captures", "event_ts", 0.0
    )
    return GatewayCapturesSource(arrival_policy, [], JsonLinesWriter())


@pytest.fixture(scope="module")
def month_source_table(
    captures_source: GatewayCapturesSource, month_payment_paths: DataFrame
) -> Iterator[DataFrame]:
    """Build the hand-made month's captures source table once, kept in memory."""
    source_table = captures_source.build_source_table(
        {"payments": month_payment_paths}
    ).cache()
    yield source_table
    source_table.unpersist()


class TestGatewayCapturesSource:
    """Tests of GatewayCapturesSource, with hand-made payments and month."""

    def test_build_source_table_spec_columns_in_order(
        self, captures_source: GatewayCapturesSource, month_payment_paths: DataFrame
    ) -> None:
        """SRC-2.1: the files hold the spec's columns, in order, with their types."""
        source_table = captures_source.build_source_table(
            {"payments": month_payment_paths}
        )

        assert source_table.columns == [*SRC_2_1_COLUMNS, ARRIVAL_COLUMN]
        assert [field.dataType for field in source_table.schema.fields[:-1]] == list(
            SRC_2_1_COLUMN_TYPES.values()
        )

    def test_build_source_table_one_row_per_capture(
        self, month_payment_paths: DataFrame, month_source_table: DataFrame
    ) -> None:
        """SRC-2.1, SRC-2.2: every captured payment, voided after capture included,
        has one original row, and no other payment has one."""
        originals = find_originals(month_source_table)
        captured_payments = month_payment_paths.where(F.col("capture_id").isNotNull())
        path_counts = {
            row.path: row["count"]
            for row in originals.join(
                month_payment_paths.select("payment_id", "path"), "payment_id"
            )
            .groupBy("path")
            .count()
            .collect()
        }

        assert originals.count() == captured_payments.count()
        assert originals.select("payment_id").distinct().count() == originals.count()
        assert (
            originals.select("capture_id", "payment_id")
            .exceptAll(captured_payments.select("capture_id", "payment_id"))
            .count()
            == 0
        )
        assert set(path_counts) == {str(path) for path in PATHS_WITH_CAPTURE}

    def test_build_source_table_arrives_in_capture_hour_file(
        self, make_table: Callable[..., DataFrame], exact_source: GatewayCapturesSource
    ) -> None:
        """SRC-F.1: a capture arrives in the file of its own hour, not of its
        authorization's, 5 minutes after the hour ends."""
        payments = make_captured_payments(make_table, ["2026-08-14 19:48:12"])

        source_table = exact_source.build_source_table({"payments": payments})

        assert collect_arrivals(source_table) == [
            ("2026-08-14 19:48:12", "2026-08-14 20:05:00")
        ]

    def test_build_source_table_end_date_rows_dropped(
        self, make_table: Callable[..., DataFrame], exact_source: GatewayCapturesSource
    ) -> None:
        """SRC-C.1: a capture whose file arrives after end_date gets no row."""
        payments = make_captured_payments(
            make_table, ["2026-10-31 22:30:00", "2026-10-31 23:40:00"]
        )

        source_table = exact_source.build_source_table({"payments": payments})

        assert collect_arrivals(source_table) == [
            ("2026-10-31 22:30:00", "2026-10-31 23:05:00")
        ]

    def test_build_source_table_late_files_and_duplicates(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-B.5, SRC-T.1: late files are 1 to 48 whole hours late, their rows
        together; copies have their original's values, about 0.1% of captures."""
        originals = find_originals(month_source_table)
        on_time_arrival = F.timestamp_seconds(
            F.unix_seconds(F.date_trunc("hour", "event_ts")) + 65 * 60
        )
        file_delays = (
            originals.groupBy(on_time_arrival.alias("on_time_arrival"))
            .agg(
                F.collect_set(
                    F.unix_seconds(ARRIVAL_COLUMN) - F.unix_seconds(on_time_arrival)
                ).alias("delays")
            )
            .collect()
        )
        late_delays = [row.delays[0] for row in file_delays if row.delays != [0]]
        copies = month_source_table.exceptAll(originals)
        copy_values = copies.drop(ARRIVAL_COLUMN)
        share_check = build_share_count_check(
            "resent duplicates", copies.count(), originals.count(), 0.001
        )

        assert all(len(row.delays) == 1 for row in file_delays)
        assert late_delays
        assert all(delay % 3600 == 0 for delay in late_delays)
        assert all(1 <= delay // 3600 <= 48 for delay in late_delays)
        assert share_check.actual_count > 0
        assert share_check.is_in_range()
        assert copy_values.exceptAll(originals.drop(ARRIVAL_COLUMN)).count() == 0

    def test_write_files_writes_hourly_json_files(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayCapturesSource,
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2: each hour is one JSON Lines file named after its arrival
        hour, with the spec's columns and amounts as text."""
        payments = make_captured_payments(
            make_table, ["2026-08-14 19:48:12", "2026-08-14 20:15:00"]
        )
        source_table = exact_source.build_source_table({"payments": payments})

        written_files = exact_source.write_files(
            source_table, tmp_path, date(2026, 8, 14), date(2026, 8, 14)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "gateway_captures/arrival_date=2026-08-14/gateway_captures_20260814T20.json",
            "gateway_captures/arrival_date=2026-08-14/gateway_captures_20260814T21.json",
        ]
        first_record = json.loads(written_files[0].read_text(encoding="utf-8"))
        assert list(first_record) == SRC_2_1_COLUMNS
        assert first_record["captured_amount"] == "61.20"
        assert first_record["event_ts"] == "2026-08-14T19:48:12Z"
        assert first_record["batch_id"] == "bat_20260814_00412"

    def test_summarize_source_table_counts(
        self,
        captures_source: GatewayCapturesSource,
        month_payment_paths: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """The report counts every capture once, the copies and the late files,
        each in its range, with the volume as an information line."""
        capture_count = month_payment_paths.where(F.col("capture_id").isNotNull()).count()
        row_count = month_source_table.count()

        report = captures_source.summarize_source_table(
            month_source_table, month_payment_paths
        )

        rows_check, resent_check, late_files_check = report.count_checks
        assert report.title == "gateway captures source report"
        assert report.info_lines == (
            f"rows over the history: {row_count:,} "
            "(SRC-V.1 about 3,300,000 on the spec's window)",
        )
        assert (rows_check.actual_count, rows_check.expected_count) == (
            capture_count,
            capture_count,
        )
        assert resent_check.actual_count == row_count - capture_count
        assert late_files_check.actual_count > 0
        assert all(count_check.is_in_range() for count_check in report.count_checks)
