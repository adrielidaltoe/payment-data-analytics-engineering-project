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
from corvella.generator.business_rules.refunds import (
    ALERT_REFUND_REASON,
    REFUND_COLUMN_TYPES,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import build_share_count_check
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import build_gateway_source
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.sources.gateway_refunds import GatewayRefundsSource
from corvella.generator.writers import ARRIVAL_COLUMN, JsonLinesWriter

SRC_4_1_COLUMN_TYPES: dict[str, DataType] = {
    "refund_id": StringType(),
    "payment_id": StringType(),
    "event_ts": TimestampType(),
    "refund_amount": DecimalType(18, 2),
    "reason": StringType(),
}
"""The columns of a refund, with their types, in the spec's order."""

SRC_4_1_COLUMNS = list(SRC_4_1_COLUMN_TYPES)

HOURLY_REFUND_COUNT = 183 * 24
"""Hand-made refunds, one an hour for 183 days: about 22 late files."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""


def make_refunds(
    make_table: Callable[..., DataFrame], refund_times: list[str]
) -> DataFrame:
    """Make refunds, one per refund time given as UTC text.

    Columns no test reads are null.
    """
    rows: list[dict[str, Any]] = [
        {
            "refund_id": f"ref_{position}",
            "payment_id": f"pay_{position}",
            "refund_ts": datetime.fromisoformat(refund_time).replace(tzinfo=UTC),
            "refund_amount": Decimal("25.00"),
            "reason": "customer_return",
        }
        for position, refund_time in enumerate(refund_times, start=1)
    ]
    return make_table(REFUND_COLUMN_TYPES, rows)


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
    """Keep each refund's earliest row, the original, as copies come later."""
    by_refund = Window.partitionBy("refund_id").orderBy(ARRIVAL_COLUMN)
    return (
        source_table.withColumn("row_position", F.row_number().over(by_refund))
        .where(F.col("row_position") == 1)
        .drop("row_position")
    )


def collect_file_delays(originals: DataFrame) -> list[list[int]]:
    """Collect, for each on-time file hour, the delays of its originals in seconds.

    The on-time arrival is 5 minutes after the event's hour ends; a file whose
    rows all have delay 0 is on time.
    """
    on_time_arrival = F.timestamp_seconds(
        F.unix_seconds(F.date_trunc("hour", "event_ts")) + 65 * 60
    )
    return [
        row.delays
        for row in originals.groupBy(on_time_arrival.alias("on_time_arrival"))
        .agg(
            F.collect_set(
                F.unix_seconds(ARRIVAL_COLUMN) - F.unix_seconds(on_time_arrival)
            ).alias("delays")
        )
        .collect()
    ]


@pytest.fixture(scope="module")
def refunds_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayRefundsSource:
    """Return the refunds source, as the factory builds it."""
    source = build_gateway_source(GatewayRefundsSource, month_scenario, month_calendar)
    assert isinstance(source, GatewayRefundsSource)
    return source


@pytest.fixture(scope="module")
def exact_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayRefundsSource:
    """Return the refunds source with no late file and no duplicate."""
    arrival_policy = HourlyFiles(
        month_scenario, month_calendar, "gateway_refunds", "event_ts", 0.0
    )
    return GatewayRefundsSource(arrival_policy, [], JsonLinesWriter())


@pytest.fixture(scope="module")
def month_source_table(
    refunds_source: GatewayRefundsSource, month_all_refunds: DataFrame
) -> Iterator[DataFrame]:
    """Build the hand-made month's refunds source table once, kept in memory."""
    source_table = refunds_source.build_source_table(
        {"refunds": month_all_refunds}
    ).cache()
    yield source_table
    source_table.unpersist()


class TestGatewayRefundsSource:
    """Tests of GatewayRefundsSource, with hand-made refunds and month."""

    def test_build_source_table_spec_columns_in_order(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-4.1: the files hold the spec's columns, in order, with their types."""
        assert month_source_table.columns == [*SRC_4_1_COLUMNS, ARRIVAL_COLUMN]
        assert [
            field.dataType for field in month_source_table.schema.fields[:-1]
        ] == list(SRC_4_1_COLUMN_TYPES.values())

    def test_build_source_table_one_row_per_refund(
        self, month_all_refunds: DataFrame, month_source_table: DataFrame
    ) -> None:
        """SRC-4.1, SRC-4.5: every refund, ordinary or alert, has one original row
        with its own time, and the alert refunds have reason dispute_alert."""
        originals = find_originals(month_source_table)
        expected_rows = month_all_refunds.select(
            "refund_id",
            "payment_id",
            F.col("refund_ts").alias("event_ts"),
            "refund_amount",
            "reason",
        )
        alert_refund_count = originals.where(
            F.col("reason") == ALERT_REFUND_REASON
        ).count()

        assert originals.count() == month_all_refunds.count()
        assert originals.drop(ARRIVAL_COLUMN).exceptAll(expected_rows).count() == 0
        assert alert_refund_count > 0
        assert (
            alert_refund_count
            == month_all_refunds.where(F.col("reason") == ALERT_REFUND_REASON).count()
        )

    def test_build_source_table_arrives_in_refund_hour_file(
        self, make_table: Callable[..., DataFrame], exact_source: GatewayRefundsSource
    ) -> None:
        """SRC-F.1: a refund arrives in the file of its hour, 5 minutes after it ends."""
        refunds = make_refunds(make_table, ["2026-03-18 16:40:02"])

        source_table = exact_source.build_source_table({"refunds": refunds})

        assert collect_arrivals(source_table) == [
            ("2026-03-18 16:40:02", "2026-03-18 17:05:00")
        ]

    def test_build_source_table_end_date_rows_dropped(
        self, make_table: Callable[..., DataFrame], exact_source: GatewayRefundsSource
    ) -> None:
        """SRC-C.1: a refund whose file arrives after end_date gets no row."""
        refunds = make_refunds(make_table, ["2026-10-31 22:30:00", "2026-10-31 23:40:00"])

        source_table = exact_source.build_source_table({"refunds": refunds})

        assert collect_arrivals(source_table) == [
            ("2026-10-31 22:30:00", "2026-10-31 23:05:00")
        ]

    def test_build_source_table_late_files_whole_hours(
        self, make_table: Callable[..., DataFrame], refunds_source: GatewayRefundsSource
    ) -> None:
        """SRC-B.5: on one refund an hour for 183 days, about 0.5% of the files are
        late, each by 1 to 48 whole hours, its rows together."""
        first_refund_ts = datetime(2026, 1, 1, 0, 30)
        refund_times = [
            f"{first_refund_ts + timedelta(hours=hour_offset):%Y-%m-%d %H:%M:%S}"
            for hour_offset in range(HOURLY_REFUND_COUNT)
        ]
        refunds = make_refunds(make_table, refund_times)
        originals = find_originals(
            refunds_source.build_source_table({"refunds": refunds})
        )

        file_delays = collect_file_delays(originals)

        late_delays = [delays[0] for delays in file_delays if delays != [0]]
        late_files_check = build_share_count_check(
            "late files", len(late_delays), len(file_delays), GATEWAY_LATE_FILE_SHARE
        )
        assert all(len(delays) == 1 for delays in file_delays)
        assert late_delays
        assert late_files_check.is_in_range()
        assert all(delay % 3600 == 0 for delay in late_delays)
        assert all(1 <= delay // 3600 <= 48 for delay in late_delays)

    def test_build_source_table_duplicates_keep_values(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-T.1: about 0.1% of the refunds are resent, each copy with its
        original's values."""
        originals = find_originals(month_source_table)
        copies = month_source_table.exceptAll(originals)
        share_check = build_share_count_check(
            "resent duplicates", copies.count(), originals.count(), GATEWAY_RESEND_SHARE
        )

        assert copies.count() > 0
        assert share_check.is_in_range()
        assert (
            copies.drop(ARRIVAL_COLUMN).exceptAll(originals.drop(ARRIVAL_COLUMN)).count()
            == 0
        )

    def test_build_source_table_missing_refunds_column_raises_error(
        self, make_table: Callable[..., DataFrame], exact_source: GatewayRefundsSource
    ) -> None:
        refunds = make_refunds(make_table, ["2026-03-18 16:40:02"]).drop("refund_ts")

        with pytest.raises(KeyError, match="the table has no refund_ts column"):
            exact_source.build_source_table({"refunds": refunds})

    def test_write_files_writes_hourly_json_files(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayRefundsSource,
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.10: each hour is one JSON Lines file named after
        its arrival hour, with the spec's columns and amounts as text."""
        refunds = make_refunds(make_table, ["2026-03-18 16:40:02", "2026-03-18 17:15:00"])
        source_table = exact_source.build_source_table({"refunds": refunds})

        written_files = exact_source.write_files(
            source_table, tmp_path, date(2026, 3, 18), date(2026, 3, 18)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "gateway_refunds/arrival_date=2026-03-18/gateway_refunds_20260318T17.json",
            "gateway_refunds/arrival_date=2026-03-18/gateway_refunds_20260318T18.json",
        ]
        first_record = json.loads(written_files[0].read_text(encoding="utf-8"))
        assert list(first_record) == SRC_4_1_COLUMNS
        assert first_record["refund_amount"] == "25.00"
        assert first_record["event_ts"] == "2026-03-18T16:40:02Z"

    def test_summarize_source_table_counts(
        self,
        refunds_source: GatewayRefundsSource,
        month_all_refunds: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """The report counts every refund once, the copies and the late files,
        each in its range, with the volume as an information line."""
        refund_count = month_all_refunds.count()
        row_count = month_source_table.count()

        report = refunds_source.summarize_source_table(
            month_source_table, month_all_refunds
        )

        rows_check, resent_check, _ = report.count_checks
        assert report.title == "gateway refunds source report"
        assert report.info_lines == (
            f"rows over the history: {row_count:,} "
            "(SRC-V.1 about 100,000 on the spec's window)",
        )
        assert (rows_check.actual_count, rows_check.expected_count) == (
            refund_count,
            refund_count,
        )
        assert resent_check.actual_count == row_count - refund_count
        assert all(count_check.is_in_range() for count_check in report.count_checks)
