import json
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame
from pyspark.sql.types import DataType, DecimalType, StringType, TimestampType

from corvella.generator.arrival_policy import HourlyFiles
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import build_gateway_source
from corvella.generator.sources.gateway_voids import GatewayVoidsSource
from corvella.generator.writers import ARRIVAL_COLUMN, JsonLinesWriter

SRC_3_1_COLUMN_TYPES: dict[str, DataType] = {
    "void_id": StringType(),
    "payment_id": StringType(),
    "authorization_id": StringType(),
    "capture_id": StringType(),
    "event_ts": TimestampType(),
    "void_amount": DecimalType(18, 2),
    "reason": StringType(),
}
"""The columns of a void, with their types, in the spec's order."""

SRC_3_1_COLUMNS = list(SRC_3_1_COLUMN_TYPES)

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""

VOID_BEFORE_CAPTURE: dict[str, Any] = {
    "path": PaymentPath.VOIDED_BEFORE_CAPTURE.value,
    "void_amount": Decimal("65.00"),
    "void_reason": "order_cancelled",
}
"""The values of a payment voided before capture: it has no capture."""

VOID_AFTER_CAPTURE: dict[str, Any] = {
    "path": PaymentPath.VOIDED_AFTER_CAPTURE.value,
    "capture_id": "cap_6N2F7Y1D9R",
    "void_amount": Decimal("24.99"),
    "void_reason": "wrong_amount",
}
"""The values of a payment voided after capture."""


def make_voided_payments(
    make_table: Callable[..., DataFrame], voids: list[tuple[str, dict[str, Any]]]
) -> DataFrame:
    """Make voided payments from `(void_ts UTC text, values)`.

    Each is authorized an hour earlier; columns no test reads are null.
    """
    rows: list[dict[str, Any]] = []
    for position, (void_time, values) in enumerate(voids, start=1):
        void_ts = datetime.fromisoformat(void_time).replace(tzinfo=UTC)
        rows.append(
            {
                "authorization_id": f"auth_{position}",
                "payment_id": f"pay_{position}",
                "event_ts": void_ts - timedelta(hours=1),
                "void_id": f"void_{position}",
                "void_ts": void_ts,
                **values,
            }
        )
    return make_table(PAYMENT_PATH_COLUMN_TYPES, rows)


@pytest.fixture(scope="module")
def voids_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayVoidsSource:
    """Return the voids source, as the factory builds it."""
    source = build_gateway_source(GatewayVoidsSource, month_scenario, month_calendar)
    assert isinstance(source, GatewayVoidsSource)
    return source


@pytest.fixture(scope="module")
def exact_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayVoidsSource:
    """Return the voids source with no late file and no duplicate."""
    arrival_policy = HourlyFiles(
        month_scenario, month_calendar, "gateway_voids", "event_ts", 0.0
    )
    return GatewayVoidsSource(arrival_policy, [], JsonLinesWriter())


@pytest.fixture(scope="module")
def month_source_table(
    voids_source: GatewayVoidsSource, month_payment_paths: DataFrame
) -> Iterator[DataFrame]:
    """Build the hand-made month's voids source table once, kept in memory."""
    source_table = voids_source.build_source_table(
        {"payments": month_payment_paths}
    ).cache()
    yield source_table
    source_table.unpersist()


class TestGatewayVoidsSource:
    """Tests of GatewayVoidsSource, with hand-made payments and month."""

    def test_build_source_table_spec_columns_in_order(
        self, voids_source: GatewayVoidsSource, month_payment_paths: DataFrame
    ) -> None:
        """SRC-3.1: the files hold the spec's columns, in order, with their types."""
        source_table = voids_source.build_source_table({"payments": month_payment_paths})

        assert source_table.columns == [*SRC_3_1_COLUMNS, ARRIVAL_COLUMN]
        assert [field.dataType for field in source_table.schema.fields[:-1]] == list(
            SRC_3_1_COLUMN_TYPES.values()
        )

    def test_build_source_table_one_row_per_void(
        self, month_payment_paths: DataFrame, month_source_table: DataFrame
    ) -> None:
        """SRC-3.1: every voided payment has one original row, with its reason, and a
        capture_id exactly when it was voided after capture."""
        originals = month_source_table.dropDuplicates(["void_id"])
        voided_payments = month_payment_paths.where(F.col("void_id").isNotNull())
        compared = originals.join(
            voided_payments.select("void_id", "path", "void_reason"), "void_id"
        )
        path_rows = (
            compared.groupBy("path", F.col("capture_id").isNull().alias("has_no_capture"))
            .count()
            .collect()
        )

        assert originals.count() == voided_payments.count()
        assert compared.count() == voided_payments.count()
        assert compared.where(F.col("reason") != F.col("void_reason")).count() == 0
        assert {(row.path, row.has_no_capture) for row in path_rows} == {
            (PaymentPath.VOIDED_BEFORE_CAPTURE.value, True),
            (PaymentPath.VOIDED_AFTER_CAPTURE.value, False),
        }

    def test_build_source_table_arrives_in_void_hour_file(
        self, make_table: Callable[..., DataFrame], exact_source: GatewayVoidsSource
    ) -> None:
        """SRC-F.1: a void arrives in the file of its own hour, 5 minutes after the
        hour ends."""
        payments = make_voided_payments(
            make_table, [("2026-08-14 22:22:31", VOID_BEFORE_CAPTURE)]
        )

        source_table = exact_source.build_source_table({"payments": payments})
        rows = source_table.select(
            F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival")
        ).collect()

        assert [row.arrival for row in rows] == ["2026-08-14 23:05:00"]

    def test_write_files_writes_hourly_json_files(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayVoidsSource,
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.10: each hour is one JSON Lines file named after
        its arrival hour; a void before capture has a null capture_id, and amounts
        are text."""
        payments = make_voided_payments(
            make_table,
            [
                ("2026-08-14 18:41:30", VOID_AFTER_CAPTURE),
                ("2026-08-14 22:22:31", VOID_BEFORE_CAPTURE),
            ],
        )
        source_table = exact_source.build_source_table({"payments": payments})

        written_files = exact_source.write_files(
            source_table, tmp_path, date(2026, 8, 14), date(2026, 8, 14)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "gateway_voids/arrival_date=2026-08-14/gateway_voids_20260814T19.json",
            "gateway_voids/arrival_date=2026-08-14/gateway_voids_20260814T23.json",
        ]
        after_capture = json.loads(written_files[0].read_text(encoding="utf-8"))
        before_capture = json.loads(written_files[1].read_text(encoding="utf-8"))
        assert list(before_capture) == SRC_3_1_COLUMNS
        assert before_capture["capture_id"] is None
        assert before_capture["void_amount"] == "65.00"
        assert before_capture["reason"] == "order_cancelled"
        assert before_capture["event_ts"] == "2026-08-14T22:22:31Z"
        assert after_capture["capture_id"] == "cap_6N2F7Y1D9R"
        assert after_capture["reason"] == "wrong_amount"

    def test_summarize_source_table_counts(
        self,
        voids_source: GatewayVoidsSource,
        month_payment_paths: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """The report counts every void once, the copies and the late files, each in
        its range, with the volume as an information line."""
        void_count = month_payment_paths.where(F.col("void_id").isNotNull()).count()
        row_count = month_source_table.count()

        report = voids_source.summarize_source_table(
            month_source_table, month_payment_paths
        )

        rows_check, resent_check, _ = report.count_checks
        assert report.title == "gateway voids source report"
        assert report.info_lines == (
            f"rows over the history: {row_count:,} "
            "(SRC-V.1 about 26,000 on the spec's window)",
        )
        assert (rows_check.actual_count, rows_check.expected_count) == (
            void_count,
            void_count,
        )
        assert resent_check.actual_count == row_count - void_count
        assert all(count_check.is_in_range() for count_check in report.count_checks)
