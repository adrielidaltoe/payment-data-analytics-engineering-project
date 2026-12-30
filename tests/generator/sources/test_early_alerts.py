import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DataType, DecimalType, StringType, TimestampType

from corvella.generator.business_rules.alerts import (
    ALERT_BATCH_HOURS,
    ALERT_COLUMN_TYPES,
)
from corvella.generator.business_rules.refunds import ALERT_REFUND_REASON
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.identifiers import IdFactory
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.early_alerts import (
    EarlyAlertsSource,
    build_alert_event_id,
)
from corvella.generator.sources.factory import (
    build_early_alerts_source,
    build_gateway_source,
)
from corvella.generator.sources.gateway_refunds import GatewayRefundsSource
from corvella.generator.writers import ARRIVAL_COLUMN

SRC_7_1_COLUMN_TYPES: dict[str, DataType] = {
    "alert_event_id": StringType(),
    "alert_id": StringType(),
    "acquirer_reference": StringType(),
    "network": StringType(),
    "alert_type": StringType(),
    "amount": DecimalType(18, 2),
    "alert_ts": TimestampType(),
}
"""The columns of an alert event, with their types, in the spec's order."""

SRC_7_1_COLUMNS = list(SRC_7_1_COLUMN_TYPES)

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""

ALERT_TIME_COLUMNS = {
    "received": "received_ts",
    "refunded": "refunded_ts",
    "expired": "expired_ts",
}
"""The alerts table's column of each event's time, by its outcome word."""


def make_alerts(
    make_table: Callable[..., DataFrame], alerts: list[dict[str, Any]]
) -> DataFrame:
    """Make alerts from dicts of `outcome` and UTC text times.

    Each alert gets a sequence number, an ID, a reference, a network and an
    amount from its position; columns no test reads are null.
    """
    rows: list[dict[str, Any]] = []
    for position, alert in enumerate(alerts, start=1):
        row: dict[str, Any] = {
            "alert_id": f"alr_{position}",
            "payment_id": f"pay_{position}",
            "acquirer_reference": f"2469216606400000000000{position}",
            "network": "visa",
            "amount": Decimal("100.00"),
            "outcome": alert["outcome"],
            "sequence_number": position,
        }
        for time_word, column_name in ALERT_TIME_COLUMNS.items():
            if time_word in alert:
                row[column_name] = datetime.fromisoformat(alert[time_word]).replace(
                    tzinfo=UTC
                )
        rows.append(row)
    return make_table(ALERT_COLUMN_TYPES, rows)


def collect_events(source_table: DataFrame) -> list[tuple[str, str, str, str]]:
    """Collect each row's alert, type, `alert_ts` and `arrival_ts`, in time order."""
    rows = (
        source_table.select(
            "alert_id",
            "alert_type",
            F.date_format("alert_ts", UTC_TEXT_FORMAT).alias("alert_time"),
            F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival"),
        )
        .orderBy("alert_time", "alert_id")
        .collect()
    )
    return [(row.alert_id, row.alert_type, row.alert_time, row.arrival) for row in rows]


@pytest.fixture(scope="module")
def alerts_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> EarlyAlertsSource:
    """Return the early alerts source, as the factory builds it."""
    return build_early_alerts_source(month_scenario, month_calendar)


@pytest.fixture(scope="module")
def month_source_table(
    alerts_source: EarlyAlertsSource,
    month_alerts: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the hand-made month's early alerts source table once, saved."""
    return save_table(alerts_source.build_source_table({"alerts": month_alerts}))


@pytest.fixture(scope="module")
def month_events(month_source_table: DataFrame, month_alerts: DataFrame) -> list[Any]:
    """Collect the hand-made month's events, each with its alert's columns."""
    alert_columns = month_alerts.select(
        "alert_id",
        "payment_id",
        F.col("acquirer_reference").alias("alert_acquirer_reference"),
        F.col("network").alias("alert_network"),
        F.col("amount").alias("alert_amount"),
        "outcome",
        F.unix_seconds("received_ts").alias("received_seconds"),
        F.unix_seconds("refunded_ts").alias("refunded_seconds"),
        F.unix_seconds("expired_ts").alias("expired_seconds"),
    )
    return (
        month_source_table.withColumn("alert_seconds", F.unix_seconds("alert_ts"))
        .withColumn("arrival_seconds", F.unix_seconds(ARRIVAL_COLUMN))
        .join(alert_columns, "alert_id")
        .collect()
    )


class TestEarlyAlertsSource:
    """Tests of EarlyAlertsSource, with hand-made alerts and month."""

    def test_build_source_table_spec_columns_in_order(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-7.1: the files hold the spec's columns, in order, with their types."""
        assert month_source_table.columns == [*SRC_7_1_COLUMNS, ARRIVAL_COLUMN]
        assert [
            field.dataType for field in month_source_table.schema.fields[:-1]
        ] == list(SRC_7_1_COLUMN_TYPES.values())

    def test_build_source_table_two_events_per_alert(
        self, month_alerts: DataFrame, month_events: list[Any]
    ) -> None:
        """SRC-7.1, SRC-7.3, SRC-7.4: each alert has its alert_received event at
        its arrival, then alert_refunded or alert_expired by its outcome, both
        with the alert's reference, network and amount."""
        events_by_alert: dict[str, dict[str, Any]] = {}
        for event in month_events:
            events_by_alert.setdefault(event.alert_id, {})[event.alert_type] = event
        outcome_types = {"refunded": "alert_refunded", "expired": "alert_expired"}

        assert len(month_events) == 2 * month_alerts.count()
        assert len(events_by_alert) == month_alerts.count()
        for alert_events in events_by_alert.values():
            received = alert_events["alert_received"]
            outcome_type = outcome_types[received.outcome]
            assert set(alert_events) == {"alert_received", outcome_type}
            outcome_event = alert_events[outcome_type]
            assert received.alert_seconds == received.received_seconds
            assert outcome_event.alert_seconds == getattr(
                outcome_event, f"{received.outcome}_seconds"
            )
            for event in alert_events.values():
                assert event.acquirer_reference == event.alert_acquirer_reference
                assert event.network == event.alert_network
                assert event.amount == event.alert_amount
        assert {event.alert_type for event in month_events} == {
            "alert_received",
            "alert_refunded",
            "alert_expired",
        }

    def test_build_source_table_refunded_alert_follows_refund(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_all_refunds: DataFrame,
        month_events: list[Any],
    ) -> None:
        """SRC-7.3, SRC-4.5: each alert_refunded event's payment has a
        dispute_alert refund in the refunds source, issued before the event."""
        refunds_source = build_gateway_source(
            GatewayRefundsSource, month_scenario, month_calendar
        )
        refund_seconds = {
            row.payment_id: row.event_seconds
            for row in refunds_source.build_source_table({"refunds": month_all_refunds})
            .where(F.col("reason") == ALERT_REFUND_REASON)
            .select("payment_id", F.unix_seconds("event_ts").alias("event_seconds"))
            .collect()
        }
        refunded_events = [
            event for event in month_events if event.alert_type == "alert_refunded"
        ]

        assert refunded_events
        assert len(refund_seconds) == len(refunded_events)
        for event in refunded_events:
            assert refund_seconds[event.payment_id] < event.alert_seconds

    def test_build_source_table_expired_72_hours_after_received(
        self, month_events: list[Any]
    ) -> None:
        """SRC-7.4: each alert_expired event comes 72 hours after alert_received."""
        received_seconds = {
            event.alert_id: event.alert_seconds
            for event in month_events
            if event.alert_type == "alert_received"
        }
        expired_events = [
            event for event in month_events if event.alert_type == "alert_expired"
        ]

        assert expired_events
        for event in expired_events:
            assert event.alert_seconds - received_seconds[event.alert_id] == 72 * 3600

    def test_build_source_table_event_ids_unique(self, month_events: list[Any]) -> None:
        """SRC-C.12: every event ID is ale_ and a 10-character code, none repeated."""
        event_ids = [event.alert_event_id for event in month_events]

        assert all(
            re.fullmatch(r"ale_[0-9A-DF-HJ-NP-TV-Z]{10}", event_id)
            for event_id in event_ids
        )
        assert len(set(event_ids)) == len(event_ids)

    def test_build_source_table_arrives_at_alert_time(
        self, month_events: list[Any]
    ) -> None:
        """SRC-F.1, SRC-7.1: each event arrives in the batch of its alert_ts, at
        02, 08, 14 or 20 UTC."""
        batch_seconds = {hour * 3600 for hour in ALERT_BATCH_HOURS}

        for event in month_events:
            assert event.arrival_seconds == event.alert_seconds
            assert event.alert_seconds % 86400 in batch_seconds

    def test_build_source_table_end_date_rows_dropped(
        self, make_table: Callable[..., DataFrame], alerts_source: EarlyAlertsSource
    ) -> None:
        """SRC-C.1: an alert received before end_date that expires after it has
        only its alert_received event."""
        alerts = make_alerts(
            make_table,
            [
                {
                    "outcome": "expired",
                    "received": "2026-10-30 20:00:00",
                    "expired": "2026-11-02 20:00:00",
                }
            ],
        )

        source_table = alerts_source.build_source_table({"alerts": alerts})

        assert collect_events(source_table) == [
            (
                "alr_1",
                "alert_received",
                "2026-10-30 20:00:00",
                "2026-10-30 20:00:00",
            )
        ]

    def test_build_source_table_unknown_outcome_raises_error(
        self, make_table: Callable[..., DataFrame], alerts_source: EarlyAlertsSource
    ) -> None:
        alerts = make_alerts(
            make_table,
            [{"outcome": "disputed", "received": "2026-03-10 20:00:00"}],
        )

        source_table = alerts_source.build_source_table({"alerts": alerts})

        with pytest.raises(
            SparkRuntimeException,
            match="alert alr_1 has outcome 'disputed', not refunded or expired",
        ):
            source_table.collect()

    def test_build_source_table_missing_alerts_column_raises_error(
        self, make_table: Callable[..., DataFrame], alerts_source: EarlyAlertsSource
    ) -> None:
        alerts = make_alerts(
            make_table,
            [{"outcome": "expired", "received": "2026-03-10 20:00:00"}],
        ).drop("refunded_ts")

        with pytest.raises(KeyError, match="the table has no refunded_ts column"):
            alerts_source.build_source_table({"alerts": alerts})

    def test_write_files_writes_batch_json_files(
        self,
        make_table: Callable[..., DataFrame],
        alerts_source: EarlyAlertsSource,
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.10: each batch is one JSON Lines file named after
        its time, with the spec's columns and the amount as text."""
        alerts = make_alerts(
            make_table,
            [
                {
                    "outcome": "refunded",
                    "received": "2026-03-22 14:00:00",
                    "refunded": "2026-03-24 08:00:00",
                }
            ],
        )
        source_table = alerts_source.build_source_table({"alerts": alerts})

        written_files = alerts_source.write_files(
            source_table, tmp_path, date(2026, 3, 22), date(2026, 3, 24)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "early_alerts/arrival_date=2026-03-22/early_alerts_20260322T14.json",
            "early_alerts/arrival_date=2026-03-24/early_alerts_20260324T08.json",
        ]
        last_record = json.loads(written_files[1].read_text(encoding="utf-8"))
        assert list(last_record) == SRC_7_1_COLUMNS
        assert last_record["alert_type"] == "alert_refunded"
        assert last_record["amount"] == "100.00"
        assert last_record["alert_ts"] == "2026-03-24T08:00:00Z"

    def test_summarize_source_table_counts(
        self,
        alerts_source: EarlyAlertsSource,
        month_alerts: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """The report counts every event once, with the volume and the events of
        each type as information lines."""
        alert_count = month_alerts.count()
        refunded_count = month_alerts.where(F.col("outcome") == "refunded").count()

        report = alerts_source.summarize_source_table(
            month_source_table, {"alerts": month_alerts}
        )

        (rows_check,) = report.count_checks
        assert report.title == "early alerts source report"
        assert report.info_lines == (
            f"rows over the history: {2 * alert_count:,} "
            "(SRC-V.1 about 6,000 on the spec's window)",
            f"events: {alert_count} alert_received, {refunded_count} alert_refunded, "
            f"{alert_count - refunded_count} alert_expired",
        )
        assert (rows_check.actual_count, rows_check.expected_count) == (
            2 * alert_count,
            2 * alert_count,
        )
        assert rows_check.is_in_range()

    def test_summarize_source_table_lost_rows_raises_error(
        self,
        alerts_source: EarlyAlertsSource,
        month_alerts: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        event_count = month_source_table.count()
        first_event_id = month_source_table.agg(F.min("alert_event_id")).first()[0]  # type: ignore[index]
        source_table = month_source_table.where(F.col("alert_event_id") != first_event_id)

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"the source table's rows: {event_count - 1}, expected {event_count}; "
                "rows were lost or added between the alerts and the files"
            ),
        ):
            alerts_source.summarize_source_table(source_table, {"alerts": month_alerts})

    def test_summarize_source_table_missing_arrival_raises_error(
        self,
        alerts_source: EarlyAlertsSource,
        month_alerts: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        with pytest.raises(KeyError, match="the table has no arrival_ts column"):
            alerts_source.summarize_source_table(
                month_source_table.drop(ARRIVAL_COLUMN), {"alerts": month_alerts}
            )


class TestBuildAlertEventId:
    """Tests of build_alert_event_id."""

    def test_build_alert_event_id_slots_give_distinct_ids(
        self, spark: SparkSession
    ) -> None:
        """SRC-C.12: each alert and slot gets its own ID, the same on every call."""
        keys = spark.createDataFrame(
            [(1, 0), (1, 1), (2, 0), (2, 1)], "sequence_number long, event_slot int"
        )
        event_id = build_alert_event_id(
            IdFactory(), F.col("sequence_number"), F.col("event_slot")
        )

        first_ids = [row[0] for row in keys.select(event_id).collect()]
        second_ids = [row[0] for row in keys.select(event_id).collect()]

        assert all(event_id.startswith("ale_") for event_id in first_ids)
        assert len(set(first_ids)) == 4
        assert first_ids == second_ids
