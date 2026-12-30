"""The early alerts source: one line per alert event (Source 7).

The card networks send early alerts in batches at 02:00, 08:00, 14:00 and
20:00 UTC, every day (SRC-F.1). The alerts table holds one row per alert
(task 20); the files hold one row per event (SRC-7.1). Each alert has two:
`alert_received` when it arrives, then `alert_refunded` when the network
reports the merchant's refund (SRC-7.3), or `alert_expired` 72 hours after it
arrived (SRC-7.4). Every event time is already a batch time, so each event
arrives at its own `alert_ts`. The networks' batches are never late, and the
source has no trap.
"""

from collections.abc import Mapping, Sequence

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from corvella.generator.arrival_policy import ArrivalPolicy
from corvella.generator.business_rules.alerts import (
    ALERT_COLUMN_TYPES,
    EXPIRED_OUTCOME,
    REFUNDED_OUTCOME,
)
from corvella.generator.core.checks import check_column_type, check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import (
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.data_traps import DataQualityTrap
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.writers import ARRIVAL_COLUMN, FileWriter

ALERT_TIME_COLUMN = "alert_ts"
"""The file column of each event's batch time, which sets its file."""

EARLY_ALERTS_COLUMNS = StructType(
    [
        StructField("alert_event_id", StringType()),
        StructField("alert_id", StringType()),
        StructField("acquirer_reference", StringType()),
        StructField("network", StringType()),
        StructField("alert_type", StringType()),
        StructField("amount", DecimalType(18, 2)),
        StructField(ALERT_TIME_COLUMN, TimestampType()),
    ]
)
"""The columns of the early alerts files, in the spec's order (SRC-7.1)."""

ALERT_RECEIVED = "alert_received"
"""The `alert_type` of the event that brings the alert."""

ALERT_REFUNDED = "alert_refunded"
"""The `alert_type` of the event that reports the merchant's refund (SRC-7.3)."""

ALERT_EXPIRED = "alert_expired"
"""The `alert_type` of the event 72 hours after an alert not refunded (SRC-7.4)."""

RECEIVED_EVENT_SLOT = 0
"""The slot of an alert's `alert_received` event in its event IDs (decision B1)."""

OUTCOME_EVENT_SLOT = 1
"""The slot of an alert's `alert_refunded` or `alert_expired` event."""

ALERT_EVENT_SLOT_COUNT = 2
"""The events of one alert: its sequence number gives this many event IDs."""

SPEC_RUN_VOLUME_ROWS = 6000
"""SRC-V.1's volume of the early alerts source on the spec's 24-month run, in rows."""

_INPUT_COLUMN_TYPES = {
    column_name: ALERT_COLUMN_TYPES[column_name]
    for column_name in (
        "alert_id",
        "acquirer_reference",
        "network",
        "amount",
        "received_ts",
        "outcome",
        "refunded_ts",
        "expired_ts",
        SEQUENCE_NUMBER_COLUMN,
    )
}
"""The alerts table's columns the source reads, with their types."""

_LOST_ROWS_REASON = "rows were lost or added between the alerts and the files"
"""What a gap between the alerts and the source table means, for the message."""


class EarlyAlertsSource(SourceGenerator):
    """Writes the early alerts files from the alerts, two events per alert.

    Example:
        alerts_source = factory.create("early_alerts")
        generator_tables = {"alerts": alerts}
        source_table = alerts_source.build_source_table(generator_tables)
        report = alerts_source.summarize_source_table(
            source_table, generator_tables
        )
        report.write_to_log(logger)
    """

    def __init__(
        self,
        arrival_policy: ArrivalPolicy,
        traps: Sequence[DataQualityTrap],
        writer: FileWriter,
    ) -> None:
        """Create the source with its delivery parts.

        Args:
            arrival_policy: Adds each row's `arrival_ts`: the network batches.
            traps: The data quality traps, run in order; may be empty.
            writer: Writes the JSON Lines files.
        """
        super().__init__(arrival_policy, traps, writer)
        self._id_factory = IdFactory()

    @property
    def source_name(self) -> str:
        """The inbox folder `early_alerts`, also the file prefix."""
        return "early_alerts"

    @property
    def columns(self) -> StructType:
        """The SRC-7.1 columns, in order, with their types."""
        return EARLY_ALERTS_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """Each event is once in the files: the source resends nothing."""
        return ("alert_event_id",)

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the alerts."""
        return ("alerts",)

    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
        """Count the source table's events against those arriving by `end_date`.

        It runs two Spark jobs: call it on the saved source table and alerts.

        Args:
            source_table: The table `build_source_table` returned.
            generator_tables: The generator's tables it was built from, by entity.

        Returns:
            The "early alerts source report": the rows, exact; SRC-V.1's volume
            as an information line, since it only holds on the spec's window;
            and the events of each type, as an information line.

        The expected rows are the events the arrival policy keeps, so the
        window rule lives in the policy alone.

        Raises:
            KeyError: If `source_table` lacks a column of `columns` or
                `arrival_ts`, `generator_tables` the alerts, or the alerts
                a column the source reads.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's rows differ from the events
                arriving by `end_date`.
        """
        self._check_input_tables(generator_tables)
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType())
        selected_events = self._select_source_table(generator_tables)
        expected_row_count = self.arrival_policy.assign_arrival(selected_events).count()
        type_counts = {
            row.alert_type: row["count"]
            for row in source_table.groupBy("alert_type").count().collect()
        }
        rows_check = build_exact_count_check(
            "rows", sum(type_counts.values()), expected_row_count
        )
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        type_counts_text = ", ".join(
            f"{type_counts.get(alert_type, 0)} {alert_type}"
            for alert_type in (ALERT_RECEIVED, ALERT_REFUNDED, ALERT_EXPIRED)
        )
        return CountReport(
            title="early alerts source report",
            info_lines=(
                f"rows over the history: {rows_check.actual_count:,} "
                f"(SRC-V.1 about {SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
                f"events: {type_counts_text}",
            ),
            count_checks=(rows_check,),
        )

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Split each alert into its two events, with the SRC-7.1 columns.

        Args:
            generator_tables: Holds `alerts`.

        Returns:
            Two rows per alert: its `alert_received` event at `received_ts`,
            and its `alert_refunded` event at `refunded_ts` or its
            `alert_expired` event at `expired_ts`.

        The Spark job stops if an alert's outcome is neither `refunded` nor
        `expired`, naming the alert.

        Raises:
            KeyError: If the alerts lack a column the source reads.
            TypeError: If one of those columns has another type.
        """
        alerts = generator_tables["alerts"]
        check_column_types(alerts, _INPUT_COLUMN_TYPES)
        received_events = self._select_events(
            alerts,
            RECEIVED_EVENT_SLOT,
            F.lit(ALERT_RECEIVED),
            F.col("received_ts"),
        )
        is_refunded = F.col("outcome") == F.lit(REFUNDED_OUTCOME)
        unknown_outcome_message = F.concat(
            F.lit("alert "),
            F.col("alert_id"),
            F.lit(" has outcome '"),
            F.coalesce(F.col("outcome"), F.lit("null")),
            F.lit(f"', not {REFUNDED_OUTCOME} or {EXPIRED_OUTCOME}"),
        )
        # The arrival policy always reads the time, so the check stops the job
        # even when the outcome's type is not computed, as in a count.
        outcome_ts = (
            F.when(is_refunded, F.col("refunded_ts"))
            .when(F.col("outcome") == F.lit(EXPIRED_OUTCOME), F.col("expired_ts"))
            .otherwise(F.raise_error(unknown_outcome_message).cast("timestamp"))
        )
        outcome_events = self._select_events(
            alerts,
            OUTCOME_EVENT_SLOT,
            F.when(is_refunded, F.lit(ALERT_REFUNDED)).otherwise(F.lit(ALERT_EXPIRED)),
            outcome_ts,
        )
        return received_events.unionByName(outcome_events)

    def _select_events(
        self, alerts: DataFrame, event_slot: int, alert_type: Column, alert_ts: Column
    ) -> DataFrame:
        """Select one event of each alert, with the SRC-7.1 columns.

        Args:
            alerts: The alerts, with the columns the source reads.
            event_slot: The event's slot in its alert's event IDs.
            alert_type: The event's type.
            alert_ts: The event's batch time.

        Returns:
            One row per alert, with the columns of `columns`.
        """
        alert_event_id = build_alert_event_id(
            self._id_factory, F.col(SEQUENCE_NUMBER_COLUMN), F.lit(event_slot)
        )
        return alerts.select(
            alert_event_id.alias("alert_event_id"),
            "alert_id",
            "acquirer_reference",
            "network",
            alert_type.alias("alert_type"),
            "amount",
            alert_ts.alias(ALERT_TIME_COLUMN),
        )


def build_alert_event_id(
    id_factory: IdFactory, alert_sequence_number: Column, event_slot: Column
) -> Column:
    """Build an alert event's ID, such as `ale_7C2N5R8V4J` (SRC-C.12, decision B1).

    The event's sequence number is its alert's times `ALERT_EVENT_SLOT_COUNT`,
    plus its slot, so two events never get the same ID, as refund IDs are built
    from their slots (`build_refund_id`).

    Args:
        id_factory: The factory that builds coded IDs.
        alert_sequence_number: Column of the alerts' sequence numbers.
        event_slot: Column of the events' slots, such as `RECEIVED_EVENT_SLOT`.

    Returns:
        A `string` column expression.
    """
    return id_factory.build_slotted_id(
        CodedPrefix.ALERT_EVENT, alert_sequence_number, event_slot, ALERT_EVENT_SLOT_COUNT
    )
