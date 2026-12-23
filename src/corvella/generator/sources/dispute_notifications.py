"""The dispute notifications source: one line per network notice (Source 6).

The card networks send dispute notices in batches at 14:00, 16:00, 18:00 and
20:00 UTC on business days (SRC-F.1, SRC-6.5). The business rules keep one row
per dispute and round (`dispute_rounds`, tasks 24 and 25); the files hold one
row per notice (SRC-6.1). Each round has its opened notice
(`chargeback_opened`, `pre_arbitration_opened` or `arbitration_opened`), and a
fought round its ruling, `dispute_won` or `dispute_lost`. An accepted or
expired round gets no ruling (SRC-6.2). Every opened and ruling time is
already a batch time, so each notice arrives at its own `received_ts`. 0.5%
of the notices are resent in a later batch (SRC-T.1); the references that
match no sale (SRC-T.2) are already in the disputes table (task 23).
"""

from collections.abc import Mapping, Sequence

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from corvella.generator.arrival_policy import ArrivalPolicy
from corvella.generator.business_rules.dispute_rounds import (
    AUTO_ACCEPTED_OUTCOME,
    DISPUTE_ROUND_COLUMN_TYPES,
    EXPIRED_OUTCOME,
    FIRST_CHARGEBACK_STAGE,
    LOST_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    WON_OUTCOME,
)
from corvella.generator.business_rules.disputes import DISPUTE_COLUMN_TYPES
from corvella.generator.business_rules.later_rounds import (
    ARBITRATION_STAGE,
    PRE_ARBITRATION_STAGE,
)
from corvella.generator.core.checks import check_column_type, check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import (
    ROWS_PER_MONTH,
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.data_traps import DataQualityTrap
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.writers import ARRIVAL_COLUMN, FileWriter

RECEIVED_TIME_COLUMN = "received_ts"
"""The file column of each notice's batch time, which sets its file."""

DISPUTE_NOTIFICATIONS_COLUMNS = StructType(
    [
        StructField("notification_id", StringType()),
        StructField("dispute_id", StringType()),
        StructField("acquirer_reference", StringType()),
        StructField("network", StringType()),
        StructField("notification_type", StringType()),
        StructField("reason_code", StringType()),
        StructField("amount", DecimalType(18, 2)),
        StructField("respond_by", DateType()),
        StructField(RECEIVED_TIME_COLUMN, TimestampType()),
        StructField("cardholder_name", StringType()),
        StructField("cardholder_email", StringType()),
    ]
)
"""The columns of the dispute notifications files, in the spec's order (SRC-6.1)."""

CHARGEBACK_OPENED = "chargeback_opened"
PRE_ARBITRATION_OPENED = "pre_arbitration_opened"
ARBITRATION_OPENED = "arbitration_opened"
DISPUTE_WON = "dispute_won"
DISPUTE_LOST = "dispute_lost"
"""The `notification_type` values (SRC-6.1)."""

NOTIFICATION_TYPES = (
    CHARGEBACK_OPENED,
    PRE_ARBITRATION_OPENED,
    ARBITRATION_OPENED,
    DISPUTE_WON,
    DISPUTE_LOST,
)
"""Every notification type, in the order the report lists them."""

OPENED_TYPE_BY_STAGE = {
    FIRST_CHARGEBACK_STAGE: CHARGEBACK_OPENED,
    PRE_ARBITRATION_STAGE: PRE_ARBITRATION_OPENED,
    ARBITRATION_STAGE: ARBITRATION_OPENED,
}
"""The opened notice of each round's stage."""

OPENED_SLOT_BY_STAGE = {
    FIRST_CHARGEBACK_STAGE: 0,
    PRE_ARBITRATION_STAGE: 2,
    ARBITRATION_STAGE: 4,
}
"""The slot of each stage's opened notice in its dispute's notice IDs; its
ruling takes the next slot (decision B1)."""

RULING_SLOT_OFFSET = 1
"""A ruling's slot is its round's opened slot plus this."""

NOTIFICATION_SLOT_COUNT = 6
"""The notices of one dispute: two per round, three rounds."""

NOTIFICATION_START_SEQUENCE_NUMBER = (2000 * 12) * ROWS_PER_MONTH
"""The sequence number of January 2000's first sale (month number × rows per month).

Notices are numbered from it: a 2026 sale's sequence number times six slots would
pass the 2**50 codes an ID holds, so the parent is the dispute's sequence number
minus this (decision E1). A dispute of a sale before 2000 stops the job."""

FOUGHT_OUTCOMES = (WON_OUTCOME, LOST_OUTCOME)
"""The outcomes with a ruling notice; the others get none (SRC-6.2)."""

KNOWN_OUTCOMES = (
    AUTO_ACCEPTED_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    EXPIRED_OUTCOME,
    *FOUGHT_OUTCOMES,
)
"""Every outcome a round can have."""

CARDHOLDER_NUMBER_RANGE = (1, 999_999)
"""The cardholder's number in the fake name and email (SRC-C.9, decision A1)."""

CARDHOLDER_NUMBER_WIDTH = 6
"""Digits of the cardholder's number, zero-padded: `Cardholder 004812`."""

NOTIFICATION_RESEND_SHARE = 0.005
"""The share of notices resent in a later batch (SRC-T.1)."""

SPEC_RUN_VOLUME_ROWS = 19000
"""SRC-V.1's volume of the dispute notifications source on the spec's 24-month
run, in rows."""

_DISPUTE_INPUT_COLUMN_TYPES = {
    column_name: DISPUTE_COLUMN_TYPES[column_name]
    for column_name in (
        "dispute_id",
        "acquirer_reference",
        "network",
        "reason_code",
        "is_unmatched_reference",
        SEQUENCE_NUMBER_COLUMN,
    )
}
"""The disputes table's columns the source reads, with their types."""

_ROUND_INPUT_COLUMN_TYPES = {
    column_name: DISPUTE_ROUND_COLUMN_TYPES[column_name]
    for column_name in (
        "dispute_id",
        "stage",
        "opened_ts",
        "respond_by",
        "round_amount",
        "outcome",
        "ruling_ts",
        "returned_amount",
    )
}
"""The dispute rounds table's columns the source reads, with their types."""

_HAS_DISPUTE_COLUMN = "has_dispute"
"""Temporary column: true when the round's dispute is in the disputes table."""


_LOST_ROWS_REASON = "rows were lost or added between the dispute rounds and the files"
"""What a gap between the rounds and the source table means, for the message."""


class DisputeNotificationsSource(SourceGenerator):
    """Writes the dispute notifications files from the rounds and their disputes.

    Example:
        notifications_source = factory.create("dispute_notifications")
        source_table = notifications_source.build_source_table(
            {"disputes": disputes, "dispute_rounds": dispute_rounds}
        )
        notifications_source.summarize_source_table(
            source_table, disputes, dispute_rounds
        ).write_to_log(logger)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        arrival_policy: ArrivalPolicy,
        traps: Sequence[DataQualityTrap],
        writer: FileWriter,
    ) -> None:
        """Create the source with its delivery parts.

        Args:
            scenario: The run's settings: its seed, for the cardholder's number.
            arrival_policy: Adds each row's `arrival_ts`: the network batches.
            traps: The data quality traps, run in order; may be empty.
            writer: Writes the JSON Lines files.
        """
        super().__init__(arrival_policy, traps, writer)
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()

    @property
    def source_name(self) -> str:
        """The inbox folder `dispute_notifications`, also the file prefix."""
        return "dispute_notifications"

    @property
    def columns(self) -> StructType:
        """The SRC-6.1 columns, in order, with their types."""
        return DISPUTE_NOTIFICATIONS_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """A resent copy always arrives in a later batch, so each ID is once a file."""
        return ("notification_id",)

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the disputes and their rounds."""
        return ("disputes", "dispute_rounds")

    def summarize_source_table(
        self, source_table: DataFrame, disputes: DataFrame, dispute_rounds: DataFrame
    ) -> CountReport:
        """Count the source table's notices, resent copies and unmatched disputes.

        It runs three Spark jobs: call it on the saved source table, disputes
        and rounds.

        Args:
            source_table: The table `build_source_table` returned.
            disputes: The disputes it was built from.
            dispute_rounds: The rounds it was built from.

        Returns:
            The "dispute notifications source report": the original rows,
            exact against the notices arriving by `end_date`; the resent copies,
            against `NOTIFICATION_RESEND_SHARE` of the originals; and three
            information lines: SRC-V.1's volume, since it only holds on the
            spec's window, the notices of each type, and the disputes whose
            reference matches no sale (SRC-T.2).

        The expected rows are the notices the arrival policy keeps, so the
        window rule lives in the policy alone. A copy has its notice's ID, so
        the original rows are the distinct IDs.

        Raises:
            KeyError: If `source_table` lacks a column of `columns` or
                `arrival_ts`, or an input table lacks a column the source reads.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's original rows differ from the
                notices arriving by `end_date`.
        """
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType())
        generator_tables = {"disputes": disputes, "dispute_rounds": dispute_rounds}
        selected_notices = self._select_source_table(generator_tables)
        expected_row_count = self.arrival_policy.assign_arrival(selected_notices).count()
        originals = source_table.groupBy("notification_id").agg(
            F.first("notification_type").alias("notification_type"),
            F.first("dispute_id").alias("dispute_id"),
            F.count(F.lit(1)).alias("row_count"),
        )
        type_counts = {
            row.notification_type: (row.original_count, row.row_count)
            for row in originals.groupBy("notification_type")
            .agg(
                F.count(F.lit(1)).alias("original_count"),
                F.sum("row_count").alias("row_count"),
            )
            .collect()
        }
        original_count = sum(counts[0] for counts in type_counts.values())
        row_count = sum(counts[1] for counts in type_counts.values())
        unmatched_count = (
            disputes.where(F.col("is_unmatched_reference"))
            .join(originals.select("dispute_id").distinct(), "dispute_id", "left_semi")
            .count()
        )
        rows_check = build_exact_count_check("rows", original_count, expected_row_count)
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        resent_check = build_share_count_check(
            "resent duplicates",
            row_count - original_count,
            original_count,
            NOTIFICATION_RESEND_SHARE,
        )
        type_counts_text = ", ".join(
            f"{type_counts.get(notification_type, (0, 0))[0]:,} {notification_type}"
            for notification_type in NOTIFICATION_TYPES
        )
        return CountReport(
            title="dispute notifications source report",
            info_lines=(
                f"rows over the history: {row_count:,} "
                f"(SRC-V.1 about {SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
                f"notices: {type_counts_text}",
                f"disputes whose reference matches no sale: {unmatched_count:,}",
            ),
            count_checks=(rows_check, resent_check),
        )

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Build each round's notices, with the SRC-6.1 columns.

        Args:
            generator_tables: Holds `disputes` and `dispute_rounds`.

        Returns:
            One opened notice per round, and one ruling notice per round won or
            lost, each with its dispute's reference, network and reason code.

        The Spark job stops, naming the dispute, if a round's dispute is not in
        the disputes, or its stage or outcome is not a known one.

        Raises:
            KeyError: If a table lacks a column the source reads.
            TypeError: If one of those columns has another type.
        """
        disputes = generator_tables["disputes"]
        dispute_rounds = generator_tables["dispute_rounds"]
        check_column_types(disputes, _DISPUTE_INPUT_COLUMN_TYPES)
        check_column_types(dispute_rounds, _ROUND_INPUT_COLUMN_TYPES)
        joined_rounds = dispute_rounds.select(*_ROUND_INPUT_COLUMN_TYPES).join(
            disputes.select(
                *_DISPUTE_INPUT_COLUMN_TYPES, F.lit(True).alias(_HAS_DISPUTE_COLUMN)
            ),
            "dispute_id",
            "left",
        )
        # The check is a filter, which Spark keeps even in a count, and the
        # notices read plain columns. Inside `received_ts`, the check was
        # copied into every filter the arrival policy and the traps push down
        # on `arrival_ts`, and the plan grew until the driver ran out of memory.
        rounds = joined_rounds.where(_build_round_check())
        opened_notices = self._select_opened_notices(rounds)
        ruling_notices = self._select_ruling_notices(
            rounds.where(F.col("outcome").isin(*FOUGHT_OUTCOMES))
        )
        return opened_notices.unionByName(ruling_notices)

    def _select_opened_notices(self, rounds: DataFrame) -> DataFrame:
        """Select each round's opened notice.

        Args:
            rounds: The rounds, joined to their disputes and checked.

        Returns:
            One row per round, with the columns of `columns`.
        """
        stage = F.col("stage")
        notification_type = _map_values(stage, OPENED_TYPE_BY_STAGE)
        opened_slot = _map_values(stage, OPENED_SLOT_BY_STAGE)
        is_chargeback = stage == F.lit(FIRST_CHARGEBACK_STAGE)
        cardholder_number = F.lpad(
            self._random_values.draw_integer(
                "dispute_id", "cardholder", *CARDHOLDER_NUMBER_RANGE
            ).cast("string"),
            CARDHOLDER_NUMBER_WIDTH,
            "0",
        )
        return rounds.select(
            self._build_notification_id(opened_slot).alias("notification_id"),
            "dispute_id",
            "acquirer_reference",
            "network",
            notification_type.alias("notification_type"),
            "reason_code",
            F.col("round_amount").alias("amount"),
            "respond_by",
            F.col("opened_ts").alias(RECEIVED_TIME_COLUMN),
            F.when(is_chargeback, F.concat(F.lit("Cardholder "), cardholder_number))
            .cast("string")
            .alias("cardholder_name"),
            F.when(
                is_chargeback,
                F.concat(F.lit("cardholder_"), cardholder_number, F.lit("@example.com")),
            )
            .cast("string")
            .alias("cardholder_email"),
        )

    def _select_ruling_notices(self, fought_rounds: DataFrame) -> DataFrame:
        """Select each fought round's ruling notice.

        Args:
            fought_rounds: The rounds won or lost, joined to their disputes
                and checked.

        Returns:
            One row per round, with the columns of `columns`: `dispute_won` with
            the amount the merchant holds after the round, or `dispute_lost`
            with 0 (the round's `returned_amount`).
        """
        ruling_slot = _map_values(F.col("stage"), OPENED_SLOT_BY_STAGE) + F.lit(
            RULING_SLOT_OFFSET
        )
        notification_type = F.when(
            F.col("outcome") == F.lit(WON_OUTCOME), F.lit(DISPUTE_WON)
        ).otherwise(F.lit(DISPUTE_LOST))
        return fought_rounds.select(
            self._build_notification_id(ruling_slot).alias("notification_id"),
            "dispute_id",
            "acquirer_reference",
            "network",
            notification_type.alias("notification_type"),
            F.lit(None).cast("string").alias("reason_code"),
            F.col("returned_amount").alias("amount"),
            F.lit(None).cast("date").alias("respond_by"),
            F.col("ruling_ts").alias(RECEIVED_TIME_COLUMN),
            F.lit(None).cast("string").alias("cardholder_name"),
            F.lit(None).cast("string").alias("cardholder_email"),
        )

    def _build_notification_id(self, slot: Column) -> Column:
        """Build a notice's ID from its dispute's sequence number and its slot.

        The parent is the dispute's sequence number counted from
        `NOTIFICATION_START_SEQUENCE_NUMBER`, so six slots fit in an ID's code.
        The rounds are already checked, so a round without its dispute or with
        an unknown stage stops the job with the round's message, not the ID's.

        Args:
            slot: Column of the notices' slots, from 0 to 5.

        Returns:
            A `string` column expression, such as `ntf_2H7K9P4Q1M`.
        """
        return self._id_factory.build_slotted_id(
            CodedPrefix.NOTIFICATION,
            F.col(SEQUENCE_NUMBER_COLUMN) - F.lit(NOTIFICATION_START_SEQUENCE_NUMBER),
            slot,
            NOTIFICATION_SLOT_COUNT,
        )


def _map_values(key: Column, values: Mapping[str, str | int]) -> Column:
    """Map a column's values with a dict; a value not in the dict gives null.

    Args:
        key: The column to map, such as `stage`.
        values: The value for each key.

    Returns:
        A column expression of the values' type.
    """
    mapped = F.lit(None)
    for key_value, mapped_value in values.items():
        mapped = F.when(key == F.lit(key_value), F.lit(mapped_value)).otherwise(mapped)
    return mapped


def _build_round_check() -> Column:
    """Build the filter that stops the job on a round that is not valid.

    The rounds are filtered with it before any notice is built, so an invalid
    round stops the job with its message, not with an error of the ID builder.

    Returns:
        A `boolean` column expression, true for a valid round. The job stops,
        naming the dispute, if the round's dispute is not in the disputes, or
        its stage or outcome is not a known one.
    """
    dispute_id = F.coalesce(F.col("dispute_id"), F.lit("null"))
    missing_dispute_message = F.concat(
        F.lit("round of dispute "), dispute_id, F.lit(" has no dispute in disputes")
    )
    stage_message = F.concat(
        F.lit("round of dispute "),
        dispute_id,
        F.lit(" has stage '"),
        F.coalesce(F.col("stage"), F.lit("null")),
        F.lit(f"', not one of {sorted(OPENED_TYPE_BY_STAGE)}"),
    )
    outcome_message = F.concat(
        F.lit("round of dispute "),
        dispute_id,
        F.lit(" has outcome '"),
        F.coalesce(F.col("outcome"), F.lit("null")),
        F.lit(f"', not one of {sorted(KNOWN_OUTCOMES)}"),
    )
    return (
        F.when(
            F.col(_HAS_DISPUTE_COLUMN).isNull(),
            F.raise_error(missing_dispute_message),
        )
        .when(
            ~F.col("stage").isin(*OPENED_TYPE_BY_STAGE) | F.col("stage").isNull(),
            F.raise_error(stage_message),
        )
        .when(
            ~F.col("outcome").isin(*KNOWN_OUTCOMES) | F.col("outcome").isNull(),
            F.raise_error(outcome_message),
        )
        .otherwise(F.lit(True))
    )
