"""The case actions source: one line per step taken on a dispute case (Source 8).

The Disputes Operations case system logs every step of a case: its opening,
the merchant's notification, the evidence arriving and being submitted, or the
dispute being accepted. The business rules keep one row per dispute and round
(`dispute_rounds`, tasks 24 and 25), with one timestamp column per step, null
when the step didn't happen; the files hold one row per step that happened
(SRC-8.1). An expired round's actions stop where it stalled (SRC-8.9), a later
round has no `case_opened` as the case is the same, and an arbitration has
only its submission (SRC-8.8). The files cover each working hour, 8:00 to
20:00 US Eastern on business days, and 1% of them arrive the next morning
(SRC-F.1, SRC-B.5). No data trap uses this source.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from corvella.generator.arrival_policy import LateFilePolicy
from corvella.generator.business_rules.dispute_round_input import join_rounds_to_disputes
from corvella.generator.business_rules.dispute_rounds import (
    DISPUTE_ROUND_COLUMN_TYPES,
    FIRST_CHARGEBACK_STAGE,
)
from corvella.generator.business_rules.disputes import DISPUTE_COLUMN_TYPES
from corvella.generator.business_rules.later_rounds import (
    ARBITRATION_STAGE,
    PRE_ARBITRATION_STAGE,
)
from corvella.generator.core.checks import check_column_type
from corvella.generator.core.columns import map_values
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    build_share_count_check,
    check_count_matches,
)
from corvella.generator.core.identifiers import (
    CHILD_ID_START_SEQUENCE_NUMBER,
    SEQUENCE_NUMBER_COLUMN,
    CodedPrefix,
    IdFactory,
)
from corvella.generator.data_traps import DataQualityTrap
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.writers import ARRIVAL_COLUMN, FileWriter

ACTION_TIME_COLUMN = "action_ts"
"""The file column of each action's time, which sets its hourly file."""

CASE_ACTIONS_COLUMNS = StructType(
    [
        StructField("action_id", StringType()),
        StructField("dispute_id", StringType()),
        StructField("stage", StringType()),
        StructField("action_type", StringType()),
        StructField(ACTION_TIME_COLUMN, TimestampType()),
        StructField("actor", StringType()),
    ]
)
"""The SRC-8.2 columns, in order, with their types."""

CASE_OPENED = "case_opened"
AUTO_ACCEPTED = "auto_accepted"
MERCHANT_NOTIFIED = "merchant_notified"
EVIDENCE_RECEIVED = "evidence_received"
EVIDENCE_SUBMITTED = "evidence_submitted"
MERCHANT_ACCEPTED = "merchant_accepted"

SYSTEM_ACTOR = "system"
"""The actor of the steps the case system takes on its own (SRC-8.3)."""

MERCHANT_ACTOR = "merchant"
"""The actor of the steps the merchant takes (SRC-8.5, SRC-8.7)."""


@dataclass(frozen=True)
class CaseStep:
    """One step of a case: the round column holding its time, and its action.

    Attributes:
        time_column: The `dispute_rounds` column of the step's time, null when
            the step didn't happen.
        action_type: The `action_type` written for it.
        actor: `system` or `merchant`; None when the round's analyst takes it.
        slot_by_stage: The slot of its action ID in each stage that has it
            (decision A1); a stage not listed never has the step.
    """

    time_column: str
    action_type: str
    actor: str | None
    slot_by_stage: Mapping[str, int]


CASE_STEPS = (
    CaseStep("case_opened_ts", CASE_OPENED, SYSTEM_ACTOR, {FIRST_CHARGEBACK_STAGE: 0}),
    CaseStep(
        "auto_accepted_ts", AUTO_ACCEPTED, SYSTEM_ACTOR, {FIRST_CHARGEBACK_STAGE: 1}
    ),
    CaseStep(
        "merchant_notified_ts",
        MERCHANT_NOTIFIED,
        None,
        {FIRST_CHARGEBACK_STAGE: 2, PRE_ARBITRATION_STAGE: 6},
    ),
    CaseStep(
        "evidence_received_ts",
        EVIDENCE_RECEIVED,
        MERCHANT_ACTOR,
        {FIRST_CHARGEBACK_STAGE: 3, PRE_ARBITRATION_STAGE: 7},
    ),
    CaseStep(
        "evidence_submitted_ts",
        EVIDENCE_SUBMITTED,
        None,
        {FIRST_CHARGEBACK_STAGE: 4, PRE_ARBITRATION_STAGE: 8, ARBITRATION_STAGE: 10},
    ),
    CaseStep(
        "merchant_accepted_ts",
        MERCHANT_ACCEPTED,
        MERCHANT_ACTOR,
        {FIRST_CHARGEBACK_STAGE: 5, PRE_ARBITRATION_STAGE: 9},
    ),
)
"""Every step of a case, in the order the report lists their actions."""

ACTION_SLOT_COUNT = 11
"""The actions of one dispute: six first-round steps, four pre-arbitration
steps and the arbitration's submission."""

CASE_ACTION_LATE_FILE_SHARE = 0.01
"""The share of case action files that arrive the next morning (SRC-B.5)."""

SPEC_RUN_VOLUME_ROWS = 40000
"""SRC-V.1's volume of the case actions source on the spec's 24-month run, in rows."""

_DISPUTE_INPUT_COLUMN_TYPES = {
    column_name: DISPUTE_COLUMN_TYPES[column_name]
    for column_name in ("dispute_id", SEQUENCE_NUMBER_COLUMN)
}
"""The disputes table's columns the source reads, with their types."""

_ROUND_INPUT_COLUMN_TYPES = {
    column_name: DISPUTE_ROUND_COLUMN_TYPES[column_name]
    for column_name in (
        "dispute_id",
        "stage",
        "analyst_id",
        *(step.time_column for step in CASE_STEPS),
    )
}
"""The dispute rounds table's columns the source reads, with their types."""

_ACTION_COLUMN = "action"
"""Temporary column: one step of the round, as a struct, before it is unpacked."""

_LOST_ROWS_REASON = "rows were lost or added between the dispute rounds and the files"
"""What a gap between the rounds and the source table means, for the message."""


class CaseActionsSource(SourceGenerator):
    """Writes the case actions files from the rounds and their disputes.

    Example:
        actions_source = factory.create("case_actions")
        source_table = actions_source.build_source_table(
            {"disputes": disputes, "dispute_rounds": dispute_rounds}
        )
        actions_source.summarize_source_table(
            source_table, disputes, dispute_rounds
        ).write_to_log(logger)
    """

    def __init__(
        self,
        arrival_policy: LateFilePolicy,
        traps: Sequence[DataQualityTrap],
        writer: FileWriter,
    ) -> None:
        """Create the source with its delivery parts.

        Args:
            arrival_policy: Adds each row's `arrival_ts`: the working-hour
                files, some late; the report counts them with it.
            traps: The data quality traps, run in order; may be empty.
            writer: Writes the JSON Lines files.
        """
        super().__init__(arrival_policy, traps, writer)
        self._late_file_policy = arrival_policy
        self._id_factory = IdFactory()

    @property
    def source_name(self) -> str:
        """The inbox folder `case_actions`, also the file prefix."""
        return "case_actions"

    @property
    def columns(self) -> StructType:
        """The SRC-8.2 columns, in order, with their types."""
        return CASE_ACTIONS_COLUMNS

    @property
    def order_columns(self) -> tuple[str, ...]:
        """Each action is written once, so its ID orders a file's rows."""
        return ("action_id",)

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the disputes and their rounds."""
        return ("disputes", "dispute_rounds")

    def summarize_source_table(
        self, source_table: DataFrame, disputes: DataFrame, dispute_rounds: DataFrame
    ) -> CountReport:
        """Count the source table's actions and late files.

        It runs three Spark jobs: call it on the saved source table, disputes
        and rounds.

        Args:
            source_table: The table `build_source_table` returned.
            disputes: The disputes it was built from.
            dispute_rounds: The rounds it was built from.

        Returns:
            The "case actions source report": the rows, exact against the
            actions arriving by `end_date`; the late files, against
            `CASE_ACTION_LATE_FILE_SHARE` of the files; and two information
            lines: SRC-V.1's volume, since it only holds on the spec's window,
            and the actions of each type.

        The expected rows are the actions the arrival policy keeps, so the
        window rule lives in the policy alone. The late files are counted by
        `LateFilePolicy.count_files`, among the files arriving by `end_date`.

        Raises:
            KeyError: If `source_table` lacks a column of `columns` or
                `arrival_ts`, or an input table lacks a column the source reads.
            TypeError: If one of those columns has another type.
            ValueError: If the source table's rows differ from the actions
                arriving by `end_date`.
        """
        self._check_column_types(source_table)
        check_column_type(source_table, ARRIVAL_COLUMN, TimestampType())
        generator_tables = {"disputes": disputes, "dispute_rounds": dispute_rounds}
        selected_actions = self._select_source_table(generator_tables)
        expected_row_count = self.arrival_policy.assign_arrival(selected_actions).count()
        file_counts = self._late_file_policy.count_files(source_table, "action_id")
        type_counts = {
            row.action_type: row["count"]
            for row in source_table.groupBy("action_type").count().collect()
        }
        rows_check = build_exact_count_check(
            "rows", file_counts.row_count, expected_row_count
        )
        check_count_matches(rows_check, "source table", _LOST_ROWS_REASON)
        late_files_check = build_share_count_check(
            "late files",
            file_counts.late_file_count,
            file_counts.file_count,
            CASE_ACTION_LATE_FILE_SHARE,
        )
        type_counts_text = ", ".join(
            f"{type_counts.get(step.action_type, 0):,} {step.action_type}"
            for step in CASE_STEPS
        )
        return CountReport(
            title="case actions source report",
            info_lines=(
                f"rows over the history: {file_counts.row_count:,} "
                f"(SRC-V.1 about {SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
                f"actions: {type_counts_text}",
            ),
            count_checks=(rows_check, late_files_check),
        )

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Build one action for each step of a round that happened.

        Args:
            generator_tables: Holds `disputes` and `dispute_rounds`.

        Returns:
            One row per round and step whose time is not null, with the SRC-8.2
            columns.

        The Spark job stops, naming the dispute, if a round's dispute is not in
        the disputes or its stage is not a known one, if a round has a step its
        stage never has, or an analyst's step without an `analyst_id`.

        Raises:
            KeyError: If a table lacks a column the source reads.
            TypeError: If one of those columns has another type.
        """
        rounds = join_rounds_to_disputes(
            generator_tables["dispute_rounds"],
            generator_tables["disputes"],
            _ROUND_INPUT_COLUMN_TYPES,
            _DISPUTE_INPUT_COLUMN_TYPES,
            is_outcome_checked=False,
        )
        round_steps = F.array(*[_build_step_struct(step) for step in CASE_STEPS])
        happened_steps = F.filter(
            round_steps, lambda step: step[ACTION_TIME_COLUMN].isNotNull()
        )
        # As for the round check, the action check is a filter on plain
        # columns, so it isn't copied into the arrival policy's filters.
        actions = rounds.select(
            "dispute_id",
            "stage",
            SEQUENCE_NUMBER_COLUMN,
            F.explode(happened_steps).alias(_ACTION_COLUMN),
        ).where(_build_action_check())
        action = F.col(_ACTION_COLUMN)
        return actions.select(
            self._build_action_id(action["slot"]).alias("action_id"),
            "dispute_id",
            "stage",
            action["action_type"].alias("action_type"),
            action[ACTION_TIME_COLUMN].alias(ACTION_TIME_COLUMN),
            action["actor"].alias("actor"),
        )

    def _build_action_id(self, slot: Column) -> Column:
        """Build an action's ID from its dispute's sequence number and its slot.

        The parent is the dispute's sequence number counted from
        `CHILD_ID_START_SEQUENCE_NUMBER`, so 11 slots fit in an ID's code
        (decision B1).

        Args:
            slot: Column of the actions' slots, from 0 to 10.

        Returns:
            A `string` column expression, such as `act_9D4F7L2S6B`.
        """
        return self._id_factory.build_slotted_id(
            CodedPrefix.CASE_ACTION,
            F.col(SEQUENCE_NUMBER_COLUMN) - F.lit(CHILD_ID_START_SEQUENCE_NUMBER),
            slot,
            ACTION_SLOT_COUNT,
        )


def _build_step_struct(step: CaseStep) -> Column:
    """Build one step of a round as a struct, the action it gives if it happened.

    Args:
        step: The case step.

    Returns:
        A struct column with `action_type`, `action_ts` (null when the step
        didn't happen), `actor` (the round's `analyst_id` for an analyst's
        step) and `slot` (null when the round's stage never has the step).
    """
    actor = F.lit(step.actor) if step.actor is not None else F.col("analyst_id")
    return F.struct(
        F.lit(step.action_type).alias("action_type"),
        F.col(step.time_column).alias(ACTION_TIME_COLUMN),
        actor.alias("actor"),
        map_values(F.col("stage"), step.slot_by_stage).cast("int").alias("slot"),
    )


def _build_action_check() -> Column:
    """Build the filter that stops the job on an action that is not valid.

    Returns:
        A `boolean` column expression, true for a valid action. The job stops,
        naming the dispute, the stage and the action, if the stage never has
        the step, or an analyst's step has no `analyst_id`.
    """
    action = F.col(_ACTION_COLUMN)
    action_text = F.concat(
        F.lit("dispute "),
        F.col("dispute_id"),
        F.lit(" has a "),
        action["action_type"],
        F.lit(" action in stage "),
        F.col("stage"),
    )
    return (
        F.when(
            action["slot"].isNull(),
            F.raise_error(F.concat(action_text, F.lit(", which that stage never has"))),
        )
        .when(
            action["actor"].isNull(),
            F.raise_error(F.concat(action_text, F.lit(" without an analyst_id"))),
        )
        .otherwise(F.lit(True))
    )
