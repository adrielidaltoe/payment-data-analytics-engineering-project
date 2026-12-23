import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame
from pyspark.sql.types import DataType, StringType, TimestampType

from corvella.generator.business_rules.dispute_rounds import DISPUTE_ROUND_COLUMN_TYPES
from corvella.generator.business_rules.disputes import DISPUTE_COLUMN_TYPES
from corvella.generator.business_rules.later_rounds import (
    ArbitrationBuilder,
    PreArbitrationBuilder,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.identifiers import ROWS_PER_MONTH
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.case_actions import CaseActionsSource
from corvella.generator.sources.factory import build_case_actions_source
from corvella.generator.writers import ARRIVAL_COLUMN

SRC_8_2_COLUMN_TYPES: dict[str, DataType] = {
    "action_id": StringType(),
    "dispute_id": StringType(),
    "stage": StringType(),
    "action_type": StringType(),
    "action_ts": TimestampType(),
    "actor": StringType(),
}
"""The columns of a case action, with their types, in the spec's order."""

SAMPLE_FIRST_SEQUENCE_NUMBER = (2026 * 12 + 3) * ROWS_PER_MONTH
"""The sequence number of April 2026's first sale: test disputes are numbered
from it, as real ones are, so their action IDs use real-size numbers."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""

SAMPLE_ROUNDS: list[dict[str, Any]] = [
    # dsp_1: won first round, lost pre-arbitration, arbitration.
    {
        "dispute_id": "dsp_1",
        "stage": "first_chargeback",
        "analyst_id": "ops_004",
        "steps": {
            "case_opened_ts": "2026-04-09 16:41",
            "merchant_notified_ts": "2026-04-10 13:15",
            "evidence_received_ts": "2026-04-24 19:02",
            "evidence_submitted_ts": "2026-04-28 15:30",
        },
    },
    {
        "dispute_id": "dsp_1",
        "stage": "pre_arbitration",
        "analyst_id": "ops_004",
        "steps": {
            "merchant_notified_ts": "2026-06-01 14:10",
            "evidence_received_ts": "2026-06-10 18:20",
            "evidence_submitted_ts": "2026-06-12 13:00",
        },
    },
    {
        "dispute_id": "dsp_1",
        "stage": "arbitration",
        "analyst_id": "ops_004",
        "steps": {"evidence_submitted_ts": "2026-07-23 15:45"},
    },
    # dsp_2: lost first round.
    {
        "dispute_id": "dsp_2",
        "stage": "first_chargeback",
        "analyst_id": "ops_007",
        "steps": {
            "case_opened_ts": "2026-04-13 14:30",
            "merchant_notified_ts": "2026-04-14 13:00",
            "evidence_received_ts": "2026-04-20 17:00",
            "evidence_submitted_ts": "2026-04-22 16:00",
        },
    },
    # dsp_3: the merchant accepts.
    {
        "dispute_id": "dsp_3",
        "stage": "first_chargeback",
        "analyst_id": "ops_002",
        "steps": {
            "case_opened_ts": "2026-04-15 18:20",
            "merchant_notified_ts": "2026-04-16 12:30",
            "merchant_accepted_ts": "2026-04-21 19:45",
        },
    },
    # dsp_4 to dsp_6: expired, never notified, no evidence, late evidence.
    {
        "dispute_id": "dsp_4",
        "stage": "first_chargeback",
        "analyst_id": "ops_011",
        "steps": {"case_opened_ts": "2026-04-16 14:10"},
    },
    {
        "dispute_id": "dsp_5",
        "stage": "first_chargeback",
        "analyst_id": "ops_011",
        "steps": {
            "case_opened_ts": "2026-04-17 16:05",
            "merchant_notified_ts": "2026-04-20 13:40",
        },
    },
    {
        "dispute_id": "dsp_6",
        "stage": "first_chargeback",
        "analyst_id": "ops_003",
        "steps": {
            "case_opened_ts": "2026-04-20 18:00",
            "merchant_notified_ts": "2026-04-21 12:15",
            "evidence_received_ts": "2026-05-19 15:00",
        },
    },
    # dsp_7: under $25, auto-accepted, no analyst.
    {
        "dispute_id": "dsp_7",
        "stage": "first_chargeback",
        "analyst_id": None,
        "steps": {
            "case_opened_ts": "2026-04-22 20:37",
            "auto_accepted_ts": "2026-04-22 20:37",
        },
    },
    # dsp_8: won first round, the merchant accepts the pre-arbitration.
    {
        "dispute_id": "dsp_8",
        "stage": "first_chargeback",
        "analyst_id": "ops_005",
        "steps": {
            "case_opened_ts": "2026-04-23 14:00",
            "merchant_notified_ts": "2026-04-24 13:00",
            "evidence_received_ts": "2026-05-05 16:00",
            "evidence_submitted_ts": "2026-05-07 15:00",
        },
    },
    {
        "dispute_id": "dsp_8",
        "stage": "pre_arbitration",
        "analyst_id": "ops_005",
        "steps": {
            "merchant_notified_ts": "2026-06-15 14:00",
            "merchant_accepted_ts": "2026-06-22 17:30",
        },
    },
]
"""Hand-made rounds of every stage and outcome, with each step that happened,
in UTC during working hours (EDT, so 12:00 to 24:00 UTC)."""

SAMPLE_DISPUTE_IDS = [f"dsp_{number}" for number in range(1, 9)]
"""The disputes of the hand-made rounds."""


def make_disputes(
    make_table: Callable[..., DataFrame],
    dispute_ids: list[str],
    first_sequence_number: int = SAMPLE_FIRST_SEQUENCE_NUMBER,
) -> DataFrame:
    """Make disputes with the given IDs; the sequence number comes from the
    position, and columns no test reads are null.

    Args:
        make_table: The fixture that makes a table from column types and rows.
        dispute_ids: The disputes' IDs.
        first_sequence_number: The first dispute's sequence number; the next
            ones follow it.
    """
    rows = [
        {"dispute_id": dispute_id, "sequence_number": first_sequence_number + position}
        for position, dispute_id in enumerate(dispute_ids)
    ]
    return make_table(DISPUTE_COLUMN_TYPES, rows)


def make_rounds(
    make_table: Callable[..., DataFrame], rounds: list[dict[str, Any]]
) -> DataFrame:
    """Make dispute rounds from dicts of the round and its step times, in UTC text."""
    rows = [
        {
            "dispute_id": round_values["dispute_id"],
            "stage": round_values["stage"],
            "analyst_id": round_values["analyst_id"],
            **{
                time_column: parse_utc(time_text)
                for time_column, time_text in round_values["steps"].items()
            },
        }
        for round_values in rounds
    ]
    return make_table(DISPUTE_ROUND_COLUMN_TYPES, rows)


def parse_utc(text: str) -> datetime:
    """Parse a UTC text time such as `2026-04-09 16:41`."""
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def collect_actions(source_table: DataFrame) -> list[tuple[str, str, str, str, str]]:
    """Collect each action's dispute, stage, type, UTC time and actor, in dispute
    and time order."""
    rows = (
        source_table.select(
            "dispute_id",
            "stage",
            "action_type",
            F.date_format("action_ts", UTC_TEXT_FORMAT).alias("action_time"),
            "actor",
        )
        .orderBy("dispute_id", "action_time", "action_type")
        .collect()
    )
    return [tuple(row) for row in rows]


@pytest.fixture(scope="module")
def actions_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> CaseActionsSource:
    """Return the case actions source, as the factory builds it."""
    return build_case_actions_source(month_scenario, month_calendar)


@pytest.fixture(scope="module")
def sample_tables(make_table: Callable[..., DataFrame]) -> dict[str, DataFrame]:
    """Return the hand-made disputes and rounds, as the source's input tables."""
    return {
        "disputes": make_disputes(make_table, SAMPLE_DISPUTE_IDS),
        "dispute_rounds": make_rounds(make_table, SAMPLE_ROUNDS),
    }


@pytest.fixture(scope="module")
def sample_actions(
    actions_source: CaseActionsSource, sample_tables: dict[str, DataFrame]
) -> list[tuple[str, str, str, str, str]]:
    """Return the hand-made rounds' actions, collected."""
    return collect_actions(actions_source.build_source_table(sample_tables))


@pytest.fixture(scope="module")
def month_source_table(
    actions_source: CaseActionsSource,
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_disputes: DataFrame,
    month_first_rounds: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the hand-made month's case actions source table once, saved, from
    its first rounds and the later rounds built from them."""
    pre_arbitrations = save_table(
        PreArbitrationBuilder(month_scenario, month_calendar).build_rounds(
            month_first_rounds
        )
    )
    arbitrations = ArbitrationBuilder(month_scenario, month_calendar).build_rounds(
        pre_arbitrations
    )
    month_rounds = save_table(
        month_first_rounds.unionByName(pre_arbitrations).unionByName(arbitrations)
    )
    return save_table(
        actions_source.build_source_table(
            {"disputes": month_disputes, "dispute_rounds": month_rounds}
        )
    )


@pytest.fixture(scope="module")
def many_tables(make_table: Callable[..., DataFrame]) -> dict[str, DataFrame]:
    """Return 4,500 auto-accepted disputes, each opened in its own working hour
    (14:30 to 22:30 UTC, in working hours in summer and winter), on 500
    weekdays from 2024-11-04: 4,500 files of two actions each."""
    opened_times: list[datetime] = []
    on_date = date(2024, 11, 4)
    while len(opened_times) < 4_500:
        if on_date.weekday() < 5:
            opened_times.extend(
                datetime(on_date.year, on_date.month, on_date.day, hour, 30, tzinfo=UTC)
                for hour in range(14, 23)
            )
        on_date += timedelta(days=1)
    dispute_ids = [f"dsp_{index}" for index in range(len(opened_times))]
    rounds = make_table(
        DISPUTE_ROUND_COLUMN_TYPES,
        [
            {
                "dispute_id": dispute_id,
                "stage": "first_chargeback",
                "case_opened_ts": opened_time,
                "auto_accepted_ts": opened_time,
            }
            for dispute_id, opened_time in zip(dispute_ids, opened_times, strict=True)
        ],
    )
    return {"disputes": make_disputes(make_table, dispute_ids), "dispute_rounds": rounds}


class TestCaseActionsSource:
    """Tests of CaseActionsSource, with hand-made rounds and the month."""

    def test_build_source_table_spec_columns_in_order(
        self, actions_source: CaseActionsSource, sample_tables: dict[str, DataFrame]
    ) -> None:
        """SRC-8.2: the actions have the spec's columns, in order, with their
        types, then arrival_ts, and no column is null."""
        source_table = actions_source.build_source_table(sample_tables)

        assert source_table.columns == [*SRC_8_2_COLUMN_TYPES, ARRIVAL_COLUMN]
        for column_name, column_type in SRC_8_2_COLUMN_TYPES.items():
            assert source_table.schema[column_name].dataType == column_type
            assert source_table.where(F.col(column_name).isNull()).count() == 0

    def test_build_source_table_first_round_actions(
        self, sample_actions: list[tuple[str, str, str, str, str]]
    ) -> None:
        """SRC-8.1, SRC-8.3, SRC-8.4, SRC-8.5, SRC-8.6, SRC-8.7, SRC-6.2: a
        fought round has four actions, an accepted one its opening, notification
        and acceptance, and an auto-accepted one its opening and auto_accepted
        at the same time, by the system, and nothing else."""
        first_round_actions = [
            action
            for action in sample_actions
            if action[0] in {"dsp_2", "dsp_3", "dsp_7"}
        ]

        assert first_round_actions == [
            ("dsp_2", "first_chargeback", "case_opened", "2026-04-13 14:30", "system"),
            (
                "dsp_2",
                "first_chargeback",
                "merchant_notified",
                "2026-04-14 13:00",
                "ops_007",
            ),
            (
                "dsp_2",
                "first_chargeback",
                "evidence_received",
                "2026-04-20 17:00",
                "merchant",
            ),
            (
                "dsp_2",
                "first_chargeback",
                "evidence_submitted",
                "2026-04-22 16:00",
                "ops_007",
            ),
            ("dsp_3", "first_chargeback", "case_opened", "2026-04-15 18:20", "system"),
            (
                "dsp_3",
                "first_chargeback",
                "merchant_notified",
                "2026-04-16 12:30",
                "ops_002",
            ),
            (
                "dsp_3",
                "first_chargeback",
                "merchant_accepted",
                "2026-04-21 19:45",
                "merchant",
            ),
            ("dsp_7", "first_chargeback", "auto_accepted", "2026-04-22 20:37", "system"),
            ("dsp_7", "first_chargeback", "case_opened", "2026-04-22 20:37", "system"),
        ]

    def test_build_source_table_expired_actions_stop_at_stall(
        self, sample_actions: list[tuple[str, str, str, str, str]]
    ) -> None:
        """SRC-8.9, SRC-6.2: an expired case's actions stop where it stalled:
        never notified, no evidence, or evidence too late, never submitted."""
        expired_actions = [
            (action[0], action[2])
            for action in sample_actions
            if action[0] in {"dsp_4", "dsp_5", "dsp_6"}
        ]

        assert expired_actions == [
            ("dsp_4", "case_opened"),
            ("dsp_5", "case_opened"),
            ("dsp_5", "merchant_notified"),
            ("dsp_6", "case_opened"),
            ("dsp_6", "merchant_notified"),
            ("dsp_6", "evidence_received"),
        ]

    def test_build_source_table_later_round_actions(
        self, sample_actions: list[tuple[str, str, str, str, str]]
    ) -> None:
        """SRC-8.8, SRC-8.11, SRC-8.1: a later round's actions belong to the same
        case, with no case_opened, its stage and the first round's analyst; an
        arbitration has a single evidence_submitted."""
        later_round_actions = [
            action
            for action in sample_actions
            if action[0] in {"dsp_1", "dsp_8"} and action[1] != "first_chargeback"
        ]

        assert later_round_actions == [
            (
                "dsp_1",
                "pre_arbitration",
                "merchant_notified",
                "2026-06-01 14:10",
                "ops_004",
            ),
            (
                "dsp_1",
                "pre_arbitration",
                "evidence_received",
                "2026-06-10 18:20",
                "merchant",
            ),
            (
                "dsp_1",
                "pre_arbitration",
                "evidence_submitted",
                "2026-06-12 13:00",
                "ops_004",
            ),
            ("dsp_1", "arbitration", "evidence_submitted", "2026-07-23 15:45", "ops_004"),
            (
                "dsp_8",
                "pre_arbitration",
                "merchant_notified",
                "2026-06-15 14:00",
                "ops_005",
            ),
            (
                "dsp_8",
                "pre_arbitration",
                "merchant_accepted",
                "2026-06-22 17:30",
                "merchant",
            ),
        ]

    def test_build_source_table_actors(
        self, sample_actions: list[tuple[str, str, str, str, str]]
    ) -> None:
        """SRC-8.2: the system opens and auto-accepts, the merchant sends evidence
        and accepts, and an analyst notifies and submits."""
        actors_by_type: dict[str, set[str]] = {}
        for _, _, action_type, _, actor in sample_actions:
            actors_by_type.setdefault(action_type, set()).add(
                "analyst" if re.fullmatch(r"ops_\d{3}", actor) else actor
            )

        assert actors_by_type == {
            "case_opened": {"system"},
            "auto_accepted": {"system"},
            "merchant_notified": {"analyst"},
            "evidence_received": {"merchant"},
            "evidence_submitted": {"analyst"},
            "merchant_accepted": {"merchant"},
        }

    def test_build_source_table_action_ids_unique(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-C.12: every action of the month has its own act_ ID."""
        action_ids = [
            row.action_id for row in month_source_table.select("action_id").collect()
        ]

        assert len(action_ids) > 100
        assert all(
            re.fullmatch(r"act_[0-9A-Z]{10}", action_id) for action_id in action_ids
        )
        assert len(set(action_ids)) == len(action_ids)

    def test_build_source_table_working_hour_files(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-8.10, SRC-F.1: every action of the month is in working hours and
        arrives 5 minutes after its hour, or at 9:05 US Eastern when its file
        is late."""
        eastern_action = F.from_utc_timestamp("action_ts", "America/New_York")
        eastern_arrival = F.from_utc_timestamp(ARRIVAL_COLUMN, "America/New_York")
        on_time_arrival = F.date_trunc("hour", "action_ts") + F.expr(
            "INTERVAL 65 MINUTES"
        )
        rows = month_source_table.select(
            F.hour(eastern_action).alias("action_hour"),
            F.dayofweek(eastern_action).alias("action_weekday"),
            (F.col(ARRIVAL_COLUMN) == on_time_arrival).alias("is_on_time"),
            F.date_format(eastern_arrival, "HH:mm").alias("arrival_time"),
        ).collect()

        assert all(8 <= row.action_hour < 20 for row in rows)
        assert all(row.action_weekday not in {1, 7} for row in rows)
        assert all(row.is_on_time or row.arrival_time == "09:05" for row in rows)

    def test_build_source_table_action_outside_working_hours_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        actions_source: CaseActionsSource,
    ) -> None:
        """SRC-8.10: an action on a Saturday has no file, so the job stops."""
        tables = {
            "disputes": make_disputes(make_table, ["dsp_4"]),
            "dispute_rounds": make_rounds(
                make_table,
                [{**SAMPLE_ROUNDS[5], "steps": {"case_opened_ts": "2026-04-18 15:00"}}],
            ),
        }

        source_table = actions_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="action_ts 2026-04-18 15:00:00 is outside working hours",
        ):
            source_table.collect()

    def test_build_source_table_end_date_rows_dropped(
        self,
        make_table: Callable[..., DataFrame],
        actions_source: CaseActionsSource,
    ) -> None:
        """SRC-C.1: a case opened before end_date keeps its actions up to it;
        those after it are not in the table."""
        tables = {
            "disputes": make_disputes(make_table, ["dsp_5"]),
            "dispute_rounds": make_rounds(
                make_table,
                [
                    {
                        **SAMPLE_ROUNDS[6],
                        "steps": {
                            "case_opened_ts": "2026-10-30 16:05",
                            "merchant_notified_ts": "2026-11-02 14:40",
                        },
                    }
                ],
            ),
        }

        source_table = actions_source.build_source_table(tables)

        assert collect_actions(source_table) == [
            ("dsp_5", "first_chargeback", "case_opened", "2026-10-30 16:05", "system")
        ]

    def test_build_source_table_late_files_share(
        self, actions_source: CaseActionsSource, many_tables: dict[str, DataFrame]
    ) -> None:
        """SRC-B.5: about 1% of 4,500 working-hour files arrive the next morning,
        with every action of the file."""
        source_table = actions_source.build_source_table(many_tables)

        files = (
            source_table.groupBy(F.date_trunc("hour", "action_ts").alias("file_hour"))
            .agg(
                F.count_distinct(ARRIVAL_COLUMN).alias("arrival_count"),
                F.min(ARRIVAL_COLUMN).alias(ARRIVAL_COLUMN),
            )
            .withColumn(
                "is_late",
                F.col(ARRIVAL_COLUMN)
                != F.col("file_hour") + F.expr("INTERVAL 65 MINUTES"),
            )
            .collect()
        )

        assert len(files) == 4_500
        assert all(file.arrival_count == 1 for file in files)
        assert 25 <= sum(file.is_late for file in files) <= 70

    def test_build_source_table_same_inputs_same_table(
        self, actions_source: CaseActionsSource, sample_tables: dict[str, DataFrame]
    ) -> None:
        """SRC-C.4: two builds from the same tables, one repartitioned, give the
        same actions, with the same IDs."""
        repartitioned_tables = {
            name: table.repartition(3) for name, table in sample_tables.items()
        }

        first_build = actions_source.build_source_table(sample_tables)
        second_build = actions_source.build_source_table(repartitioned_tables)

        assert sorted(first_build.collect()) == sorted(second_build.collect())

    def test_build_source_table_round_without_dispute_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        actions_source: CaseActionsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, ["dsp_2"]),
            "dispute_rounds": make_rounds(make_table, SAMPLE_ROUNDS[:1]),
        }

        source_table = actions_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="round of dispute dsp_1 has no dispute in disputes",
        ):
            source_table.collect()

    def test_build_source_table_unknown_stage_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        actions_source: CaseActionsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, ["dsp_4"]),
            "dispute_rounds": make_rounds(
                make_table, [{**SAMPLE_ROUNDS[5], "stage": "final_appeal"}]
            ),
        }

        source_table = actions_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="round of dispute dsp_4 has stage 'final_appeal', not one of",
        ):
            source_table.collect()

    def test_build_source_table_step_not_in_stage_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        actions_source: CaseActionsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, ["dsp_1"]),
            "dispute_rounds": make_rounds(
                make_table,
                [
                    {
                        **SAMPLE_ROUNDS[1],
                        "steps": {"case_opened_ts": "2026-06-01 14:10"},
                    }
                ],
            ),
        }

        source_table = actions_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match=(
                "dispute dsp_1 has a case_opened action in stage pre_arbitration, "
                "which that stage never has"
            ),
        ):
            source_table.collect()

    def test_build_source_table_analyst_action_without_analyst_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        actions_source: CaseActionsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, ["dsp_5"]),
            "dispute_rounds": make_rounds(
                make_table, [{**SAMPLE_ROUNDS[6], "analyst_id": None}]
            ),
        }

        source_table = actions_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match=(
                "dispute dsp_5 has a merchant_notified action in stage "
                "first_chargeback without an analyst_id"
            ),
        ):
            source_table.collect()

    def test_build_source_table_missing_column_raises_error(
        self, actions_source: CaseActionsSource, sample_tables: dict[str, DataFrame]
    ) -> None:
        tables = {
            **sample_tables,
            "dispute_rounds": sample_tables["dispute_rounds"].drop("analyst_id"),
        }

        with pytest.raises(KeyError, match="the table has no analyst_id column"):
            actions_source.build_source_table(tables)

    def test_write_files_writes_working_hour_json_files(
        self,
        actions_source: CaseActionsSource,
        sample_tables: dict[str, DataFrame],
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.10: each working hour is one JSON Lines file
        named after its UTC arrival hour, with the spec's columns."""
        source_table = actions_source.build_source_table(sample_tables)

        written_files = actions_source.write_files(
            source_table, tmp_path, date(2026, 4, 9), date(2026, 4, 10)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "case_actions/arrival_date=2026-04-09/case_actions_20260409T17.json",
            "case_actions/arrival_date=2026-04-10/case_actions_20260410T14.json",
        ]
        record = json.loads(written_files[0].read_text(encoding="utf-8"))
        assert list(record) == list(SRC_8_2_COLUMN_TYPES)
        assert record["dispute_id"] == "dsp_1"
        assert record["action_type"] == "case_opened"
        assert record["action_ts"] == "2026-04-09T16:41:00Z"
        assert record["actor"] == "system"

    def test_summarize_source_table_counts(
        self, actions_source: CaseActionsSource, sample_tables: dict[str, DataFrame]
    ) -> None:
        """SRC-8.1, SRC-B.5: the report counts the actions, of each type, and the
        late files."""
        source_table = actions_source.build_source_table(sample_tables)

        report = actions_source.summarize_source_table(
            source_table, sample_tables["disputes"], sample_tables["dispute_rounds"]
        )

        assert report.list_lines() == [
            "rows over the history: 29 (SRC-V.1 about 40,000 on the spec's window)",
            "actions: 8 case_opened, 1 auto_accepted, 8 merchant_notified,"
            " 5 evidence_received, 5 evidence_submitted, 2 merchant_accepted",
            "rows: 29 (expected 29) ok",
            "late files: 0 (expected 0, range 0 to 2) ok",
        ]

    def test_summarize_source_table_lost_rows_raises_error(
        self, actions_source: CaseActionsSource, sample_tables: dict[str, DataFrame]
    ) -> None:
        source_table = actions_source.build_source_table(sample_tables)
        source_table = source_table.where(F.col("action_type") != "merchant_accepted")

        with pytest.raises(
            ValueError,
            match=re.escape(
                "the source table's rows: 27, expected 29; "
                "rows were lost or added between the dispute rounds and the files"
            ),
        ):
            actions_source.summarize_source_table(
                source_table, sample_tables["disputes"], sample_tables["dispute_rounds"]
            )
