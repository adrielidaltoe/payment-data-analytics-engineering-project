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
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.dispute_rounds import (
    DISPUTE_ROUND_COLUMN_TYPES,
)
from corvella.generator.business_rules.disputes import (
    DISPUTE_BATCH_HOURS,
    DISPUTE_COLUMN_TYPES,
)
from corvella.generator.business_rules.later_rounds import (
    ArbitrationBuilder,
    PreArbitrationBuilder,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.identifiers import ROWS_PER_MONTH
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.dispute_notifications import (
    DisputeNotificationsSource,
)
from corvella.generator.sources.factory import build_dispute_notifications_source
from corvella.generator.writers import ARRIVAL_COLUMN

SRC_6_1_COLUMN_TYPES: dict[str, DataType] = {
    "notification_id": StringType(),
    "dispute_id": StringType(),
    "acquirer_reference": StringType(),
    "network": StringType(),
    "notification_type": StringType(),
    "reason_code": StringType(),
    "amount": DecimalType(18, 2),
    "respond_by": DateType(),
    "received_ts": TimestampType(),
    "cardholder_name": StringType(),
    "cardholder_email": StringType(),
}
"""The columns of a dispute notice, with their types, in the spec's order."""

SAMPLE_FIRST_SEQUENCE_NUMBER = (2026 * 12 + 2) * ROWS_PER_MONTH
"""The sequence number of March 2026's first sale: test disputes are numbered
from it, as real ones are, so their notice IDs use real-size numbers."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""

SAMPLE_DISPUTES = [
    {"dispute_id": "dsp_1", "reason_code": "13.1", "is_unmatched_reference": False},
    {"dispute_id": "dsp_2", "reason_code": "4837", "is_unmatched_reference": True},
    {"dispute_id": "dsp_3", "reason_code": "12.6.1", "is_unmatched_reference": False},
    {"dispute_id": "dsp_4", "reason_code": "13.3", "is_unmatched_reference": False},
    {"dispute_id": "dsp_5", "reason_code": "12.5", "is_unmatched_reference": False},
    {"dispute_id": "dsp_6", "reason_code": "13.2", "is_unmatched_reference": False},
]
"""Six hand-made disputes; dsp_2's reference matches no sale (SRC-T.2)."""

SAMPLE_ROUNDS = [
    # dsp_1: the worked example, through all three rounds.
    {
        "dispute_id": "dsp_1",
        "stage": "first_chargeback",
        "opened": "2026-03-10 16:00",
        "respond_by": "2026-04-09",
        "amount": "640.00",
        "outcome": "won",
        "ruling": "2026-04-27 18:00",
        "returned": "640.00",
    },
    {
        "dispute_id": "dsp_1",
        "stage": "pre_arbitration",
        "opened": "2026-05-15 14:00",
        "respond_by": "2026-06-14",
        "amount": "640.00",
        "outcome": "lost",
        "ruling": "2026-07-10 16:00",
        "returned": "0.00",
    },
    {
        "dispute_id": "dsp_1",
        "stage": "arbitration",
        "opened": "2026-07-20 20:00",
        "respond_by": "2026-08-19",
        "amount": "640.00",
        "outcome": "won",
        "ruling": "2026-09-15 14:00",
        "returned": "640.00",
    },
    {
        "dispute_id": "dsp_2",
        "stage": "first_chargeback",
        "opened": "2026-03-11 14:00",
        "respond_by": "2026-04-10",
        "amount": "100.00",
        "outcome": "lost",
        "ruling": "2026-05-04 16:00",
        "returned": "0.00",
    },
    {
        "dispute_id": "dsp_3",
        "stage": "first_chargeback",
        "opened": "2026-03-12 18:00",
        "respond_by": "2026-04-11",
        "amount": "50.00",
        "outcome": "merchant_accepted",
    },
    {
        "dispute_id": "dsp_4",
        "stage": "first_chargeback",
        "opened": "2026-03-13 20:00",
        "respond_by": "2026-04-12",
        "amount": "80.00",
        "outcome": "expired",
    },
    {
        "dispute_id": "dsp_5",
        "stage": "first_chargeback",
        "opened": "2026-03-16 14:00",
        "respond_by": "2026-04-15",
        "amount": "20.00",
        "outcome": "auto_accepted",
    },
    {
        "dispute_id": "dsp_6",
        "stage": "first_chargeback",
        "opened": "2026-03-17 16:00",
        "respond_by": "2026-04-16",
        "amount": "300.00",
        "outcome": "won",
        "ruling": "2026-04-28 20:00",
        "returned": "300.00",
    },
    {
        "dispute_id": "dsp_6",
        "stage": "pre_arbitration",
        "opened": "2026-05-18 14:00",
        "respond_by": "2026-06-17",
        "amount": "300.00",
        "outcome": "merchant_accepted",
    },
]
"""Hand-made rounds of every stage and outcome."""


def make_disputes(
    make_table: Callable[..., DataFrame],
    disputes: list[dict[str, Any]],
    first_sequence_number: int = SAMPLE_FIRST_SEQUENCE_NUMBER,
) -> DataFrame:
    """Make disputes from dicts; the reference, network and sequence number come
    from the position, and columns no test reads are null.

    Args:
        make_table: The fixture that makes a table from column types and rows.
        disputes: The disputes' own values.
        first_sequence_number: The first dispute's sequence number; the next
            ones follow it.
    """
    rows = [
        {
            **dispute,
            "acquirer_reference": f"2469216606400000000000{position}",
            "network": "visa",
            "sequence_number": first_sequence_number + position - 1,
        }
        for position, dispute in enumerate(disputes, start=1)
    ]
    return make_table(DISPUTE_COLUMN_TYPES, rows)


def make_rounds(
    make_table: Callable[..., DataFrame], rounds: list[dict[str, Any]]
) -> DataFrame:
    """Make dispute rounds from dicts of UTC text times, dates and amounts."""
    rows = []
    for round_values in rounds:
        row: dict[str, Any] = {
            "dispute_id": round_values["dispute_id"],
            "stage": round_values["stage"],
            "opened_ts": parse_utc(round_values["opened"]),
            "respond_by": date.fromisoformat(round_values["respond_by"]),
            "round_amount": Decimal(round_values["amount"]),
            "outcome": round_values["outcome"],
        }
        if "ruling" in round_values:
            row["ruling_ts"] = parse_utc(round_values["ruling"])
            row["returned_amount"] = Decimal(round_values["returned"])
        rows.append(row)
    return make_table(DISPUTE_ROUND_COLUMN_TYPES, rows)


def parse_utc(text: str) -> datetime:
    """Parse a UTC text time such as `2026-03-10 16:00`."""
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def collect_notices(source_table: DataFrame) -> list[dict[str, Any]]:
    """Collect the notices as dicts, times as UTC text, in dispute and time order."""
    rows = (
        source_table.withColumn(
            "received_time", F.date_format("received_ts", UTC_TEXT_FORMAT)
        )
        .withColumn("arrival_time", F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT))
        .drop("received_ts", ARRIVAL_COLUMN)
        .orderBy("dispute_id", "received_time", "notification_id")
        .collect()
    )
    return [row.asDict() for row in rows]


def summarize_notices(notices: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    """Keep each notice's dispute, type, amount, deadline and time."""
    return [
        (
            notice["dispute_id"],
            notice["notification_type"],
            str(notice["amount"]),
            str(notice["respond_by"]) if notice["respond_by"] else None,
            notice["received_time"],
        )
        for notice in notices
    ]


@pytest.fixture(scope="module")
def notifications_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> DisputeNotificationsSource:
    """Return the dispute notifications source, as the factory builds it."""
    return build_dispute_notifications_source(month_scenario, month_calendar)


@pytest.fixture(scope="module")
def sample_tables(make_table: Callable[..., DataFrame]) -> dict[str, DataFrame]:
    """Return the hand-made disputes and rounds, as the source's input tables."""
    return {
        "disputes": make_disputes(make_table, SAMPLE_DISPUTES),
        "dispute_rounds": make_rounds(make_table, SAMPLE_ROUNDS),
    }


@pytest.fixture(scope="module")
def sample_notices(
    notifications_source: DisputeNotificationsSource,
    sample_tables: dict[str, DataFrame],
) -> list[dict[str, Any]]:
    """Return the hand-made rounds' notices, collected."""
    return collect_notices(notifications_source.build_source_table(sample_tables))


@pytest.fixture(scope="module")
def month_rounds(
    month_scenario: GenerationScenario,
    month_calendar: BusinessCalendar,
    month_first_rounds: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Return every round of the hand-made month: the first rounds, and the later
    rounds built from them, saved."""
    pre_arbitrations = save_table(
        PreArbitrationBuilder(month_scenario, month_calendar).build_rounds(
            month_first_rounds
        )
    )
    arbitrations = ArbitrationBuilder(month_scenario, month_calendar).build_rounds(
        pre_arbitrations
    )
    return save_table(
        month_first_rounds.unionByName(pre_arbitrations).unionByName(arbitrations)
    )


@pytest.fixture(scope="module")
def month_source_table(
    notifications_source: DisputeNotificationsSource,
    month_disputes: DataFrame,
    month_rounds: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the hand-made month's dispute notifications source table once, saved."""
    return save_table(
        notifications_source.build_source_table(
            {"disputes": month_disputes, "dispute_rounds": month_rounds}
        )
    )


@pytest.fixture(scope="module")
def many_tables(spark: SparkSession) -> dict[str, DataFrame]:
    """Return 20,000 disputes, each with a won first round: 40,000 notices."""
    dispute_count = 20_000
    disputes = spark.range(1, dispute_count + 1).select(
        F.concat(F.lit("dsp_"), F.col("id")).alias("dispute_id"),
        F.lit(None).cast("string").alias("payment_id"),
        F.lit(None).cast("string").alias("merchant_id"),
        F.concat(F.lit("ref_"), F.col("id")).alias("acquirer_reference"),
        F.lit("visa").alias("network"),
        F.lit(None).cast("decimal(18,2)").alias("captured_amount"),
        F.lit(Decimal("100.00")).cast("decimal(18,2)").alias("dispute_amount"),
        F.lit("fraud").alias("reason_category"),
        F.lit("10.4").alias("reason_code"),
        F.lit(None).cast("timestamp").alias("received_ts"),
        F.lit("sale").alias("origin"),
        F.lit(False).alias("is_unmatched_reference"),
        (F.lit(SAMPLE_FIRST_SEQUENCE_NUMBER) + F.col("id")).alias("sequence_number"),
    )
    rounds = disputes.select(
        "dispute_id",
        F.lit("first_chargeback").alias("stage"),
        F.lit(parse_utc("2026-03-10 16:00")).alias("opened_ts"),
        F.lit(date(2026, 4, 9)).alias("respond_by"),
        F.col("dispute_amount").alias("round_amount"),
        F.lit("won").alias("outcome"),
        F.lit(None).cast("string").alias("stall_step"),
        F.lit(None).cast("string").alias("analyst_id"),
        *[
            F.lit(None).cast("timestamp").alias(column_name)
            for column_name in (
                "case_opened_ts",
                "auto_accepted_ts",
                "merchant_notified_ts",
                "evidence_received_ts",
                "evidence_submitted_ts",
                "merchant_accepted_ts",
            )
        ],
        F.lit(parse_utc("2026-04-27 18:00")).alias("ruling_ts"),
        F.col("dispute_amount").alias("returned_amount"),
    )
    return {"disputes": disputes, "dispute_rounds": rounds}


class TestDisputeNotificationsSource:
    """Tests of DisputeNotificationsSource, with hand-made rounds and the month."""

    def test_build_source_table_spec_columns_in_order(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
    ) -> None:
        """SRC-6.1: the notices have the spec's columns, in order, with their
        types, then arrival_ts."""
        source_table = notifications_source.build_source_table(sample_tables)

        assert source_table.columns == [*SRC_6_1_COLUMN_TYPES, ARRIVAL_COLUMN]
        for column_name, column_type in SRC_6_1_COLUMN_TYPES.items():
            assert source_table.schema[column_name].dataType == column_type

    def test_build_source_table_first_round_notices(
        self, sample_notices: list[dict[str, Any]]
    ) -> None:
        """SRC-6.1, SRC-6.2: a won round gets its chargeback_opened and a
        dispute_won with the amount, a lost one a dispute_lost with 0; accepted,
        auto-accepted and expired rounds get only their chargeback_opened."""
        first_round_notices = [
            notice
            for notice in summarize_notices(sample_notices)
            if notice[0] in {"dsp_2", "dsp_3", "dsp_4", "dsp_5"}
        ]

        assert first_round_notices == [
            ("dsp_2", "chargeback_opened", "100.00", "2026-04-10", "2026-03-11 14:00"),
            ("dsp_2", "dispute_lost", "0.00", None, "2026-05-04 16:00"),
            ("dsp_3", "chargeback_opened", "50.00", "2026-04-11", "2026-03-12 18:00"),
            ("dsp_4", "chargeback_opened", "80.00", "2026-04-12", "2026-03-13 20:00"),
            ("dsp_5", "chargeback_opened", "20.00", "2026-04-15", "2026-03-16 14:00"),
        ]

    def test_build_source_table_later_round_notices(
        self, sample_notices: list[dict[str, Any]]
    ) -> None:
        """SRC-6.11, SRC-6.12, SRC-6.1: each round opens with its stage's notice,
        the round's amount and respond_by; a lost pre-arbitration's ruling has 0,
        a won arbitration's the amount returned, and an accepted pre-arbitration
        has no ruling."""
        later_round_notices = [
            notice
            for notice in summarize_notices(sample_notices)
            if notice[0] in {"dsp_1", "dsp_6"}
        ]

        assert later_round_notices == [
            ("dsp_1", "chargeback_opened", "640.00", "2026-04-09", "2026-03-10 16:00"),
            ("dsp_1", "dispute_won", "640.00", None, "2026-04-27 18:00"),
            (
                "dsp_1",
                "pre_arbitration_opened",
                "640.00",
                "2026-06-14",
                "2026-05-15 14:00",
            ),
            ("dsp_1", "dispute_lost", "0.00", None, "2026-07-10 16:00"),
            ("dsp_1", "arbitration_opened", "640.00", "2026-08-19", "2026-07-20 20:00"),
            ("dsp_1", "dispute_won", "640.00", None, "2026-09-15 14:00"),
            ("dsp_6", "chargeback_opened", "300.00", "2026-04-16", "2026-03-17 16:00"),
            ("dsp_6", "dispute_won", "300.00", None, "2026-04-28 20:00"),
            (
                "dsp_6",
                "pre_arbitration_opened",
                "300.00",
                "2026-06-17",
                "2026-05-18 14:00",
            ),
        ]

    def test_build_source_table_opened_only_columns(
        self, sample_notices: list[dict[str, Any]]
    ) -> None:
        """SRC-6.1: reason_code and respond_by are set on every opened notice, and
        null on every ruling; each notice carries its dispute's reference and
        network."""
        disputes = {dispute["dispute_id"]: dispute for dispute in SAMPLE_DISPUTES}

        for notice in sample_notices:
            is_opened = notice["notification_type"].endswith("_opened")
            expected_code = disputes[notice["dispute_id"]]["reason_code"]
            assert notice["reason_code"] == (expected_code if is_opened else None)
            assert (notice["respond_by"] is not None) == is_opened
            assert notice["network"] == "visa"
            assert notice["acquirer_reference"].startswith("2469216606400000000000")

    def test_build_source_table_cardholder_on_chargeback_opened(
        self, sample_notices: list[dict[str, Any]]
    ) -> None:
        """SRC-6.1, SRC-C.9: only chargeback_opened carries the cardholder's
        name and email, fake, with the same six-digit number."""
        for notice in sample_notices:
            if notice["notification_type"] != "chargeback_opened":
                assert notice["cardholder_name"] is None
                assert notice["cardholder_email"] is None
                continue
            name_match = re.fullmatch(r"Cardholder (\d{6})", notice["cardholder_name"])
            assert name_match is not None
            assert (
                notice["cardholder_email"]
                == f"cardholder_{name_match.group(1)}@example.com"
            )

    def test_build_source_table_notification_ids_unique(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-C.12: every notice of the month has its own ntf_ ID."""
        notification_ids = [
            row.notification_id
            for row in month_source_table.select("notification_id").collect()
        ]

        assert len(notification_ids) > 50
        assert all(
            re.fullmatch(r"ntf_[0-9A-Z]{10}", notification_id)
            for notification_id in notification_ids
        )
        assert len(set(notification_ids)) == len(notification_ids)

    def test_build_source_table_arrives_at_received_time(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-6.5, SRC-F.1: each notice arrives at its received_ts, one of the
        four batches, on a business day."""
        rows = month_source_table.select(
            F.unix_seconds("received_ts").alias("received_seconds"),
            F.unix_seconds(ARRIVAL_COLUMN).alias("arrival_seconds"),
            F.dayofweek("received_ts").alias("weekday"),
        ).collect()
        batch_seconds = {hour * 3600 for hour in DISPUTE_BATCH_HOURS}

        for row in rows:
            assert row.arrival_seconds == row.received_seconds
            assert row.received_seconds % 86400 in batch_seconds
            assert row.weekday not in {1, 7}

    def test_build_source_table_end_date_rows_dropped(
        self,
        make_table: Callable[..., DataFrame],
        notifications_source: DisputeNotificationsSource,
    ) -> None:
        """SRC-C.1: a round opened before end_date and ruled after it has only
        its opened notice."""
        tables = {
            "disputes": make_disputes(make_table, SAMPLE_DISPUTES[:1]),
            "dispute_rounds": make_rounds(
                make_table,
                [
                    {
                        **SAMPLE_ROUNDS[0],
                        "opened": "2026-10-20 16:00",
                        "respond_by": "2026-11-19",
                        "ruling": "2026-12-01 18:00",
                    }
                ],
            ),
        }

        source_table = notifications_source.build_source_table(tables)

        assert summarize_notices(collect_notices(source_table)) == [
            ("dsp_1", "chargeback_opened", "640.00", "2026-11-19", "2026-10-20 16:00")
        ]

    def test_build_source_table_resends_share(
        self,
        notifications_source: DisputeNotificationsSource,
        many_tables: dict[str, DataFrame],
    ) -> None:
        """SRC-T.1: about 0.5% of 40,000 notices are resent with the same ID and
        values, in a later batch."""
        source_table = notifications_source.build_source_table(many_tables)

        copies = (
            source_table.groupBy(*SRC_6_1_COLUMN_TYPES)
            .agg(
                F.count(F.lit(1)).alias("row_count"),
                F.min(ARRIVAL_COLUMN).alias("first_arrival"),
                F.max(ARRIVAL_COLUMN).alias("last_arrival"),
            )
            .where(F.col("row_count") > 1)
            .collect()
        )

        assert source_table.select("notification_id").distinct().count() == 40_000
        assert 140 <= len(copies) <= 260
        assert all(copy.row_count == 2 for copy in copies)
        assert all(copy.last_arrival > copy.first_arrival for copy in copies)

    def test_build_source_table_unmatched_reference_on_every_notice(
        self, sample_notices: list[dict[str, Any]]
    ) -> None:
        """SRC-T.2: every notice of a dispute whose reference matches no sale
        carries the reference the disputes table reports for it."""
        dsp_2_references = {
            notice["acquirer_reference"]
            for notice in sample_notices
            if notice["dispute_id"] == "dsp_2"
        }

        assert dsp_2_references == {"24692166064000000000002"}

    def test_build_source_table_same_inputs_same_table(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
    ) -> None:
        """SRC-C.4: two builds from the same tables, one repartitioned, give the
        same notices."""
        repartitioned_tables = {
            name: table.repartition(3) for name, table in sample_tables.items()
        }

        first = collect_notices(notifications_source.build_source_table(sample_tables))
        second = collect_notices(
            notifications_source.build_source_table(repartitioned_tables)
        )

        assert first == second

    def test_build_source_table_round_without_dispute_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        notifications_source: DisputeNotificationsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, SAMPLE_DISPUTES[1:2]),
            "dispute_rounds": make_rounds(make_table, SAMPLE_ROUNDS[:1]),
        }

        source_table = notifications_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="round of dispute dsp_1 has no dispute in disputes",
        ):
            source_table.collect()

    def test_build_source_table_dispute_before_start_month_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        notifications_source: DisputeNotificationsSource,
    ) -> None:
        """SRC-C.12: a dispute numbered before January 2000 stops the job, as
        its notice IDs would fall outside the codes."""
        before_start = (1999 * 12 + 11) * ROWS_PER_MONTH
        tables = {
            "disputes": make_disputes(make_table, SAMPLE_DISPUTES[:1], before_start),
            "dispute_rounds": make_rounds(make_table, SAMPLE_ROUNDS[:1]),
        }

        source_table = notifications_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="sequence_number for prefix 'ntf' must be from 0 to",
        ):
            source_table.collect()

    def test_build_source_table_unknown_outcome_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        notifications_source: DisputeNotificationsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, SAMPLE_DISPUTES[:1]),
            "dispute_rounds": make_rounds(
                make_table, [{**SAMPLE_ROUNDS[4], "dispute_id": "dsp_1", "outcome": "x"}]
            ),
        }

        source_table = notifications_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="round of dispute dsp_1 has outcome 'x', not one of",
        ):
            source_table.count()

    def test_build_source_table_unknown_stage_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        notifications_source: DisputeNotificationsSource,
    ) -> None:
        tables = {
            "disputes": make_disputes(make_table, SAMPLE_DISPUTES[:1]),
            "dispute_rounds": make_rounds(
                make_table, [{**SAMPLE_ROUNDS[0], "stage": "appeal"}]
            ),
        }

        source_table = notifications_source.build_source_table(tables)

        with pytest.raises(
            SparkRuntimeException,
            match="round of dispute dsp_1 has stage 'appeal', not one of",
        ):
            source_table.collect()

    def test_build_source_table_missing_column_raises_error(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
    ) -> None:
        tables = {
            **sample_tables,
            "dispute_rounds": sample_tables["dispute_rounds"].drop("returned_amount"),
        }

        with pytest.raises(KeyError, match="the table has no returned_amount column"):
            notifications_source.build_source_table(tables)

    def test_write_files_writes_batch_json_files(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.10: each batch is one JSON Lines file named
        after its time, with the spec's columns, the amount as text and missing
        values as null."""
        source_table = notifications_source.build_source_table(sample_tables)

        written_files = notifications_source.write_files(
            source_table, tmp_path, date(2026, 3, 10), date(2026, 3, 11)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "dispute_notifications/arrival_date=2026-03-10/"
            "dispute_notifications_20260310T16.json",
            "dispute_notifications/arrival_date=2026-03-11/"
            "dispute_notifications_20260311T14.json",
        ]
        record = json.loads(written_files[0].read_text(encoding="utf-8"))
        assert list(record) == list(SRC_6_1_COLUMN_TYPES)
        assert record["notification_type"] == "chargeback_opened"
        assert record["amount"] == "640.00"
        assert record["respond_by"] == "2026-04-09"
        assert record["received_ts"] == "2026-03-10T16:00:00Z"

    def test_write_files_ruling_nulls_written(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
        tmp_path: Path,
    ) -> None:
        """SRC-C.10: a ruling's opened-only columns are written as null, not left
        out."""
        source_table = notifications_source.build_source_table(sample_tables)

        written_files = notifications_source.write_files(
            source_table, tmp_path, date(2026, 5, 4), date(2026, 5, 4)
        )

        (written_file,) = written_files
        record = json.loads(written_file.read_text(encoding="utf-8"))
        assert record["notification_type"] == "dispute_lost"
        assert record["reason_code"] is None
        assert record["respond_by"] is None
        assert record["cardholder_name"] is None
        assert record["cardholder_email"] is None

    def test_summarize_source_table_counts(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
    ) -> None:
        """SRC-6.1, SRC-T.1, SRC-T.2: the report counts each notice once, the
        resent copies, the notices of each type and the unmatched disputes."""
        source_table = notifications_source.build_source_table(sample_tables)

        report = notifications_source.summarize_source_table(
            source_table, sample_tables["disputes"], sample_tables["dispute_rounds"]
        )

        assert report.list_lines() == [
            "rows over the history: 14 (SRC-V.1 about 19,000 on the spec's window)",
            "notices: 6 chargeback_opened, 2 pre_arbitration_opened,"
            " 1 arbitration_opened, 3 dispute_won, 2 dispute_lost",
            "disputes whose reference matches no sale: 1",
            "rows: 14 (expected 14) ok",
            "resent duplicates: 0 (expected 0, range 0 to 1) ok",
        ]

    def test_summarize_source_table_lost_rows_raises_error(
        self,
        notifications_source: DisputeNotificationsSource,
        sample_tables: dict[str, DataFrame],
    ) -> None:
        source_table = notifications_source.build_source_table(sample_tables)
        notice_count = source_table.select("notification_id").distinct().count()
        source_table = source_table.where(F.col("notification_type") != "dispute_lost")

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"the source table's rows: {notice_count - 2}, expected {notice_count}; "
                "rows were lost or added between the dispute rounds and the files"
            ),
        ):
            notifications_source.summarize_source_table(
                source_table, sample_tables["disputes"], sample_tables["dispute_rounds"]
            )
