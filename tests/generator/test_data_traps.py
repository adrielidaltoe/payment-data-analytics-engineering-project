from collections.abc import Callable
from datetime import UTC, date, datetime

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.arrival_policy import (
    BusinessDayFiles,
    HourlyFiles,
    NetworkBatchFiles,
    WorkingHourFiles,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.data_traps import DuplicateResend
from corvella.generator.scenario import GenerationScenario

SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's settings: the window ends on 2026-10-31."""

NOTIFICATION_HOURS = [14, 16, 18, 20]
"""Dispute notification batches, in UTC, on business days (SRC-F.1)."""

FIRST_EVENT = datetime(2026, 1, 5, 0, 30, tzinfo=UTC)
"""The time of the first event of the generated tables: a Monday."""

TrapMaker = Callable[[BusinessCalendar], DuplicateResend]
"""Builds one trap from a calendar."""


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


def make_hourly(calendar: BusinessCalendar) -> HourlyFiles:
    """Make the hourly policy of a gateway source, with no late file."""
    return HourlyFiles(SCENARIO, calendar, "gateway_authorizations", "event_ts", 0.0)


def make_notifications(calendar: BusinessCalendar) -> NetworkBatchFiles:
    """Make the dispute notifications' policy: business days only."""
    return NetworkBatchFiles(
        SCENARIO,
        calendar,
        "dispute_notifications",
        "received_ts",
        NOTIFICATION_HOURS,
        is_business_days_only=True,
    )


def make_gateway_trap(
    calendar: BusinessCalendar,
    resend_share: float,
    source_name: str = "gateway_authorizations",
) -> DuplicateResend:
    """Make the duplicate trap of a gateway source."""
    return DuplicateResend(
        scenario=SCENARIO,
        source_name=source_name,
        id_column="authorization_id",
        resend_share=resend_share,
        arrival_policy=make_hourly(calendar),
    )


def make_notification_trap(
    calendar: BusinessCalendar, resend_share: float
) -> DuplicateResend:
    """Make the duplicate trap of the dispute notifications."""
    return DuplicateResend(
        scenario=SCENARIO,
        source_name="dispute_notifications",
        id_column="notification_id",
        resend_share=resend_share,
        arrival_policy=make_notifications(calendar),
    )


def build_authorizations(
    spark: SparkSession,
    calendar: BusinessCalendar,
    event_count: int,
    start: datetime = FIRST_EVENT,
    seconds_apart: int = 60,
) -> DataFrame:
    """Build gateway authorizations, `seconds_apart` apart, with their arrival."""
    events = spark.range(event_count).select(
        F.format_string("auth_%06d", "id").alias("authorization_id"),
        F.timestamp_seconds(
            F.lit(int(start.timestamp())) + F.col("id") * seconds_apart
        ).alias("event_ts"),
        (F.col("id") % 500 + F.lit(0.99)).cast("decimal(18,2)").alias("amount"),
        F.when(F.col("id") % 3 == 0, "declined")
        .otherwise("approved")
        .alias("response_code"),
    )
    return make_hourly(calendar).assign_arrival(events)


def build_notifications(
    spark: SparkSession,
    calendar: BusinessCalendar,
    event_count: int,
    start: datetime = FIRST_EVENT,
    seconds_apart: int = 600,
) -> DataFrame:
    """Build dispute notifications, `seconds_apart` apart, with their arrival."""
    events = spark.range(event_count).select(
        F.format_string("ntf_%06d", "id").alias("notification_id"),
        F.timestamp_seconds(
            F.lit(int(start.timestamp())) + F.col("id") * seconds_apart
        ).alias("received_ts"),
    )
    return make_notifications(calendar).assign_arrival(events)


def select_copies(with_copies: DataFrame, originals: DataFrame) -> DataFrame:
    """Select the rows `with_copies` has on top of `originals`."""
    return with_copies.exceptAll(originals)


def pair_with_originals(
    with_copies: DataFrame, originals: DataFrame, id_column: str
) -> DataFrame:
    """Pair each copy's arrival with its original's: `original_ts`, `copy_ts`."""
    return (
        select_copies(with_copies, originals)
        .select(id_column, F.col("arrival_ts").alias("copy_ts"))
        .join(
            originals.select(id_column, F.col("arrival_ts").alias("original_ts")),
            id_column,
        )
    )


class TestDuplicateResend:
    """Tests of DuplicateResend: events sent twice, in a later file."""

    @pytest.mark.parametrize(
        ("make_trap", "build_events", "event_count", "resend_share"),
        [
            (make_gateway_trap, build_authorizations, 100_000, 0.001),
            (make_notification_trap, build_notifications, 20_000, 0.005),
        ],
        ids=["gateway", "notifications"],
    )
    def test_apply_share_of_copies_is_close_to_resend_share(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_trap: Callable[[BusinessCalendar, float], DuplicateResend],
        build_events: Callable[[SparkSession, BusinessCalendar, int], DataFrame],
        event_count: int,
        resend_share: float,
    ) -> None:
        """SRC-T.1: 0.1% of gateway events and 0.5% of notifications are sent
        twice; 100 copies are expected, 70 to 130 accepted."""
        originals = build_events(spark, calendar, event_count)

        with_copies = make_trap(calendar, resend_share).apply(originals)

        assert 70 <= with_copies.count() - originals.count() <= 130

    def test_apply_copy_is_identical_except_arrival(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1: a copy has the same ID and values as its event."""
        originals = build_authorizations(spark, calendar, 500)

        with_copies = make_gateway_trap(calendar, resend_share=1.0).apply(originals)

        copies = select_copies(with_copies, originals)
        assert copies.count() == 500
        assert copies.drop("arrival_ts").exceptAll(originals.drop("arrival_ts")).isEmpty()
        assert originals.drop("arrival_ts").exceptAll(copies.drop("arrival_ts")).isEmpty()

    def test_apply_copy_lands_in_later_hourly_file(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1: resent 1 to 24 hours after the original arrived, a copy goes
        into a later hourly file: 2 to 25 hours later, at 5 past the hour."""
        originals = build_authorizations(spark, calendar, 1000)

        with_copies = make_gateway_trap(calendar, resend_share=1.0).apply(originals)

        pairs = pair_with_originals(with_copies, originals, "authorization_id")
        rows = pairs.select(
            ((F.unix_seconds("copy_ts") - F.unix_seconds("original_ts")) / 3600).alias(
                "hours_later"
            ),
            F.date_format("copy_ts", "mm:ss").alias("minute_second"),
        ).collect()
        assert len(rows) == 1000
        assert {row.hours_later for row in rows} == set(range(2, 26))
        assert {row.minute_second for row in rows} == {"05:00"}

    def test_apply_copy_lands_in_later_batch(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1, SRC-F.1: a notification's copy arrives in a later batch, at a
        batch hour on a business day."""
        originals = build_notifications(spark, calendar, 2000)

        with_copies = make_notification_trap(calendar, resend_share=1.0).apply(originals)

        pairs = pair_with_originals(with_copies, originals, "notification_id")
        rows = pairs.select(
            (F.col("copy_ts") > F.col("original_ts")).alias("is_later"),
            F.hour("copy_ts").alias("hour"),
            F.date_format("copy_ts", "mm:ss").alias("minute_second"),
            F.dayofweek("copy_ts").alias("weekday"),
        ).collect()
        assert len(rows) == 2000
        assert all(row.is_later for row in rows)
        assert {row.hour for row in rows} <= set(NOTIFICATION_HOURS)
        assert {row.minute_second for row in rows} == {"00:00"}
        # Spark's dayofweek: 1 is Sunday, 7 is Saturday.
        assert {row.weekday for row in rows} <= {2, 3, 4, 5, 6}

    def test_apply_copy_of_friday_last_batch_lands_on_monday(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1, SRC-F.1: resent 1 to 24 hours after Friday's 20:00 batch, a
        notification's copy waits for Monday's first batch, 14:00."""
        friday_evening = datetime(2026, 8, 14, 19, 0, tzinfo=UTC)
        originals = build_notifications(
            spark, calendar, 50, start=friday_evening, seconds_apart=60
        )

        with_copies = make_notification_trap(calendar, resend_share=1.0).apply(originals)

        copies = select_copies(with_copies, originals)
        copy_arrivals = copies.select(
            F.date_format("arrival_ts", "yyyy-MM-dd HH:mm:ss")
        ).distinct()
        assert [row[0] for row in copy_arrivals.collect()] == ["2026-08-17 14:00:00"]

    def test_apply_keeps_every_original_row(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1: the trap only adds rows; every original is still there."""
        originals = build_authorizations(spark, calendar, 1000)

        with_copies = make_gateway_trap(calendar, resend_share=0.5).apply(originals)

        assert originals.exceptAll(with_copies).isEmpty()
        assert with_copies.columns == originals.columns

    def test_apply_zero_share_adds_no_copy(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1: with a share of 0, no event is sent twice."""
        originals = build_authorizations(spark, calendar, 1000)

        with_copies = make_gateway_trap(calendar, resend_share=0.0).apply(originals)

        assert with_copies.count() == 1000

    def test_apply_drops_copies_arriving_after_end_date(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.1: an event arriving at 23:05 on end_date keeps its original,
        but its copy would arrive after end_date, so it is dropped."""
        last_hour = datetime(2026, 10, 31, 22, 30, tzinfo=UTC)
        originals = build_authorizations(spark, calendar, 1, start=last_hour)

        with_copies = make_gateway_trap(calendar, resend_share=1.0).apply(originals)

        arrivals = with_copies.select(F.date_format("arrival_ts", "yyyy-MM-dd HH:mm"))
        assert [row[0] for row in arrivals.collect()] == ["2026-10-31 23:05"]

    def test_apply_same_rows_same_copies_whatever_the_partitioning(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.4: the same events give the same copies in 1 or 8 partitions."""
        originals = build_authorizations(spark, calendar, 10_000)
        trap = make_gateway_trap(calendar, resend_share=0.5)

        def collect_rows(partition_count: int) -> list[tuple[str, int]]:
            with_copies = trap.apply(originals.repartition(partition_count))
            return [
                (row.authorization_id, row.arrival)
                for row in with_copies.select(
                    "authorization_id", F.unix_seconds("arrival_ts").alias("arrival")
                )
                .orderBy("authorization_id", "arrival")
                .collect()
            ]

        assert collect_rows(1) == collect_rows(8)

    def test_apply_sources_copy_different_events(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.1: two sources with the same IDs don't copy the same events."""
        originals = build_authorizations(spark, calendar, 1000)

        def collect_copied_ids(source_name: str) -> set[str]:
            trap = make_gateway_trap(calendar, 0.5, source_name=source_name)
            copies = select_copies(trap.apply(originals), originals)
            return {row.authorization_id for row in copies.collect()}

        assert collect_copied_ids("gateway_authorizations") != collect_copied_ids(
            "gateway_captures"
        )

    @pytest.mark.parametrize(
        ("make_trap", "expected_error", "expected_message"),
        [
            (
                lambda calendar: make_gateway_trap(calendar, -0.1),
                ValueError,
                "resend_share must be from 0 to 1, got -0.1",
            ),
            (
                lambda calendar: make_gateway_trap(calendar, 1.5),
                ValueError,
                "resend_share must be from 0 to 1, got 1.5",
            ),
            (
                lambda calendar: make_gateway_trap(calendar, float("nan")),
                ValueError,
                "resend_share must be from 0 to 1, got nan",
            ),
            (
                lambda calendar: make_gateway_trap(calendar, "0.5"),  # type: ignore[arg-type]
                TypeError,
                "resend_share must be a number, got '0.5'",
            ),
            (
                lambda calendar: make_gateway_trap(calendar, True),
                TypeError,
                "resend_share must be a number, got True",
            ),
            (
                lambda calendar: make_gateway_trap(
                    calendar, 0.001, source_name="Gateway Auth"
                ),
                ValueError,
                "source_name must be lowercase letters, digits and _, got 'Gateway Auth'",
            ),
            (
                lambda calendar: DuplicateResend(
                    SCENARIO,
                    "settlement_files",
                    "settlement_id",
                    0.001,
                    BusinessDayFiles(
                        SCENARIO, calendar, "settlement_files", "settlement_date", 0, 10
                    ),
                ),
                TypeError,
                "DuplicateResend needs an arrival policy that reads a timestamp, "
                "got BusinessDayFiles",
            ),
            (
                lambda calendar: DuplicateResend(
                    SCENARIO,
                    "case_actions",
                    "action_id",
                    0.001,
                    WorkingHourFiles(
                        SCENARIO, calendar, "case_actions", "action_ts", 0.0
                    ),
                ),
                TypeError,
                "DuplicateResend can't use WorkingHourFiles: a resend outside "
                "working hours has no file",
            ),
        ],
        ids=[
            "share_negative",
            "share_above_1",
            "share_nan",
            "share_text",
            "share_bool",
            "source_name_not_lowercase",
            "policy_reads_a_date",
            "policy_with_working_hours",
        ],
    )
    def test_init_invalid_settings_raise_error(
        self,
        calendar: BusinessCalendar,
        make_trap: TrapMaker,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        with pytest.raises(expected_error, match=f"{expected_message}$"):
            make_trap(calendar)

    @pytest.mark.parametrize(
        ("schema", "expected_error", "expected_message"),
        [
            (
                "event_ts timestamp, arrival_ts timestamp",
                KeyError,
                r"the table has no authorization_id column; "
                r"its columns are \['event_ts', 'arrival_ts'\]",
            ),
            (
                "authorization_id string, event_ts timestamp",
                KeyError,
                r"the table has no arrival_ts column; "
                r"its columns are \['authorization_id', 'event_ts'\]",
            ),
            (
                "authorization_id bigint, arrival_ts timestamp",
                TypeError,
                "authorization_id must be a string, got bigint",
            ),
            (
                "authorization_id string, arrival_ts date",
                TypeError,
                "arrival_ts must be a timestamp, got date",
            ),
        ],
        ids=["no_id", "no_arrival", "id_not_string", "arrival_not_timestamp"],
    )
    def test_apply_invalid_table_raises_error(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        schema: str,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        table = spark.createDataFrame([], schema)

        with pytest.raises(expected_error, match=expected_message):
            make_gateway_trap(calendar, 0.001).apply(table)

    def test_apply_null_id_stops_the_job(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        arrival = datetime(2026, 8, 14, 16, 5, tzinfo=UTC)
        table = spark.createDataFrame(
            [(None, arrival)], "authorization_id string, arrival_ts timestamp"
        )

        with pytest.raises(
            SparkRuntimeException,
            match="key column authorization_id is null for salt "
            "'gateway_authorizations_duplicate'",
        ):
            make_gateway_trap(calendar, 0.001).apply(table).collect()

    def test_apply_null_arrival_of_a_copied_event_stops_the_job(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        table = spark.createDataFrame(
            [("auth_A", None)], "authorization_id string, arrival_ts timestamp"
        )

        with pytest.raises(
            SparkRuntimeException,
            match="arrival_ts is null for a row of gateway_authorizations",
        ):
            make_gateway_trap(calendar, 1.0).apply(table).collect()

    def test_apply_session_time_zone_not_utc_raises_error(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        table = build_authorizations(spark, calendar, 1)
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        try:
            with pytest.raises(
                ValueError,
                match="the Spark session time zone must be UTC, got 'America/Sao_Paulo'",
            ):
                make_gateway_trap(calendar, 0.001).apply(table)
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
