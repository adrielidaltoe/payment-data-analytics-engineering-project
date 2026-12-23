from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import Column, DataFrame, SparkSession

from corvella.generator.arrival_policy import (
    ArrivalPolicy,
    BusinessDayFiles,
    FileCounts,
    HourlyFiles,
    NetworkBatchFiles,
    NextDayFiles,
    WorkingHourFiles,
    keep_arrivals_in_window,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

EASTERN = ZoneInfo("America/New_York")

NOTIFICATION_HOURS = [14, 16, 18, 20]
"""Dispute notification batches, in UTC, on business days (SRC-F.1)."""

ALERT_HOURS = [2, 8, 14, 20]
"""Early alert batches, in UTC, every day (SRC-F.1)."""

SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's settings: the window ends on 2026-10-31."""

PolicyMaker = Callable[[BusinessCalendar], ArrivalPolicy]
"""Builds one policy from a calendar."""


def build_utc(
    year: int, month: int, day: int, hour: int, minute: int = 0, second: int = 0
) -> datetime:
    """Build a UTC-aware datetime: PySpark reads naive ones in the local time zone."""
    return datetime(year, month, day, hour, minute, second, tzinfo=UTC)


def build_eastern(
    year: int, month: int, day: int, hour: int, minute: int = 0, second: int = 0
) -> datetime:
    """Build the UTC datetime of a US Eastern wall-clock time."""
    eastern = datetime(year, month, day, hour, minute, second, tzinfo=EASTERN)
    return eastern.astimezone(UTC)


def format_utc(timestamp: Column) -> Column:
    """Write a timestamp as UTC text, so the check doesn't go through Python datetimes."""
    return F.date_format(timestamp, "yyyy-MM-dd HH:mm:ss")


def build_table(
    spark: SparkSession, values: list[datetime | date | None], column: str, kind: str
) -> DataFrame:
    """Build a table with a `row_id` (r000, r001, …) and one time column."""
    rows = [(f"r{index:03d}", value) for index, value in enumerate(values)]
    return spark.createDataFrame(rows, f"row_id string, {column} {kind}")


def read_arrivals(table: DataFrame) -> list[str]:
    """Read the arrival times as UTC text, in `row_id` order."""
    return [
        row[0]
        for row in table.orderBy("row_id").select(format_utc("arrival_ts")).collect()
    ]


def build_hourly_events(
    spark: SparkSession, hour_count: int, start: datetime
) -> DataFrame:
    """Build one event per hour, 30 minutes into it, from `start`."""
    start_seconds = int(start.timestamp())
    return spark.range(hour_count).select(
        F.col("id").alias("row_id"),
        F.timestamp_seconds(F.lit(start_seconds) + F.col("id") * 3600 + 1800).alias(
            "event_ts"
        ),
    )


def count_late_rows(with_arrival: DataFrame, on_time_arrival: Column) -> int:
    """Count the rows whose arrival is not their on-time arrival."""
    return with_arrival.where(F.col("arrival_ts") != on_time_arrival).count()


def get_hourly_on_time(event_ts: Column) -> Column:
    """The on-time arrival of an hourly file: the start of the hour + 1 h 05 min."""
    return F.timestamp_seconds(F.unix_seconds(F.date_trunc("hour", event_ts)) + 3900)


def list_weekdays(first_day: date, day_count: int) -> list[date]:
    """List `day_count` weekdays from `first_day`."""
    weekdays: list[date] = []
    on_date = first_day
    while len(weekdays) < day_count:
        if on_date.weekday() < 5:
            weekdays.append(on_date)
        on_date += timedelta(days=1)
    return weekdays


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


def make_hourly(
    calendar: BusinessCalendar,
    late_share: float = 0.0,
    source_name: str = "gateway_authorizations",
) -> HourlyFiles:
    """Make the hourly policy of a gateway source."""
    return HourlyFiles(
        scenario=SCENARIO,
        calendar=calendar,
        source_name=source_name,
        time_column="event_ts",
        late_share=late_share,
    )


def make_working_hours(
    calendar: BusinessCalendar, late_share: float = 0.0
) -> WorkingHourFiles:
    """Make the case actions' policy."""
    return WorkingHourFiles(
        scenario=SCENARIO,
        calendar=calendar,
        source_name="case_actions",
        time_column="action_ts",
        late_share=late_share,
    )


def make_business_day(
    calendar: BusinessCalendar, late_share: float = 0.0
) -> BusinessDayFiles:
    """Make the settlement files' policy, at 10:00 UTC."""
    return BusinessDayFiles(
        scenario=SCENARIO,
        calendar=calendar,
        source_name="settlement_files",
        time_column="settlement_date",
        late_share=late_share,
        arrival_hour=10,
    )


def make_notifications(calendar: BusinessCalendar) -> NetworkBatchFiles:
    """Make the dispute notifications' policy: business days only."""
    return NetworkBatchFiles(
        scenario=SCENARIO,
        calendar=calendar,
        source_name="dispute_notifications",
        time_column="received_ts",
        batch_hours=NOTIFICATION_HOURS,
        is_business_days_only=True,
    )


def make_alerts(calendar: BusinessCalendar) -> NetworkBatchFiles:
    """Make the early alerts' policy: every day."""
    return NetworkBatchFiles(
        scenario=SCENARIO,
        calendar=calendar,
        source_name="early_alerts",
        time_column="alert_ts",
        batch_hours=ALERT_HOURS,
        is_business_days_only=False,
    )


def make_next_day(calendar: BusinessCalendar) -> NextDayFiles:
    """Make the merchants' policy, at 05:00 UTC the next day."""
    return NextDayFiles(
        scenario=SCENARIO,
        calendar=calendar,
        source_name="merchants",
        time_column="extract_date",
        arrival_hour=5,
    )


class TestHourlyFiles:
    """Tests of HourlyFiles: the gateway sources' hourly files."""

    def test_assign_arrival_on_time_is_five_minutes_after_the_hour(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: a file arrives 5 minutes after the hour it covers."""
        events = build_table(
            spark,
            [
                build_utc(2026, 8, 14, 15, 32, 7),
                build_utc(2026, 8, 14, 15, 59, 59),
                build_utc(2026, 8, 14, 16, 0, 0),
                build_utc(2026, 8, 14, 23, 30, 0),
            ],
            "event_ts",
            "timestamp",
        )

        with_arrival = make_hourly(calendar).assign_arrival(events)

        assert read_arrivals(with_arrival) == [
            "2026-08-14 16:05:00",
            "2026-08-14 16:05:00",
            "2026-08-14 17:05:00",
            "2026-08-15 00:05:00",
        ]

    def test_assign_arrival_late_share_of_files_is_close_to_late_share(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5: about 0.5% of hourly files arrive 1 to 48 hours late."""
        events = build_hourly_events(spark, 20_000, build_utc(2024, 1, 1, 0))
        with_arrival = make_hourly(calendar, late_share=0.005).assign_arrival(events)
        late_hours = (
            F.unix_seconds("arrival_ts")
            - F.unix_seconds(get_hourly_on_time(F.col("event_ts")))
        ) / 3600
        late_rows = with_arrival.where(late_hours != 0).select(late_hours.alias("hours"))

        late_count = late_rows.count()
        shortest, longest = late_rows.agg(F.min("hours"), F.max("hours")).first() or ()

        assert 60 <= late_count <= 140
        assert shortest >= 1
        assert longest <= 48
        assert late_rows.where(F.col("hours") != F.floor("hours")).count() == 0

    def test_assign_arrival_rows_of_one_file_are_late_together(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5: lateness is drawn per file, so a file's rows arrive together."""
        hours = build_hourly_events(spark, 200, build_utc(2026, 1, 1, 0))
        events = hours.crossJoin(spark.range(10).withColumnRenamed("id", "copy"))

        with_arrival = make_hourly(calendar, late_share=0.5).assign_arrival(events)
        arrivals_per_hour = with_arrival.groupBy("event_ts").agg(
            F.countDistinct("arrival_ts").alias("arrival_count")
        )

        assert arrivals_per_hour.where(F.col("arrival_count") != 1).count() == 0
        assert (
            0
            < count_late_rows(with_arrival, get_hourly_on_time(F.col("event_ts")))
            < 2000
        )

    def test_assign_arrival_sources_have_different_late_files(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5: each source draws its own late files."""
        events = build_hourly_events(spark, 2000, build_utc(2026, 1, 1, 0))
        on_time = get_hourly_on_time(F.col("event_ts"))

        def list_late_hours(source_name: str) -> set[int]:
            policy = make_hourly(calendar, late_share=0.5, source_name=source_name)
            with_arrival = policy.assign_arrival(events)
            late_rows = with_arrival.where(F.col("arrival_ts") != on_time)
            return {row.row_id for row in late_rows.select("row_id").collect()}

        assert list_late_hours("gateway_captures") != list_late_hours("gateway_voids")

    def test_assign_arrival_zero_late_share_gives_no_late_file(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5: with a late share of 0, every file is on time."""
        events = build_hourly_events(spark, 2000, build_utc(2026, 1, 1, 0))

        with_arrival = make_hourly(calendar, late_share=0.0).assign_arrival(events)

        assert count_late_rows(with_arrival, get_hourly_on_time(F.col("event_ts"))) == 0


class TestWorkingHourFiles:
    """Tests of WorkingHourFiles: the case actions' files in working hours."""

    def test_assign_arrival_in_working_hours(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: 5 minutes after the hour, in summer and winter time."""
        actions = build_table(
            spark,
            [
                build_eastern(2026, 8, 11, 8, 0),
                build_eastern(2026, 8, 11, 13, 40),
                build_eastern(2026, 8, 11, 19, 59, 59),
                build_eastern(2026, 1, 13, 8, 0),
                build_eastern(2026, 1, 13, 19, 59, 59),
            ],
            "action_ts",
            "timestamp",
        )

        with_arrival = make_working_hours(calendar).assign_arrival(actions)

        assert read_arrivals(with_arrival) == [
            "2026-08-11 13:05:00",  # 9:05 EDT
            "2026-08-11 18:05:00",  # 14:05 EDT
            "2026-08-12 00:05:00",  # 20:05 EDT
            "2026-01-13 14:05:00",  # 9:05 EST
            "2026-01-14 01:05:00",  # 20:05 EST
        ]

    def test_assign_arrival_late_file_arrives_next_business_morning(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5, SRC-C.6: a late file comes with the next business day's 9:05 file."""
        actions = build_table(
            spark,
            [
                build_eastern(2026, 8, 11, 13, 40),  # Tuesday
                build_eastern(2026, 8, 14, 13, 40),  # Friday
                build_eastern(2026, 1, 16, 13, 40),  # Friday, winter time
            ],
            "action_ts",
            "timestamp",
        )

        with_arrival = make_working_hours(calendar, late_share=1.0).assign_arrival(
            actions
        )

        assert read_arrivals(with_arrival) == [
            "2026-08-12 13:05:00",  # Wednesday 9:05 EDT
            "2026-08-17 13:05:00",  # Monday 9:05 EDT
            "2026-01-19 14:05:00",  # Monday 9:05 EST
        ]

    def test_assign_arrival_late_share_of_files_is_close_to_late_share(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5: about 1% of case action files arrive the next morning."""
        action_times = [
            build_eastern(on_date.year, on_date.month, on_date.day, hour, 30)
            for on_date in list_weekdays(date(2025, 1, 6), 250)
            for hour in range(8, 20)
        ]
        actions = build_table(spark, list(action_times), "action_ts", "timestamp")

        with_arrival = make_working_hours(calendar, late_share=0.01).assign_arrival(
            actions
        )

        late_count = count_late_rows(with_arrival, get_hourly_on_time(F.col("action_ts")))
        assert 15 <= late_count <= 45

    @pytest.mark.parametrize(
        ("action_ts", "shown_time"),
        [
            (build_eastern(2026, 8, 11, 7, 59, 59), "2026-08-11 11:59:59"),
            (build_eastern(2026, 8, 11, 20, 0), "2026-08-12 00:00:00"),
            (build_eastern(2026, 8, 15, 12, 0), "2026-08-15 16:00:00"),  # Saturday
        ],
        ids=["before_8", "at_20", "saturday"],
    )
    def test_assign_arrival_outside_working_hours_stops_the_job(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        action_ts: datetime,
        shown_time: str,
    ) -> None:
        actions = build_table(spark, [action_ts], "action_ts", "timestamp")

        with pytest.raises(
            SparkRuntimeException,
            match=f"action_ts {shown_time} is outside working hours",
        ):
            make_working_hours(calendar).assign_arrival(actions).collect()


class TestBusinessDayFiles:
    """Tests of BusinessDayFiles: the settlement files."""

    def test_assign_arrival_on_time_at_arrival_hour(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: a settlement file arrives at 10:00 UTC on its date."""
        settlement = build_table(
            spark, [date(2026, 8, 17), date(2026, 8, 14)], "settlement_date", "date"
        )

        with_arrival = make_business_day(calendar).assign_arrival(settlement)

        assert read_arrivals(with_arrival) == [
            "2026-08-17 10:00:00",
            "2026-08-14 10:00:00",
        ]

    def test_assign_arrival_late_file_arrives_next_business_day(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.4, SRC-B.5, SRC-C.6: a late file arrives one business day later."""
        settlement = build_table(
            spark, [date(2026, 8, 13), date(2026, 8, 14)], "settlement_date", "date"
        )

        with_arrival = make_business_day(calendar, late_share=1.0).assign_arrival(
            settlement
        )

        assert read_arrivals(with_arrival) == [
            "2026-08-14 10:00:00",  # Thursday's file on Friday
            "2026-08-17 10:00:00",  # Friday's file on Monday
        ]

    def test_assign_arrival_late_share_of_files_is_close_to_late_share(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-T.4, SRC-B.5: about 2% of settlement files arrive late."""
        settlement = build_table(
            spark, list(list_weekdays(date(2006, 1, 2), 5000)), "settlement_date", "date"
        )

        with_arrival = make_business_day(calendar, late_share=0.02).assign_arrival(
            settlement
        )

        late_count = count_late_rows(
            with_arrival,
            F.timestamp_seconds(F.unix_date("settlement_date") * 86400 + 36000),
        )
        assert 70 <= late_count <= 130

    def test_assign_arrival_weekend_date_stops_the_job(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        settlement = build_table(spark, [date(2026, 8, 15)], "settlement_date", "date")

        with pytest.raises(
            SparkRuntimeException,
            match="settlement_date 2026-08-15 is not a business day for settlement_files",
        ):
            make_business_day(calendar).assign_arrival(settlement).collect()


class TestNetworkBatchFiles:
    """Tests of NetworkBatchFiles: dispute notifications and early alerts."""

    @pytest.mark.parametrize(
        ("make_policy", "timestamp", "expected_batch"),
        [
            (make_notifications, build_utc(2026, 8, 13, 13, 59), "2026-08-13 14:00:00"),
            (make_notifications, build_utc(2026, 8, 13, 14, 0), "2026-08-13 14:00:00"),
            (make_notifications, build_utc(2026, 8, 13, 16, 30), "2026-08-13 18:00:00"),
            (make_notifications, build_utc(2026, 8, 13, 20, 1), "2026-08-14 14:00:00"),
            (make_notifications, build_utc(2026, 8, 14, 21, 0), "2026-08-17 14:00:00"),
            (make_notifications, build_utc(2026, 8, 15, 10, 0), "2026-08-17 14:00:00"),
            (make_alerts, build_utc(2026, 8, 15, 20, 1), "2026-08-16 02:00:00"),
            (make_alerts, build_utc(2026, 8, 16, 3, 0), "2026-08-16 08:00:00"),
        ],
        ids=[
            "before_first",
            "at_batch",
            "between_batches",
            "after_last_thursday",
            "friday_evening",
            "saturday",
            "alerts_saturday_evening",
            "alerts_sunday",
        ],
    )
    def test_get_batch_time_is_next_batch_at_or_after(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_policy: Callable[[BusinessCalendar], NetworkBatchFiles],
        timestamp: datetime,
        expected_batch: str,
    ) -> None:
        """SRC-F.1, SRC-C.6: notifications on business days, alerts every day."""
        table = build_table(spark, [timestamp], "event_ts", "timestamp")
        batch_time = make_policy(calendar).get_batch_time(F.col("event_ts"))

        assert table.select(format_utc(batch_time)).first() == (expected_batch,)

    @pytest.mark.parametrize(
        "make_policy",
        [make_notifications, make_alerts],
        ids=["business_days", "every_day"],
    )
    def test_get_batch_time_null_gives_null(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_policy: Callable[[BusinessCalendar], NetworkBatchFiles],
    ) -> None:
        table = build_table(spark, [None], "event_ts", "timestamp")
        batch_time = make_policy(calendar).get_batch_time(F.col("event_ts"))

        assert table.select(batch_time).first() == (None,)

    def test_get_batch_time_date_after_2038_does_not_overflow(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: seconds since 1970 past 2^31 are computed as 64-bit numbers."""
        table = build_table(
            spark, [build_utc(2040, 1, 3, 13, 0)], "event_ts", "timestamp"
        )
        batch_time = make_notifications(calendar).get_batch_time(F.col("event_ts"))

        assert table.select(format_utc(batch_time)).first() == ("2040-01-03 14:00:00",)

    def test_get_batch_time_batch_hours_in_any_order(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: the batch hours may be given in any order."""
        policy = NetworkBatchFiles(
            scenario=SCENARIO,
            calendar=calendar,
            source_name="early_alerts",
            time_column="alert_ts",
            batch_hours=[20, 2, 14, 8],
            is_business_days_only=False,
        )
        table = build_table(
            spark, [build_utc(2026, 8, 16, 3, 0)], "event_ts", "timestamp"
        )

        batch_time = policy.get_batch_time(F.col("event_ts"))

        assert table.select(format_utc(batch_time)).first() == ("2026-08-16 08:00:00",)

    def test_assign_arrival_batch_time_column_keeps_its_time(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: a notice whose received_ts is a batch time arrives then."""
        notifications = build_table(
            spark, [build_utc(2026, 8, 13, 16, 0)], "received_ts", "timestamp"
        )

        with_arrival = make_notifications(calendar).assign_arrival(notifications)

        assert read_arrivals(with_arrival) == ["2026-08-13 16:00:00"]


class TestNextDayFiles:
    """Tests of NextDayFiles: merchants and merchant balances."""

    def test_assign_arrival_next_day_at_arrival_hour(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1, SRC-C.1: the next day at 05:00 UTC; the last day's file is dropped."""
        merchants = build_table(
            spark, [date(2026, 8, 14), date(2026, 10, 31)], "extract_date", "date"
        )

        with_arrival = make_next_day(calendar).assign_arrival(merchants)

        assert read_arrivals(with_arrival) == ["2026-08-15 05:00:00"]


END_OF_WINDOW_CASES: list[
    tuple[PolicyMaker, str, str, datetime | date, datetime | date]
] = [
    (
        make_hourly,
        "event_ts",
        "timestamp",
        build_utc(2026, 10, 31, 22, 10),  # arrives 23:05 on end_date
        build_utc(2026, 10, 31, 23, 10),  # arrives 00:05 the next day
    ),
    (
        lambda calendar: make_working_hours(calendar, late_share=1.0),
        "action_ts",
        "timestamp",
        build_eastern(2026, 10, 29, 13, 40),  # Thursday, late to Friday
        build_eastern(2026, 10, 30, 13, 40),  # Friday, late to Monday
    ),
    (
        lambda calendar: make_business_day(calendar, late_share=1.0),
        "settlement_date",
        "date",
        date(2026, 10, 29),  # Thursday, late to Friday
        date(2026, 10, 30),  # Friday, late to Monday
    ),
    (
        make_alerts,
        "alert_ts",
        "timestamp",
        build_utc(2026, 10, 31, 19, 0),  # the 20:00 batch
        build_utc(2026, 10, 31, 20, 1),  # the next day's 02:00 batch
    ),
    (
        make_next_day,
        "extract_date",
        "date",
        date(2026, 10, 30),  # arrives on end_date
        date(2026, 10, 31),  # arrives the next day
    ),
]
"""Per policy: its time column, its type, a row arriving on end_date and one after."""


class TestLateFilePolicy:
    """Tests of LateFilePolicy: counting a source table's files."""

    def test_count_files_counts_copies_and_late_files(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-B.5: a resent copy is a row but not an original, and a file whose
        rows arrived after its on-time arrival is late."""
        source_table = spark.createDataFrame(
            [
                ("cap_a", build_utc(2026, 8, 14, 15, 32), build_utc(2026, 8, 14, 16, 5)),
                ("cap_a", build_utc(2026, 8, 14, 15, 32), build_utc(2026, 8, 14, 18, 5)),
                ("cap_c", build_utc(2026, 8, 14, 15, 40), build_utc(2026, 8, 14, 16, 5)),
                ("cap_b", build_utc(2026, 8, 14, 17, 10), build_utc(2026, 8, 15, 10, 5)),
            ],
            "capture_id string, event_ts timestamp, arrival_ts timestamp",
        )

        file_counts = make_hourly(calendar).count_files(source_table, "capture_id")

        assert file_counts == FileCounts(
            row_count=4, original_count=3, file_count=2, late_file_count=1
        )

    def test_count_files_empty_table_counts_zero(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        source_table = spark.createDataFrame(
            [], "capture_id string, event_ts timestamp, arrival_ts timestamp"
        )

        file_counts = make_hourly(calendar).count_files(source_table, "capture_id")

        assert file_counts == FileCounts(0, 0, 0, 0)

    @pytest.mark.parametrize(
        ("schema", "error", "message"),
        [
            (
                "event_ts timestamp, arrival_ts timestamp",
                KeyError,
                "the table has no capture_id column",
            ),
            (
                "capture_id string, event_ts timestamp",
                KeyError,
                "the table has no arrival_ts column",
            ),
            (
                "capture_id bigint, event_ts timestamp, arrival_ts timestamp",
                TypeError,
                "capture_id",
            ),
        ],
    )
    def test_count_files_invalid_table_raises_error(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        schema: str,
        error: type[Exception],
        message: str,
    ) -> None:
        source_table = spark.createDataFrame([], schema)

        with pytest.raises(error, match=message):
            make_hourly(calendar).count_files(source_table, "capture_id")


class TestArrivalPolicy:
    """Tests of ArrivalPolicy: the steps every policy shares."""

    @pytest.mark.parametrize(
        ("make_policy", "column", "kind", "kept_value", "dropped_value"),
        END_OF_WINDOW_CASES,
        ids=["hourly", "working_hours", "business_day", "batch", "next_day"],
    )
    def test_assign_arrival_drops_rows_arriving_after_end_date(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_policy: PolicyMaker,
        column: str,
        kind: str,
        kept_value: datetime | date,
        dropped_value: datetime | date,
    ) -> None:
        """SRC-C.1: nothing arrives after end_date, late files included."""
        table = build_table(spark, [kept_value, dropped_value], column, kind)

        with_arrival = make_policy(calendar).assign_arrival(table)

        assert [row.row_id for row in with_arrival.collect()] == ["r000"]

    def test_assign_arrival_same_rows_same_arrival_whatever_the_partitioning(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.4: the same rows get the same arrival times in 1 or 8 partitions."""
        events = build_hourly_events(spark, 1000, build_utc(2026, 1, 1, 0))
        policy = make_hourly(calendar, late_share=0.5)

        def collect_arrivals(partition_count: int) -> list[tuple[int, str]]:
            with_arrival = policy.assign_arrival(events.repartition(partition_count))
            return [
                (row.row_id, row.arrival)
                for row in with_arrival.select(
                    "row_id", format_utc("arrival_ts").alias("arrival")
                )
                .orderBy("row_id")
                .collect()
            ]

        assert collect_arrivals(1) == collect_arrivals(8)

    def test_assign_arrival_empty_table_returns_empty_table(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        events = build_table(spark, [], "event_ts", "timestamp")

        with_arrival = make_hourly(calendar).assign_arrival(events)

        assert with_arrival.columns == ["row_id", "event_ts", "arrival_ts"]
        assert with_arrival.count() == 0

    @pytest.mark.parametrize(
        ("make_policy", "timestamp", "expected_file_time"),
        [
            (make_hourly, build_utc(2026, 8, 14, 23, 5), "2026-08-15 00:05:00"),
            (make_notifications, build_utc(2026, 8, 14, 23, 0), "2026-08-17 14:00:00"),
        ],
        ids=["hourly", "batch"],
    )
    def test_get_file_time_is_arrival_of_the_file_holding_the_time(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_policy: PolicyMaker,
        timestamp: datetime,
        expected_file_time: str,
    ) -> None:
        """SRC-F.1: an hourly file arrives at 5 past the next hour; a Friday 23:00
        notification waits for Monday's first batch."""
        table = build_table(spark, [timestamp], "event_ts", "timestamp")

        file_time = make_policy(calendar).get_file_time(F.col("event_ts"))

        assert table.select(format_utc(file_time)).first()[0] == expected_file_time

    @pytest.mark.parametrize(
        ("make_policy", "schema", "expected_error", "expected_message"),
        [
            (
                make_hourly,
                "row_id string, authorized_ts timestamp",
                KeyError,
                r"the table has no event_ts column; its columns are "
                r"\['row_id', 'authorized_ts'\]",
            ),
            (
                make_hourly,
                "row_id string, event_ts date",
                TypeError,
                "event_ts must be a timestamp, got date",
            ),
            (
                make_business_day,
                "row_id string, settlement_date timestamp",
                TypeError,
                "settlement_date must be a date, got timestamp",
            ),
            (
                make_hourly,
                "row_id string, event_ts timestamp, arrival_ts timestamp",
                ValueError,
                "the table already has an arrival_ts column",
            ),
            (
                make_hourly,
                "row_id string, event_ts timestamp, arrival_policy_on_time_ts timestamp",
                ValueError,
                "the table already has an arrival_policy_on_time_ts column",
            ),
        ],
        ids=[
            "missing_column",
            "date_for_timestamp",
            "timestamp_for_date",
            "has_arrival",
            "has_on_time_column",
        ],
    )
    def test_assign_arrival_invalid_table_raises_error(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_policy: PolicyMaker,
        schema: str,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        table = spark.createDataFrame([], schema)

        with pytest.raises(expected_error, match=expected_message):
            make_policy(calendar).assign_arrival(table)

    @pytest.mark.parametrize(
        ("make_policy", "column", "kind", "expected_message"),
        [
            (
                make_hourly,
                "event_ts",
                "timestamp",
                "event_ts is null for a row of gateway_authorizations",
            ),
            (
                make_business_day,
                "settlement_date",
                "date",
                "settlement_date is null for a row of settlement_files",
            ),
        ],
        ids=["timestamp", "date"],
    )
    def test_assign_arrival_null_time_stops_the_job(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        make_policy: PolicyMaker,
        column: str,
        kind: str,
        expected_message: str,
    ) -> None:
        table = build_table(spark, [None], column, kind)

        with pytest.raises(SparkRuntimeException, match=expected_message):
            make_policy(calendar).assign_arrival(table).collect()

    def test_assign_arrival_session_time_zone_not_utc_raises_error(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        events = build_table(spark, [build_utc(2026, 8, 14, 15)], "event_ts", "timestamp")
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        try:
            with pytest.raises(
                ValueError,
                match="the Spark session time zone must be UTC, got 'America/Sao_Paulo'",
            ):
                make_hourly(calendar).assign_arrival(events)
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")

    @pytest.mark.parametrize(
        ("make_policy", "expected_error", "expected_message"),
        [
            (
                lambda calendar: make_hourly(calendar, late_share=1.5),
                ValueError,
                "late_share must be from 0 to 1, got 1.5",
            ),
            (
                lambda calendar: make_hourly(calendar, source_name=""),
                ValueError,
                "source_name must be lowercase letters, digits and _, got ''",
            ),
            (
                lambda calendar: make_hourly(calendar, source_name="Gateway Auth"),
                ValueError,
                "source_name must be lowercase letters, digits and _, got 'Gateway Auth'",
            ),
            (
                lambda calendar: NextDayFiles(SCENARIO, calendar, "merchants", "d", 24),
                ValueError,
                "arrival_hour must be from 0 to 23, got 24",
            ),
            (
                lambda calendar: NextDayFiles(SCENARIO, calendar, "merchants", "d", 1.5),  # type: ignore[arg-type]
                TypeError,
                "arrival_hour must hold whole numbers, got 1.5",
            ),
            (
                lambda calendar: BusinessDayFiles(
                    SCENARIO, calendar, "settlement_files", "d", 0.0, -1
                ),
                ValueError,
                "arrival_hour must be from 0 to 23, got -1",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "early_alerts", "d", [], False
                ),
                ValueError,
                r"batch_hours must be distinct hours from 0 to 23, got \[\]",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "early_alerts", "d", [14, 14], False
                ),
                ValueError,
                r"batch_hours must be distinct hours from 0 to 23, got \[14, 14\]",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "early_alerts", "d", [24], False
                ),
                ValueError,
                "batch_hours must be from 0 to 23, got 24",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "early_alerts", "d", "14", False
                ),
                ValueError,
                "batch_hours must be distinct hours from 0 to 23, got '14'",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "early_alerts", "d", {14}, False
                ),
                ValueError,
                r"batch_hours must be distinct hours from 0 to 23, got \{14\}",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "early_alerts", "d", [14.5], False
                ),
                TypeError,
                "batch_hours must hold whole numbers, got 14.5",
            ),
            (
                lambda calendar: NetworkBatchFiles(
                    SCENARIO, calendar, "dispute_notifications", "d", [2, 14], True
                ),
                ValueError,
                r"with is_business_days_only, batch_hours must be from 5 to 23, so "
                r"each batch is on its US Eastern date, got \[2, 14\]",
            ),
        ],
        ids=[
            "late_share_above_1",
            "source_name_empty",
            "source_name_not_lowercase",
            "arrival_hour_24",
            "arrival_hour_fraction",
            "arrival_hour_negative",
            "batch_hours_empty",
            "batch_hours_repeated",
            "batch_hour_24",
            "batch_hours_text",
            "batch_hours_set",
            "batch_hour_fraction",
            "business_day_batch_before_5",
        ],
    )
    def test_init_invalid_settings_raise_error(
        self,
        calendar: BusinessCalendar,
        make_policy: PolicyMaker,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        with pytest.raises(expected_error, match=expected_message):
            make_policy(calendar)


class TestKeepArrivalsInWindow:
    """Tests of keep_arrivals_in_window."""

    @pytest.mark.parametrize(
        ("schema", "expected_error", "expected_message"),
        [
            (
                "row_id string, event_ts timestamp",
                KeyError,
                r"the table has no arrival_ts column; "
                r"its columns are \['row_id', 'event_ts'\]",
            ),
            (
                "row_id string, arrival_ts date",
                TypeError,
                "arrival_ts must be a timestamp, got date",
            ),
        ],
        ids=["no_arrival", "arrival_not_timestamp"],
    )
    def test_keep_arrivals_in_window_invalid_table_raises_error(
        self,
        spark: SparkSession,
        schema: str,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        table = spark.createDataFrame([], schema)

        with pytest.raises(expected_error, match=expected_message):
            keep_arrivals_in_window(table, SCENARIO)
