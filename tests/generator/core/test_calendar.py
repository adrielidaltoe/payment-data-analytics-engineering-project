from datetime import UTC, date, datetime, timedelta

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import Column, SparkSession

from corvella.generator.core.calendar import BusinessCalendar

MONDAY = date(2026, 8, 17)
FRIDAY = date(2026, 8, 14)
SATURDAY = date(2026, 8, 15)
SUNDAY = date(2026, 8, 16)


def build_utc_datetime(
    year: int, month: int, day: int, hour: int, minute: int = 0, second: int = 0
) -> datetime:
    """Build a UTC-aware datetime: PySpark reads naive ones in the local time zone."""
    return datetime(year, month, day, hour, minute, second, tzinfo=UTC)


def add_business_days_by_counting(on_date: date, day_count: int) -> date:
    """Add business days in plain Python, one calendar day at a time."""
    result_date = on_date
    if day_count == 0:
        while result_date.weekday() >= 5:
            result_date += timedelta(days=1)
        return result_date
    counted_days = 0
    while counted_days < day_count:
        result_date += timedelta(days=1)
        if result_date.weekday() < 5:
            counted_days += 1
    return result_date


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


def compute_values(
    spark: SparkSession, rows: list[tuple], schema: str, column_expression: Column
) -> list:
    """Compute `column_expression` on a small table of `rows`, keeping their order."""
    table = spark.createDataFrame(rows, schema)
    return [row[0] for row in table.select(column_expression).collect()]


def format_utc(timestamp: Column) -> Column:
    """Write a timestamp as UTC text, so the check doesn't go through Python datetimes."""
    return F.date_format(timestamp, "yyyy-MM-dd HH:mm:ss")


class TestBusinessCalendar:
    """Tests of BusinessCalendar: Eastern conversions, business days and working hours."""

    def test_create_session_time_zone_not_utc_raises_error(
        self, spark: SparkSession
    ) -> None:
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        try:
            with pytest.raises(
                ValueError,
                match="the Spark session time zone must be UTC, got 'America/Sao_Paulo'",
            ):
                BusinessCalendar(spark)
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")

    @pytest.mark.parametrize(
        ("timestamp", "expected_date"),
        [
            (
                build_utc_datetime(2026, 3, 8, 4, 30),
                date(2026, 3, 7),
            ),  # Sat 23:30 EST, before the change
            (
                build_utc_datetime(2026, 3, 9, 3, 30),
                date(2026, 3, 8),
            ),  # Sun 23:30 EDT, after it
            (
                build_utc_datetime(2026, 11, 1, 3, 30),
                date(2026, 10, 31),
            ),  # Sat 23:30 EDT, before
            (
                build_utc_datetime(2026, 11, 2, 4, 30),
                date(2026, 11, 1),
            ),  # Sun 23:30 EST, after
            (
                build_utc_datetime(2026, 1, 15, 4, 59, 59),
                date(2026, 1, 14),
            ),  # winter midnight is 05:00 UTC
            (build_utc_datetime(2026, 1, 15, 5), date(2026, 1, 15)),
            (
                build_utc_datetime(2026, 7, 15, 3, 59, 59),
                date(2026, 7, 14),
            ),  # summer midnight is 04:00 UTC
            (build_utc_datetime(2026, 7, 15, 4), date(2026, 7, 15)),
        ],
    )
    def test_get_eastern_date_follows_daylight_saving(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        timestamp: datetime,
        expected_date: date,
    ) -> None:
        """SRC-C.5: the Eastern date of a UTC timestamp, around both changes of 2026."""
        eastern_dates = compute_values(
            spark, [(timestamp,)], "ts timestamp", calendar.get_eastern_date(F.col("ts"))
        )

        assert eastern_dates == [expected_date]

    def test_get_eastern_date_or_null_keeps_nulls(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.5: a null timestamp gives a null date, where `get_eastern_date`
        stops the job; a timestamp gives its Eastern date."""
        eastern_dates = compute_values(
            spark,
            [(None,), (build_utc_datetime(2026, 7, 15, 3),)],
            "ts timestamp",
            calendar.get_eastern_date_or_null(F.col("ts")),
        )

        assert eastern_dates == [None, date(2026, 7, 14)]

    @pytest.mark.parametrize(
        ("eastern_date", "hour", "expected_utc"),
        [
            (date(2026, 3, 6), 8, "2026-03-06 13:00:00"),  # Friday, EST (UTC-5)
            (date(2026, 3, 6), 23, "2026-03-07 04:00:00"),
            (date(2026, 3, 8), 8, "2026-03-08 12:00:00"),  # the Sunday of the change: EDT
            (date(2026, 3, 8), 23, "2026-03-09 03:00:00"),
            (date(2026, 3, 9), 8, "2026-03-09 12:00:00"),  # Monday, EDT (UTC-4)
            (date(2026, 10, 30), 8, "2026-10-30 12:00:00"),  # Friday, EDT
            (date(2026, 10, 30), 23, "2026-10-31 03:00:00"),
            (
                date(2026, 11, 1),
                8,
                "2026-11-01 13:00:00",
            ),  # the Sunday of the change: EST
            (date(2026, 11, 1), 23, "2026-11-02 04:00:00"),
            (date(2026, 11, 2), 8, "2026-11-02 13:00:00"),  # Monday, EST
        ],
    )
    def test_build_utc_timestamp_follows_daylight_saving(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        eastern_date: date,
        hour: int,
        expected_utc: str,
    ) -> None:
        """SRC-C.5: 8:00 and 23:00 Eastern in UTC, around both changes of 2026."""
        utc_timestamps = compute_values(
            spark,
            [(eastern_date,)],
            "on_date date",
            format_utc(calendar.build_utc_timestamp(F.col("on_date"), hour * 3600)),
        )

        assert utc_timestamps == [expected_utc]

    def test_build_utc_timestamp_date_after_2038_does_not_overflow(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.5: seconds since 1970 past 2^31 are computed as 64-bit numbers."""
        utc_timestamps = compute_values(
            spark,
            [(date(2040, 1, 3),)],
            "on_date date",
            format_utc(calendar.build_utc_timestamp(F.col("on_date"), 8 * 3600)),
        )

        assert utc_timestamps == ["2040-01-03 13:00:00"]

    def test_build_utc_timestamp_round_trips_with_get_eastern_date(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.5: 23:00 Eastern on each day of 2026 has that day as its Eastern date."""
        days = spark.range(365).select(
            F.date_add(F.lit(date(2026, 1, 1)), F.col("id").cast("int")).alias("on_date")
        )

        round_trip = days.select(
            F.col("on_date"),
            calendar.get_eastern_date(
                calendar.build_utc_timestamp(F.col("on_date"), 23 * 3600)
            ).alias("eastern_date"),
        )

        assert round_trip.filter(F.col("on_date") != F.col("eastern_date")).count() == 0

    def test_is_business_day_monday_to_friday(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.6: Monday to Friday are business days, the weekend is not."""
        week = [(MONDAY + timedelta(days=offset),) for offset in range(7)]

        business_days = compute_values(
            spark, week, "on_date date", calendar.is_business_day(F.col("on_date"))
        )

        assert business_days == [True, True, True, True, True, False, False]

    def test_get_eastern_seconds_after_midnight_follows_daylight_saving(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.5: 15:00 UTC is 11:00 Eastern in summer and 10:00 in winter."""
        timestamps = [
            (build_utc_datetime(2026, 8, 17, 15, 0, 0),),
            (build_utc_datetime(2026, 1, 12, 15, 0, 0),),
            (build_utc_datetime(2026, 1, 13, 4, 59, 59),),
        ]

        seconds = compute_values(
            spark,
            timestamps,
            "event_ts timestamp",
            calendar.get_eastern_seconds_after_midnight(F.col("event_ts")),
        )

        assert seconds == [11 * 3600, 10 * 3600, 86399]

    def test_get_weekday_index_monday_to_sunday(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        week = [(MONDAY + timedelta(days=offset),) for offset in range(7)]

        weekday_indexes = compute_values(
            spark, week, "on_date date", calendar.get_weekday_index(F.col("on_date"))
        )

        assert weekday_indexes == [0, 1, 2, 3, 4, 5, 6]

    def test_roll_to_business_day_moves_weekend_to_monday(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.6: Friday stays; Saturday and Sunday move to Monday."""
        rolled_dates = compute_values(
            spark,
            [(FRIDAY,), (SATURDAY,), (SUNDAY,)],
            "on_date date",
            calendar.roll_to_business_day(F.col("on_date")),
        )

        assert rolled_dates == [FRIDAY, MONDAY, MONDAY]

    def test_count_business_days_matches_day_by_day_count(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.6: every start and end day over three weeks, ends before
        starts included."""
        cases = [
            (MONDAY + timedelta(days=start), MONDAY + timedelta(days=end))
            for start in range(21)
            for end in range(21)
        ]

        day_counts = compute_values(
            spark,
            cases,
            "start_date date, end_date date",
            calendar.count_business_days(F.col("start_date"), F.col("end_date")),
        )

        assert day_counts == [
            sum(
                1
                for offset in range(1, (end_date - start_date).days + 1)
                if (start_date + timedelta(days=offset)).weekday() < 5
            )
            for start_date, end_date in cases
        ]

    def test_count_business_days_friday_to_monday_is_one(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.6: Friday to Monday is 1; Saturday to Sunday is 0."""
        day_counts = compute_values(
            spark,
            [(FRIDAY, MONDAY), (SATURDAY, SUNDAY), (MONDAY, FRIDAY)],
            "start_date date, end_date date",
            calendar.count_business_days(F.col("start_date"), F.col("end_date")),
        )

        assert day_counts == [1, 0, 0]

    def test_roll_to_business_day_within_monday_or_friday_before(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.6: a weekend goes to Monday, or to Friday when Monday passes
        the last day."""
        rolled_dates = compute_values(
            spark,
            [
                (FRIDAY, FRIDAY - timedelta(days=3)),
                (SATURDAY, MONDAY),
                (SUNDAY, MONDAY),
                (SATURDAY, SUNDAY),
                (SUNDAY, SUNDAY),
            ],
            "on_date date, last_date date",
            calendar.roll_to_business_day_within(F.col("on_date"), F.col("last_date")),
        )

        assert rolled_dates == [FRIDAY, MONDAY, MONDAY, FRIDAY, FRIDAY]

    def test_add_business_days_matches_day_by_day_count(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.6: every start day over three weeks, plus 0 to 22 business days."""
        cases = [
            (MONDAY + timedelta(days=offset), day_count)
            for offset in range(21)
            for day_count in range(23)
        ]

        result_dates = compute_values(
            spark,
            cases,
            "on_date date, day_count int",
            calendar.add_business_days(F.col("on_date"), F.col("day_count")),
        )

        assert result_dates == [
            add_business_days_by_counting(on_date, day_count)
            for on_date, day_count in cases
        ]

    def test_add_business_days_weekend_batches_settle_monday(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-5.2: Friday's, Saturday's and Sunday's batches settle on Monday."""
        settlement_dates = compute_values(
            spark,
            [(FRIDAY,), (SATURDAY,), (SUNDAY,)],
            "on_date date",
            calendar.add_business_days(F.col("on_date"), 1),
        )

        assert settlement_dates == [MONDAY, MONDAY, MONDAY]

    @pytest.mark.parametrize(
        ("on_date", "expected_utc"),
        [
            (date(2026, 1, 12), ["13:00:00", "16:00:00", "19:00:00", "00:59:59"]),  # EST
            (MONDAY, ["12:00:00", "15:00:00", "18:00:00", "23:59:59"]),  # EDT
        ],
    )
    def test_place_in_working_hours_spans_eight_to_twenty_eastern(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        on_date: date,
        expected_utc: list[str],
    ) -> None:
        """SRC-8.10: shares 0 to just below 1 give 8:00 to 19:59:59 Eastern."""
        shares = [0.0, 0.25, 0.5, 0.99999999]

        placed_times = compute_values(
            spark,
            [(on_date, share) for share in shares],
            "on_date date, day_share double",
            F.date_format(
                calendar.place_in_working_hours(F.col("on_date"), F.col("day_share")),
                "HH:mm:ss",
            ),
        )

        assert placed_times == expected_utc

    @pytest.mark.parametrize(
        ("timestamp", "expected"),
        [
            (build_utc_datetime(2026, 1, 12, 12, 59, 59), False),  # Monday 7:59:59 EST
            (build_utc_datetime(2026, 1, 12, 13), True),  # 8:00 EST
            (build_utc_datetime(2026, 1, 13, 0, 59, 59), True),  # 19:59:59 EST
            (build_utc_datetime(2026, 1, 13, 1), False),  # 20:00 EST
            (build_utc_datetime(2026, 8, 17, 11, 59, 59), False),  # Monday 7:59:59 EDT
            (build_utc_datetime(2026, 8, 17, 12), True),  # 8:00 EDT
            (build_utc_datetime(2026, 8, 17, 23, 59, 59), True),  # 19:59:59 EDT
            (build_utc_datetime(2026, 8, 18, 0), False),  # 20:00 EDT
            (build_utc_datetime(2026, 8, 15, 16), False),  # Saturday 12:00 EDT
        ],
    )
    def test_is_in_working_hours_only_eight_to_twenty_eastern_on_business_days(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        timestamp: datetime,
        expected: bool,
    ) -> None:
        """SRC-8.10: working hours are 8:00 up to 20:00 Eastern on business days."""
        in_working_hours = compute_values(
            spark,
            [(timestamp,)],
            "ts timestamp",
            calendar.is_in_working_hours(F.col("ts")),
        )

        assert in_working_hours == [expected]

    @pytest.mark.parametrize(
        ("day_count", "expected_error", "expected_message"),
        [
            (-1, ValueError, "day_count must be 0 or more, got -1"),
            (1.5, TypeError, "day_count must be a whole number or a column, got 1.5"),
            (True, TypeError, "day_count must be a whole number or a column, got True"),
            ("1", TypeError, "day_count must be a whole number or a column, got '1'"),
        ],
    )
    def test_add_business_days_invalid_count_raises_error(
        self,
        calendar: BusinessCalendar,
        day_count: object,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        with pytest.raises(expected_error, match=expected_message):
            calendar.add_business_days(F.lit(MONDAY), day_count)

    def test_add_business_days_negative_count_column_raises_error(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        with pytest.raises(
            SparkRuntimeException, match="day_count must be 0 or more, got -1"
        ):
            compute_values(
                spark,
                [(MONDAY, -1)],
                "on_date date, day_count int",
                calendar.add_business_days(F.col("on_date"), F.col("day_count")),
            )

    @pytest.mark.parametrize(
        ("seconds", "expected_error", "expected_message"),
        [
            (-1, ValueError, "seconds_after_midnight must be from 0 to 86399, got -1"),
            (
                86_400,
                ValueError,
                "seconds_after_midnight must be from 0 to 86399, got 86400",
            ),
            (
                "23:00",
                TypeError,
                "seconds_after_midnight must be a whole number or a column, got '23:00'",
            ),
        ],
    )
    def test_build_utc_timestamp_invalid_seconds_raises_error(
        self,
        calendar: BusinessCalendar,
        seconds: object,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        with pytest.raises(expected_error, match=expected_message):
            calendar.build_utc_timestamp(F.lit(MONDAY), seconds)

    def test_build_utc_timestamp_out_of_range_column_raises_error(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        with pytest.raises(
            SparkRuntimeException,
            match="seconds_after_midnight must be from 0 to 86399, got 86400",
        ):
            compute_values(
                spark,
                [(MONDAY, 86_400)],
                "on_date date, seconds int",
                calendar.build_utc_timestamp(F.col("on_date"), F.col("seconds")),
            )

    @pytest.mark.parametrize(
        ("on_date", "day_share", "expected_message"),
        [
            (MONDAY, -0.1, "day_share must be from 0 up to 1, got -0.1"),
            (MONDAY, 1.0, "day_share must be from 0 up to 1, got 1.0"),
            (
                SATURDAY,
                0.5,
                "place_in_working_hours needs a business day, got 2026-08-15",
            ),
        ],
    )
    def test_place_in_working_hours_invalid_input_raises_error(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        on_date: date,
        day_share: float,
        expected_message: str,
    ) -> None:
        with pytest.raises(SparkRuntimeException, match=expected_message):
            compute_values(
                spark,
                [(on_date, day_share)],
                "on_date date, day_share double",
                calendar.place_in_working_hours(F.col("on_date"), F.col("day_share")),
            )

    @pytest.mark.parametrize(
        ("build_name", "expected_message"),
        [
            ("get_eastern_date", "timestamp is null in get_eastern_date"),
            ("build_utc_timestamp_date", "eastern_date is null in build_utc_timestamp"),
            (
                "build_utc_timestamp_seconds",
                "seconds_after_midnight is null in build_utc_timestamp",
            ),
            ("get_weekday_index", "on_date is null in get_weekday_index"),
            (
                "get_eastern_seconds_after_midnight",
                "timestamp is null in get_eastern_seconds_after_midnight",
            ),
            ("is_business_day", "on_date is null in is_business_day"),
            ("roll_to_business_day", "on_date is null in roll_to_business_day"),
            ("add_business_days_date", "on_date is null in add_business_days"),
            ("add_business_days_count", "day_count is null in add_business_days"),
            ("count_business_days_start", "start_date is null in count_business_days"),
            ("count_business_days_end", "end_date is null in count_business_days"),
            (
                "roll_to_business_day_within_date",
                "on_date is null in roll_to_business_day_within",
            ),
            (
                "roll_to_business_day_within_last",
                "last_date is null in roll_to_business_day_within",
            ),
            ("place_in_working_hours_date", "on_date is null in place_in_working_hours"),
            (
                "place_in_working_hours_share",
                "day_share is null in place_in_working_hours",
            ),
            ("is_in_working_hours", "timestamp is null in is_in_working_hours"),
        ],
    )
    def test_null_input_raises_error(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        build_name: str,
        expected_message: str,
    ) -> None:
        null_date = F.lit(None).cast("date")
        null_timestamp = F.lit(None).cast("timestamp")
        builds = {
            "get_eastern_date": calendar.get_eastern_date(null_timestamp),
            "build_utc_timestamp_date": calendar.build_utc_timestamp(null_date, 0),
            "build_utc_timestamp_seconds": calendar.build_utc_timestamp(
                F.lit(MONDAY), F.lit(None).cast("int")
            ),
            "get_weekday_index": calendar.get_weekday_index(null_date),
            "get_eastern_seconds_after_midnight": (
                calendar.get_eastern_seconds_after_midnight(null_timestamp)
            ),
            "is_business_day": calendar.is_business_day(null_date),
            "roll_to_business_day": calendar.roll_to_business_day(null_date),
            "add_business_days_date": calendar.add_business_days(null_date, 1),
            "add_business_days_count": calendar.add_business_days(
                F.lit(MONDAY), F.lit(None).cast("int")
            ),
            "count_business_days_start": calendar.count_business_days(
                null_date, F.lit(MONDAY)
            ),
            "count_business_days_end": calendar.count_business_days(
                F.lit(MONDAY), null_date
            ),
            "roll_to_business_day_within_date": calendar.roll_to_business_day_within(
                null_date, F.lit(MONDAY)
            ),
            "roll_to_business_day_within_last": calendar.roll_to_business_day_within(
                F.lit(SATURDAY), null_date
            ),
            "place_in_working_hours_date": calendar.place_in_working_hours(
                null_date, F.lit(0.5)
            ),
            "place_in_working_hours_share": calendar.place_in_working_hours(
                F.lit(MONDAY), F.lit(None).cast("double")
            ),
            "is_in_working_hours": calendar.is_in_working_hours(null_timestamp),
        }

        with pytest.raises(SparkRuntimeException, match=expected_message):
            spark.range(1).select(builds[build_name]).collect()

    @pytest.mark.parametrize(
        ("build_name", "expected_message"),
        [
            ("add_business_days", "day_count must be whole numbers, got 1.7"),
            (
                "build_utc_timestamp",
                "seconds_after_midnight must be whole numbers, got 3600.5",
            ),
        ],
    )
    def test_decimal_column_raises_error(
        self,
        spark: SparkSession,
        calendar: BusinessCalendar,
        build_name: str,
        expected_message: str,
    ) -> None:
        builds = {
            "add_business_days": calendar.add_business_days(F.lit(MONDAY), F.lit(1.7)),
            "build_utc_timestamp": calendar.build_utc_timestamp(
                F.lit(MONDAY), F.lit(3600.5)
            ),
        }

        with pytest.raises(SparkRuntimeException, match=expected_message):
            spark.range(1).select(builds[build_name]).collect()
