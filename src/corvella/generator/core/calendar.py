"""US Eastern business days and hours, worked out on UTC timestamps.

Timestamps are stored in UTC, but business days, business hours and the ledger
day follow US Eastern time (SRC-C.5). Business days are Monday to Friday, with
no bank holidays (SRC-C.6). `BusinessCalendar` converts between the two and
counts business days, with Spark's time zone rules for daylight saving time.
"""

import pyspark.sql.functions as F
from pyspark.sql import Column, SparkSession

from corvella.generator.core.checks import check_utc_session

EASTERN_TIME_ZONE = "America/New_York"
"""US Eastern time, with its daylight saving rules."""

SECONDS_PER_DAY = 24 * 60 * 60

WORKING_HOURS_START_SECONDS = 8 * 60 * 60
"""Start of working hours, 8:00 US Eastern, in seconds after midnight (SRC-8.10)."""

WORKING_HOURS_END_SECONDS = 20 * 60 * 60
"""End of working hours, 20:00 US Eastern, in seconds after midnight (SRC-8.10)."""

_SATURDAY_INDEX = 5
_SUNDAY_INDEX = 6
_BUSINESS_DAYS_PER_WEEK = 5


class BusinessCalendar:
    """US Eastern business days and hours, as Spark column expressions.

    Each method returns a column expression, which Spark computes for every
    row. A null input, or a value outside what the method accepts, stops the
    job with an error naming it.

    Example:
        calendar = BusinessCalendar(spark)
        settled_on = calendar.add_business_days(F.col("batch_date"), 1)
    """

    def __init__(self, spark: SparkSession) -> None:
        """Create the calendar, checking that the Spark session runs in UTC.

        Spark reads dates and times written without a zone in the session's
        time zone, so any other zone would shift every conversion. The check
        runs only here: the session's time zone must not change afterwards.

        Args:
            spark: The Spark session the business rules run in.

        Raises:
            ValueError: If the session's time zone is not UTC.
        """
        check_utc_session(spark)

    def get_eastern_date(self, timestamp: Column) -> Column:
        """Get the US Eastern date of a UTC timestamp: the ledger day.

        Args:
            timestamp: Column of UTC timestamps.

        Returns:
            A `date` column expression.
        """
        eastern_date = F.to_date(F.from_utc_timestamp(timestamp, EASTERN_TIME_ZONE))
        return _fail_if_null(timestamp, "timestamp", "get_eastern_date", eastern_date)

    def get_eastern_date_or_null(self, timestamp: Column) -> Column:
        """Get the US Eastern date of a UTC timestamp, or null for a null one.

        For steps that many rows don't have, such as a dispute round's
        submission: `get_eastern_date` stops the job on a null.

        Args:
            timestamp: Column of UTC timestamps, some null.

        Returns:
            A `date` column expression.
        """
        return F.to_date(F.from_utc_timestamp(timestamp, EASTERN_TIME_ZONE))

    def build_utc_timestamp(
        self, eastern_date: Column, seconds_after_midnight: int | Column
    ) -> Column:
        """Build the UTC timestamp of a US Eastern time of day on a date.

        On the days daylight saving time changes, Eastern times from 1:00 to
        3:00 are missing or repeated; Spark moves a missing time forward and
        takes the first of a repeated one. Card-not-present payments use those
        hours (task 15, decision D): on the March change day a payment drawn
        at 2:xx is stored as 3:xx, and on the November change day every 1:xx
        payment falls in the first 1:00 hour, so the second one has none.

        Args:
            eastern_date: Column of dates.
            seconds_after_midnight: The Eastern time of day in seconds, from 0
                to 86399: a number, or a column of them.

        Returns:
            A `timestamp` column expression.

        Raises:
            TypeError: If `seconds_after_midnight` is neither a whole number nor
                a column.
            ValueError: If `seconds_after_midnight` is a number outside 0 to 86399.
        """
        seconds = _read_whole_number(seconds_after_midnight, "seconds_after_midnight")
        if isinstance(seconds_after_midnight, int) and not (
            0 <= seconds_after_midnight < SECONDS_PER_DAY
        ):
            raise ValueError(
                f"seconds_after_midnight must be from 0 to {SECONDS_PER_DAY - 1}, "
                f"got {seconds_after_midnight}"
            )
        out_of_range_message = F.concat(
            F.lit(
                f"seconds_after_midnight must be from 0 to {SECONDS_PER_DAY - 1}, got "
            ),
            seconds.cast("string"),
        )
        utc_timestamp = F.when(
            (seconds < 0) | (seconds >= SECONDS_PER_DAY),
            F.raise_error(out_of_range_message),
        ).otherwise(_convert_eastern_to_utc(eastern_date, seconds))
        utc_timestamp = _fail_if_not_whole(
            seconds, "seconds_after_midnight", utc_timestamp
        )
        utc_timestamp = _fail_if_null(
            seconds, "seconds_after_midnight", "build_utc_timestamp", utc_timestamp
        )
        return _fail_if_null(
            eastern_date, "eastern_date", "build_utc_timestamp", utc_timestamp
        )

    def get_eastern_seconds_after_midnight(self, timestamp: Column) -> Column:
        """Get the US Eastern time of day of a UTC timestamp, in seconds after midnight.

        Args:
            timestamp: Column of UTC timestamps.

        Returns:
            An `int` column expression, from 0 to 86399.
        """
        seconds = _get_eastern_seconds(timestamp)
        return _fail_if_null(
            timestamp, "timestamp", "get_eastern_seconds_after_midnight", seconds
        )

    def get_weekday_index(self, on_date: Column) -> Column:
        """Get the day of the week of a date, from 0 (Monday) to 6 (Sunday).

        Args:
            on_date: Column of dates.

        Returns:
            An `int` column expression.
        """
        weekday_index = _get_weekday_index(on_date)
        return _fail_if_null(on_date, "on_date", "get_weekday_index", weekday_index)

    def is_business_day(self, on_date: Column) -> Column:
        """Check whether a date is a business day: Monday to Friday (SRC-C.6).

        Args:
            on_date: Column of dates.

        Returns:
            A `boolean` column expression.
        """
        is_weekday = _get_weekday_index(on_date) < _SATURDAY_INDEX
        return _fail_if_null(on_date, "on_date", "is_business_day", is_weekday)

    def roll_to_business_day(self, on_date: Column) -> Column:
        """Keep a business day, or move a weekend date to the next Monday.

        Args:
            on_date: Column of dates.

        Returns:
            A `date` column expression.
        """
        rolled_date = _roll_weekend_forward(on_date)
        return _fail_if_null(on_date, "on_date", "roll_to_business_day", rolled_date)

    def add_business_days(self, on_date: Column, day_count: int | Column) -> Column:
        """Get the `day_count`-th business day after a date.

        Counting starts the day after `on_date`, so a weekend date counts like
        the Friday before it: Friday, Saturday and Sunday + 1 all give Monday
        (SRC-5.2). A count of 0 keeps a business day and moves a weekend date
        to Monday.

        Args:
            on_date: Column of dates.
            day_count: How many business days to add, 0 or more: a number, or a
                column of them.

        Returns:
            A `date` column expression.

        Raises:
            TypeError: If `day_count` is neither a whole number nor a column.
            ValueError: If `day_count` is a number below 0.
        """
        count = _read_whole_number(day_count, "day_count")
        if isinstance(day_count, int) and day_count < 0:
            raise ValueError(f"day_count must be 0 or more, got {day_count}")
        weekday_index = _get_weekday_index(on_date)
        # A weekend date counts from the Friday before it.
        last_business_day = F.date_sub(on_date, F.greatest(weekday_index - 4, F.lit(0)))
        last_business_weekday = F.least(weekday_index, F.lit(4))
        remaining_days = F.pmod(count, F.lit(_BUSINESS_DAYS_PER_WEEK))
        whole_weeks = (count - remaining_days) / _BUSINESS_DAYS_PER_WEEK
        crosses_weekend = last_business_weekday + remaining_days > 4
        calendar_days = (
            whole_weeks * 7 + remaining_days + F.when(crosses_weekend, 2).otherwise(0)
        )
        result_date = (
            F.when(
                count < 0,
                F.raise_error(
                    F.concat(
                        F.lit("day_count must be 0 or more, got "), count.cast("string")
                    )
                ),
            )
            .when(count == 0, _roll_weekend_forward(on_date))
            .otherwise(F.date_add(last_business_day, calendar_days.cast("int")))
        )
        result_date = _fail_if_not_whole(count, "day_count", result_date)
        result_date = _fail_if_null(count, "day_count", "add_business_days", result_date)
        return _fail_if_null(on_date, "on_date", "add_business_days", result_date)

    def count_business_days(self, start_date: Column, end_date: Column) -> Column:
        """Count the business days after `start_date`, up to and including `end_date`.

        Friday to the next Monday is 1; an end on or before the start is 0.

        Args:
            start_date: Column of dates.
            end_date: Column of dates.

        Returns:
            An `int` column expression, 0 or more.
        """
        day_count = F.greatest(
            _count_business_days_since_epoch(end_date)
            - _count_business_days_since_epoch(start_date),
            F.lit(0),
        ).cast("int")
        day_count = _fail_if_null(
            start_date, "start_date", "count_business_days", day_count
        )
        return _fail_if_null(end_date, "end_date", "count_business_days", day_count)

    def roll_to_business_day_within(self, on_date: Column, last_date: Column) -> Column:
        """Keep a business day, or roll a weekend date to a business day by `last_date`.

        A weekend date moves forward to Monday, or back to the Friday before
        when Monday would pass `last_date`. A business day is kept, even after
        `last_date`.

        Args:
            on_date: Column of dates.
            last_date: Column of the last dates a weekend may roll forward to.

        Returns:
            A `date` column expression.
        """
        weekday_index = _get_weekday_index(on_date)
        monday_after = _roll_weekend_forward(on_date)
        friday_before = F.date_sub(on_date, weekday_index - 4)
        rolled_date = F.when(
            (weekday_index >= _SATURDAY_INDEX) & (monday_after > last_date),
            friday_before,
        ).otherwise(monday_after)
        rolled_date = _fail_if_null(
            last_date, "last_date", "roll_to_business_day_within", rolled_date
        )
        return _fail_if_null(
            on_date, "on_date", "roll_to_business_day_within", rolled_date
        )

    def place_in_working_hours(self, on_date: Column, day_share: Column) -> Column:
        """Place a time within the working hours of a business day (SRC-8.10).

        The time is 8:00 US Eastern plus `day_share` of the 12 working hours,
        to the second: 0 gives 8:00, 0.5 gives 14:00.

        Args:
            on_date: Column of business days.
            day_share: Column of shares of the working day, from 0 up to, but
                not including, 1, such as a `draw_uniform` value.

        Returns:
            A UTC `timestamp` column expression.
        """
        working_seconds = WORKING_HOURS_END_SECONDS - WORKING_HOURS_START_SECONDS
        seconds = F.lit(WORKING_HOURS_START_SECONDS) + F.floor(
            day_share * working_seconds
        )
        share_message = F.concat(
            F.lit("day_share must be from 0 up to 1, got "), day_share.cast("string")
        )
        weekend_message = F.concat(
            F.lit("place_in_working_hours needs a business day, got "),
            on_date.cast("string"),
        )
        placed_timestamp = (
            F.when((day_share < 0) | (day_share >= 1), F.raise_error(share_message))
            .when(
                _get_weekday_index(on_date) >= _SATURDAY_INDEX,
                F.raise_error(weekend_message),
            )
            .otherwise(_convert_eastern_to_utc(on_date, seconds))
        )
        placed_timestamp = _fail_if_null(
            day_share, "day_share", "place_in_working_hours", placed_timestamp
        )
        return _fail_if_null(
            on_date, "on_date", "place_in_working_hours", placed_timestamp
        )

    def is_in_working_hours(self, timestamp: Column) -> Column:
        """Check whether a UTC timestamp falls in working hours (SRC-8.10).

        Working hours are 8:00 up to, but not including, 20:00 US Eastern, on
        business days.

        Args:
            timestamp: Column of UTC timestamps.

        Returns:
            A `boolean` column expression.
        """
        eastern_timestamp = F.from_utc_timestamp(timestamp, EASTERN_TIME_ZONE)
        seconds = _get_eastern_seconds(timestamp)
        is_in_hours = (
            (_get_weekday_index(F.to_date(eastern_timestamp)) < _SATURDAY_INDEX)
            & (seconds >= WORKING_HOURS_START_SECONDS)
            & (seconds < WORKING_HOURS_END_SECONDS)
        )
        return _fail_if_null(timestamp, "timestamp", "is_in_working_hours", is_in_hours)


def _read_whole_number(value: int | Column, value_name: str) -> Column:
    """Turn a whole number or a column into a column, checking its type.

    Args:
        value: A whole number, or a column.
        value_name: The parameter's name, for the message.

    Returns:
        The column, or the number as a literal column.

    Raises:
        TypeError: If `value` is neither a whole number nor a column; `True`
            and `False` are rejected too.
    """
    if isinstance(value, Column):
        return value
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{value_name} must be a whole number or a column, got {value!r}")
    return F.lit(value)


def _fail_if_null(
    value: Column, value_name: str, method_name: str, result: Column
) -> Column:
    """Return `result`, or stop the job if `value` is null.

    Args:
        value: The input column to check.
        value_name: The input's name, for the message.
        method_name: The method it was given to, for the message.
        result: The column built from the input.

    Returns:
        A column expression: `result`, with the check.
    """
    null_message = F.lit(f"{value_name} is null in {method_name}")
    return F.when(value.isNull(), F.raise_error(null_message)).otherwise(result)


def _fail_if_not_whole(value: Column, value_name: str, result: Column) -> Column:
    """Return `result`, or stop the job if `value` is not a whole number.

    A decimal column would otherwise be cut to a whole number or used as a
    fraction of a second without notice.

    Args:
        value: The input column to check.
        value_name: The input's name, for the message.
        result: The column built from the input.

    Returns:
        A column expression: `result`, with the check.
    """
    not_whole_message = F.concat(
        F.lit(f"{value_name} must be whole numbers, got "), value.cast("string")
    )
    return F.when(value != F.floor(value), F.raise_error(not_whole_message)).otherwise(
        result
    )


def _get_eastern_seconds(timestamp: Column) -> Column:
    """Get the US Eastern time of day of a UTC timestamp, in seconds after midnight.

    Args:
        timestamp: Column of UTC timestamps.

    Returns:
        An `int` column expression, from 0 to 86399.
    """
    eastern_timestamp = F.from_utc_timestamp(timestamp, EASTERN_TIME_ZONE)
    return (
        F.hour(eastern_timestamp) * 3600
        + F.minute(eastern_timestamp) * 60
        + F.second(eastern_timestamp)
    )


def _get_weekday_index(on_date: Column) -> Column:
    """Get the day of the week of a date, from 0 (Monday) to 6 (Sunday).

    Spark's `dayofweek` counts from 1 (Sunday) to 7 (Saturday).

    Args:
        on_date: Column of dates.

    Returns:
        An `int` column expression.
    """
    return F.pmod(F.dayofweek(on_date) + 5, F.lit(7))


def _count_business_days_since_epoch(on_date: Column) -> Column:
    """Count the business days from Monday 1969-12-29 up to and including a date.

    Spark's day 0, 1970-01-01, is a Thursday, so the days since that Monday are
    the day number + 3.

    Args:
        on_date: Column of dates.

    Returns:
        A `bigint` column expression.
    """
    days_since_monday = F.unix_date(on_date).cast("bigint") + 3
    weekday_index = F.pmod(days_since_monday, F.lit(7))
    whole_weeks = (days_since_monday - weekday_index) / 7
    return whole_weeks.cast("bigint") * _BUSINESS_DAYS_PER_WEEK + F.least(
        weekday_index + 1, F.lit(_BUSINESS_DAYS_PER_WEEK)
    )


def _roll_weekend_forward(on_date: Column) -> Column:
    """Keep a business day, or move a weekend date to the next Monday.

    Args:
        on_date: Column of dates.

    Returns:
        A `date` column expression.
    """
    weekday_index = _get_weekday_index(on_date)
    days_to_monday = (
        F.when(weekday_index == _SATURDAY_INDEX, 2)
        .when(weekday_index == _SUNDAY_INDEX, 1)
        .otherwise(0)
    )
    return F.date_add(on_date, days_to_monday)


def _convert_eastern_to_utc(
    eastern_date: Column, seconds_after_midnight: Column
) -> Column:
    """Convert a US Eastern date and time of day to a UTC timestamp.

    The date and time are first combined into a timestamp holding the Eastern
    wall-clock time, built from the days since 1970 (read as UTC, which the
    calendar checks is the session's time zone); `to_utc_timestamp` then applies
    the Eastern offset of that day.

    Args:
        eastern_date: Column of dates.
        seconds_after_midnight: Column of times of day, in seconds.

    Returns:
        A `timestamp` column expression.
    """
    wall_clock_seconds = (
        # bigint, so dates from 2038 don't overflow a 32-bit int.
        F.unix_date(eastern_date).cast("bigint") * SECONDS_PER_DAY
        + seconds_after_midnight
    )
    return F.to_utc_timestamp(F.timestamp_seconds(wall_clock_seconds), EASTERN_TIME_ZONE)
