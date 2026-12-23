"""When each source's rows arrive: one class per delivery schedule.

Each source sends its files on its own schedule (SRC-F.1): every hour, every
business day, in network batches or the next morning. An `ArrivalPolicy` adds
each row's `arrival_ts`, which the file writers use to put it in its file. Some
policies also make a share of the files late (SRC-B.5, SRC-T.4), and every
policy drops the rows that would arrive after `end_date` (SRC-C.1).
"""

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DataType, DateType, StringType, TimestampType

from corvella.generator.core.calendar import SECONDS_PER_DAY, BusinessCalendar
from corvella.generator.core.checks import (
    check_column_type,
    check_lowercase_name,
    check_share,
    check_utc_session,
)
from corvella.generator.core.columns import evaluate_once
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario
from corvella.generator.writers import ARRIVAL_COLUMN

SECONDS_PER_HOUR = 60 * 60

HOURLY_FILE_DELAY_SECONDS = 65 * 60
"""An hourly file arrives 5 minutes after its hour ends: 1 h 05 min after it starts."""

LATE_HOURLY_FILE_HOURS = (1, 48)
"""A late hourly gateway file arrives 1 to 48 hours late (SRC-B.5)."""

NEXT_MORNING_FILE_SECONDS = 9 * SECONDS_PER_HOUR + 5 * 60
"""A late case action file arrives with the next business day's first file: 9:05
US Eastern, the file covering 8:00 to 9:00 (SRC-B.5)."""

LATE_BUSINESS_DAY_FILE_DAYS = 1
"""A late settlement file arrives one business day late (SRC-B.5, SRC-T.4)."""

FIRST_SAME_DATE_HOUR = 5
"""The first UTC hour whose US Eastern time is on the same date in summer and
winter: 05:00 UTC is 00:00 EST or 01:00 EDT."""

_ON_TIME_COLUMN = "arrival_policy_on_time_ts"
"""Temporary column of each row's on-time arrival, the key of the late-file draw."""


class ArrivalPolicy(ABC):
    """Adds each row's arrival time, following one delivery schedule.

    `assign_arrival` runs the same steps for every schedule (Template Method):
    check the inputs, compute the on-time arrival, delay the late files, then
    drop the rows that arrive after `end_date`. Subclasses give the type of the
    column they read and the on-time arrival; those with late files also say
    how late a file is.
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        source_name: str,
        time_column: str,
    ) -> None:
        """Create the policy of one source.

        Args:
            scenario: The run's settings: its seed and `end_date`.
            calendar: US Eastern business days and hours.
            source_name: The source, such as `gateway_authorizations`: lowercase
                letters, digits and `_`. It names the rows in messages and makes
                each source's late files different.
            time_column: The column whose value sets each row's file, such as
                `event_ts` or `settlement_date`.

        Raises:
            ValueError: If `source_name` is invalid.
        """
        check_lowercase_name(source_name, "source_name")
        self._scenario = scenario
        self._calendar = calendar
        self._source_name = source_name
        self._time_column = time_column

    @property
    @abstractmethod
    def time_column_type(self) -> type[DataType]:
        """The Spark type of the time column: `TimestampType` or `DateType`."""

    @abstractmethod
    def get_file_time(self, time_value: Column) -> Column:
        """Get the arrival time of the file holding a row, when it is on time.

        `assign_arrival` uses it for each row; a data quality trap uses it for
        an event the source sends again at a later time.

        Args:
            time_value: A column of the time column's type: the row's time.

        Returns:
            A UTC `timestamp` column expression.
        """

    def _delay_late_files(self, on_time_arrival: Column) -> Column:
        """Get the arrival time once late files are delayed; none by default.

        Args:
            on_time_arrival: The on-time arrival column.

        Returns:
            A UTC `timestamp` column expression.
        """
        return on_time_arrival

    def assign_arrival(self, table: DataFrame) -> DataFrame:
        """Add each row's `arrival_ts` and drop the rows arriving after `end_date`.

        Args:
            table: The source's rows, with the time column.

        Returns:
            `table` with an `arrival_ts` column (UTC, whole seconds), without the
            rows whose file arrives after `end_date` (SRC-C.1).

        Raises:
            ValueError: If the session's time zone is not UTC, or the table
                already has an `arrival_ts` column or the policy's temporary
                on-time column.
            KeyError: If the time column is not in the table.
            TypeError: If the time column has the wrong type.

        The Spark job stops if a row's time column is null, or if the
        subclass's own row checks fail.
        """
        check_utc_session(table.sparkSession)
        check_column_type(table, self._time_column, self.time_column_type)
        for added_column in (ARRIVAL_COLUMN, _ON_TIME_COLUMN):
            if added_column in table.columns:
                raise ValueError(f"the table already has an {added_column} column")
        time_value = F.col(self._time_column)
        null_message = F.lit(
            f"{self._time_column} is null for a row of {self._source_name}"
        )
        on_time_arrival = F.when(
            time_value.isNull(), F.raise_error(null_message)
        ).otherwise(self.get_file_time(time_value))
        with_arrival = (
            table.withColumn(_ON_TIME_COLUMN, on_time_arrival)
            .withColumn(ARRIVAL_COLUMN, self._delay_late_files(F.col(_ON_TIME_COLUMN)))
            .drop(_ON_TIME_COLUMN)
        )
        return keep_arrivals_in_window(with_arrival, self._scenario)


@dataclass(frozen=True)
class FileCounts:
    """The rows, original rows, files and late files of a source table.

    Attributes:
        row_count: Every row, resent copies included.
        original_count: The distinct IDs: each row's first copy.
        file_count: The on-time files of the original rows.
        late_file_count: Those files whose rows arrived later than on time.
    """

    row_count: int
    original_count: int
    file_count: int
    late_file_count: int


class LateFilePolicy(ArrivalPolicy):
    """An arrival policy where a share of the files arrive late.

    Whether a file is late is drawn once per file, keyed on its on-time arrival
    (the temporary column `assign_arrival` adds), so every row of a file is late
    together, and the same files are late on every run (SRC-C.4). The source's
    name is in the salt, so each source has its own late files.
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        source_name: str,
        time_column: str,
        late_share: float,
    ) -> None:
        """Create the policy of one source.

        Args:
            scenario: The run's settings: its seed and `end_date`.
            calendar: US Eastern business days and hours.
            source_name: The source, such as `gateway_authorizations`.
            time_column: The column whose value sets each row's file.
            late_share: The share of files that arrive late, from 0 to 1.

        Raises:
            TypeError: If `late_share` is not a number.
            ValueError: If `source_name` is invalid, or `late_share` is not from
                0 to 1.
        """
        super().__init__(scenario, calendar, source_name, time_column)
        check_share(late_share, "late_share")
        self._late_share = late_share
        self._random_values = RandomValueGenerator(scenario)

    def count_files(self, table: DataFrame, id_column: str) -> FileCounts:
        """Count a source table's rows, original rows, files and late files.

        A file is the on-time arrival of the original rows; it is late if its
        rows arrived at another time. A resent copy arrives after its original,
        so each ID's earliest arrival is the original's. It runs one Spark job.

        The late files are counted among the files arriving by `end_date`: a
        file near the window's end whose late arrival falls after it is
        dropped, so it is counted neither as late nor as a file. Over the
        spec's 24 months this is negligible; on a short window the count is a
        little low.

        Args:
            table: A source table with its `arrival_ts`, as
                `SourceGenerator.build_source_table` returns it.
            id_column: The column that identifies a row's copies, such as
                `capture_id`.

        Returns:
            The counts, each 0 for an empty table.

        Raises:
            KeyError: If `table` lacks `id_column`, the time column or
                `arrival_ts`.
            TypeError: If one of those columns has another type.
        """
        check_column_type(table, id_column, StringType)
        check_column_type(table, self._time_column, self.time_column_type)
        check_column_type(table, ARRIVAL_COLUMN, TimestampType)
        originals = table.groupBy(id_column).agg(
            F.min(ARRIVAL_COLUMN).alias("original_arrival"),
            F.min(self._time_column).alias("original_time"),
            F.count(F.lit(1)).alias("row_count"),
        )
        on_time_arrival = self.get_file_time(F.col("original_time"))
        is_late = F.col("original_arrival") != on_time_arrival
        counts = originals.agg(
            F.coalesce(F.sum("row_count"), F.lit(0)).alias("row_count"),
            F.count(F.lit(1)).alias("original_count"),
            F.count_distinct(on_time_arrival).alias("file_count"),
            F.count_distinct(F.when(is_late, on_time_arrival)).alias("late_file_count"),
        ).collect()[0]
        return FileCounts(
            row_count=int(counts.row_count),
            original_count=int(counts.original_count),
            file_count=int(counts.file_count),
            late_file_count=int(counts.late_file_count),
        )

    @abstractmethod
    def _get_late_arrival(self, on_time_arrival: Column) -> Column:
        """Get the arrival time of a file that is late.

        Args:
            on_time_arrival: The on-time arrival column. Any draw is keyed on
                the temporary on-time column, which holds the same value.

        Returns:
            A UTC `timestamp` column expression.
        """

    def _delay_late_files(self, on_time_arrival: Column) -> Column:
        """Get the arrival time once the late files are delayed.

        Args:
            on_time_arrival: The on-time arrival column. The draw is keyed on
                the temporary on-time column, which holds the same value.

        Returns:
            A UTC `timestamp` column expression.
        """
        late_draw = self._random_values.draw_uniform(
            _ON_TIME_COLUMN, f"{self._source_name}_late_file"
        )
        return F.when(
            late_draw < self._late_share, self._get_late_arrival(on_time_arrival)
        ).otherwise(on_time_arrival)


class HourlyFiles(LateFilePolicy):
    """One file per hour, arriving 5 minutes after the hour it covers (SRC-F.1).

    Used by the four gateway sources. A late file arrives 1 to 48 whole hours
    late (SRC-B.5); its rows join the file of the hour it arrives in.

    Example:
        policy = HourlyFiles(
            scenario, calendar, "gateway_authorizations", "event_ts", 0.005
        )
        with_arrival = policy.assign_arrival(authorizations)
    """

    @property
    def time_column_type(self) -> type[DataType]:
        """The time column is a timestamp, such as `event_ts`."""
        return TimestampType

    def get_file_time(self, time_value: Column) -> Column:
        """Get the start of the row's hour plus 1 h 05 min.

        Args:
            time_value: The row's UTC timestamp.

        Returns:
            A UTC `timestamp` column expression.
        """
        hour_start = F.unix_seconds(F.date_trunc("hour", time_value))
        return F.timestamp_seconds(hour_start + HOURLY_FILE_DELAY_SECONDS)

    def _get_late_arrival(self, on_time_arrival: Column) -> Column:
        """Get the on-time arrival plus 1 to 48 whole hours.

        Args:
            on_time_arrival: The on-time arrival column.

        Returns:
            A UTC `timestamp` column expression.
        """
        late_hours = self._random_values.draw_integer(
            _ON_TIME_COLUMN, f"{self._source_name}_late_hours", *LATE_HOURLY_FILE_HOURS
        )
        return F.timestamp_seconds(
            F.unix_seconds(on_time_arrival) + late_hours * SECONDS_PER_HOUR
        )


class WorkingHourFiles(HourlyFiles):
    """One file per working hour, 8:00 to 20:00 US Eastern on business days.

    Used by the case actions (SRC-F.1). A file arrives 5 minutes after the hour
    it covers; a late one arrives with the next business day's first file, at
    9:05 US Eastern (SRC-B.5). A row outside working hours has no file, so it
    stops the job.
    """

    def get_file_time(self, time_value: Column) -> Column:
        """Get the end of the row's hour plus 5 minutes, checking working hours.

        Args:
            time_value: The row's UTC timestamp.

        Returns:
            A UTC `timestamp` column expression.
        """
        outside_message = F.concat(
            F.lit(f"{self._time_column} "),
            time_value.cast("string"),
            F.lit(
                " is outside working hours (8:00 to 20:00 US Eastern on business "
                f"days) for {self._source_name}"
            ),
        )
        return F.when(
            ~self._calendar.is_in_working_hours(time_value),
            F.raise_error(outside_message),
        ).otherwise(super().get_file_time(time_value))

    def _get_late_arrival(self, on_time_arrival: Column) -> Column:
        """Get 9:05 US Eastern on the next business day.

        Args:
            on_time_arrival: The on-time arrival column, at most 20:05 US
                Eastern on a business day.

        Returns:
            A UTC `timestamp` column expression.
        """
        next_business_day = self._calendar.add_business_days(
            self._calendar.get_eastern_date(on_time_arrival), 1
        )
        return self._calendar.build_utc_timestamp(
            next_business_day, NEXT_MORNING_FILE_SECONDS
        )


class BusinessDayFiles(LateFilePolicy):
    """One file per business day, arriving at a fixed UTC hour on that day.

    Used by the settlement files, at 10:00 UTC on the settlement date (SRC-F.1).
    A late file arrives one business day later, at the same hour (SRC-B.5,
    SRC-T.4). A weekend date stops the job.
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        source_name: str,
        time_column: str,
        late_share: float,
        arrival_hour: int,
    ) -> None:
        """Create the policy of one source.

        Args:
            scenario: The run's settings: its seed and `end_date`.
            calendar: US Eastern business days and hours.
            source_name: The source, such as `settlement_files`.
            time_column: The date column that sets each row's file, such as
                `settlement_date`.
            late_share: The share of files that arrive late, from 0 to 1.
            arrival_hour: The UTC hour the file arrives, from 0 to 23.

        Raises:
            TypeError: If `late_share` is not a number or `arrival_hour` is not
                a whole number.
            ValueError: If `source_name` is invalid, `late_share` is not from 0
                to 1, or `arrival_hour` is not from 0 to 23.
        """
        super().__init__(scenario, calendar, source_name, time_column, late_share)
        _check_hour(arrival_hour, "arrival_hour")
        self._arrival_hour = arrival_hour

    @property
    def time_column_type(self) -> type[DataType]:
        """The time column is a date, such as `settlement_date`."""
        return DateType

    def get_file_time(self, time_value: Column) -> Column:
        """Get the arrival hour on the row's date, checking it is a business day.

        Args:
            time_value: The row's date.

        Returns:
            A UTC `timestamp` column expression.
        """
        weekend_message = F.concat(
            F.lit(f"{self._time_column} "),
            time_value.cast("string"),
            F.lit(f" is not a business day for {self._source_name}"),
        )
        return F.when(
            ~self._calendar.is_business_day(time_value), F.raise_error(weekend_message)
        ).otherwise(_build_utc_hour(time_value, self._arrival_hour))

    def _get_late_arrival(self, on_time_arrival: Column) -> Column:
        """Get the arrival hour on the next business day.

        Args:
            on_time_arrival: The on-time arrival column.

        Returns:
            A UTC `timestamp` column expression.
        """
        next_business_day = self._calendar.add_business_days(
            F.to_date(on_time_arrival), LATE_BUSINESS_DAY_FILE_DAYS
        )
        return _build_utc_hour(next_business_day, self._arrival_hour)


class NetworkBatchFiles(ArrivalPolicy):
    """One file per network batch, at fixed UTC hours (SRC-F.1).

    Dispute notifications come in batches at 14, 16, 18 and 20 UTC on business
    days; early alerts at 2, 8, 14 and 20 UTC every day. A row goes into the
    first batch at or after its time. Batches are never late.

    Example:
        policy = NetworkBatchFiles(
            scenario, calendar, "early_alerts", "alert_ts", [2, 8, 14, 20],
            is_business_days_only=False,
        )
        alerts = alerts.withColumn("alert_ts", policy.get_batch_time(F.col("event_ts")))
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        source_name: str,
        time_column: str,
        batch_hours: Sequence[int],
        is_business_days_only: bool,
    ) -> None:
        """Create the policy of one source.

        Args:
            scenario: The run's settings: its `end_date`.
            calendar: US Eastern business days and hours.
            source_name: The source, such as `dispute_notifications`.
            time_column: The timestamp column that sets each row's batch, such
                as `received_ts`.
            batch_hours: The UTC hours of the batches, each from 0 to 23, with
                no repeats.
            is_business_days_only: Whether batches run only on business days.
                Their hours must then be from 5 to 23 UTC, so each batch falls
                on the US Eastern date of its UTC date, and the UTC date's
                weekday is the business day's (SRC-C.6).

        Raises:
            TypeError: If an hour is not a whole number.
            ValueError: If `source_name` is invalid, or `batch_hours` is empty,
                has an hour outside 0 to 23, repeats an hour, or has an hour
                before 5 with `is_business_days_only`.
        """
        super().__init__(scenario, calendar, source_name, time_column)
        if (
            isinstance(batch_hours, str)
            or not isinstance(batch_hours, Sequence)
            or not batch_hours
            or len(set(batch_hours)) != len(batch_hours)
        ):
            raise ValueError(
                f"batch_hours must be distinct hours from 0 to 23, got {batch_hours!r}"
            )
        for batch_hour in batch_hours:
            _check_hour(batch_hour, "batch_hours")
        if is_business_days_only and min(batch_hours) < FIRST_SAME_DATE_HOUR:
            raise ValueError(
                "with is_business_days_only, batch_hours must be from "
                f"{FIRST_SAME_DATE_HOUR} to 23, so each batch is on its US Eastern "
                f"date, got {list(batch_hours)}"
            )
        self._batch_hours = sorted(batch_hours)
        self._is_business_days_only = is_business_days_only

    @property
    def time_column_type(self) -> type[DataType]:
        """The time column is a timestamp, such as `received_ts`."""
        return TimestampType

    def get_batch_time(self, timestamp: Column) -> Column:
        """Get the first batch time at or after a timestamp.

        A timestamp after the day's last batch goes to the next day's first one.
        With `is_business_days_only`, a weekend batch moves to Monday's first.

        Args:
            timestamp: Column of UTC timestamps.

        Returns:
            A UTC `timestamp` column expression; null if `timestamp` is null.

        The formula reads the timestamp many times, so it is written once: the
        resend trap applies it to a time built with it, and the plan would
        otherwise grow with the square of the reads.
        """
        return evaluate_once(timestamp, self._build_batch_time)

    def _build_batch_time(self, timestamp: Column) -> Column:
        """Build the batch time formula of `get_batch_time`.

        Args:
            timestamp: Column of UTC timestamps.

        Returns:
            A UTC `timestamp` column expression; null if `timestamp` is null.
        """
        on_date = F.to_date(timestamp)
        first_hour = self._batch_hours[0]
        next_day_batch = _build_utc_hour(F.date_add(on_date, 1), first_hour)
        batch_time = next_day_batch
        for batch_hour in reversed(self._batch_hours):
            same_day_batch = _build_utc_hour(on_date, batch_hour)
            batch_time = F.when(timestamp <= same_day_batch, same_day_batch).otherwise(
                batch_time
            )
        if not self._is_business_days_only:
            return batch_time
        batch_date = F.to_date(batch_time)
        # The calendar stops the job on a null date, so a null is returned first.
        return (
            F.when(timestamp.isNull(), F.lit(None).cast("timestamp"))
            .when(self._calendar.is_business_day(batch_date), batch_time)
            .otherwise(
                _build_utc_hour(
                    self._calendar.roll_to_business_day(batch_date), first_hour
                )
            )
        )

    def get_file_time(self, time_value: Column) -> Column:
        """Get the batch time of the row's timestamp.

        Args:
            time_value: The row's UTC timestamp.

        Returns:
            A UTC `timestamp` column expression.
        """
        return self.get_batch_time(time_value)


class NextDayFiles(ArrivalPolicy):
    """One file per day, arriving the next day at a fixed UTC hour (SRC-F.1).

    Used by the merchants (05:00 UTC) and the merchant balances (06:00 UTC).
    These files are never late.
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        source_name: str,
        time_column: str,
        arrival_hour: int,
    ) -> None:
        """Create the policy of one source.

        Args:
            scenario: The run's settings: its `end_date`.
            calendar: US Eastern business days and hours.
            source_name: The source, such as `merchant_balances`.
            time_column: The date column of the day the file covers, such as
                `balance_date`.
            arrival_hour: The UTC hour the file arrives the next day, from 0
                to 23.

        Raises:
            TypeError: If `arrival_hour` is not a whole number.
            ValueError: If `source_name` is invalid, or `arrival_hour` is not
                from 0 to 23.
        """
        super().__init__(scenario, calendar, source_name, time_column)
        _check_hour(arrival_hour, "arrival_hour")
        self._arrival_hour = arrival_hour

    @property
    def time_column_type(self) -> type[DataType]:
        """The time column is a date, such as `balance_date`."""
        return DateType

    def get_file_time(self, time_value: Column) -> Column:
        """Get the arrival hour on the day after the row's date.

        Args:
            time_value: The row's date.

        Returns:
            A UTC `timestamp` column expression.
        """
        return _build_utc_hour(F.date_add(time_value, 1), self._arrival_hour)


def keep_arrivals_in_window(table: DataFrame, scenario: GenerationScenario) -> DataFrame:
    """Drop the rows that arrive after the history window ends (SRC-C.1).

    Args:
        table: Rows with an `arrival_ts` column.
        scenario: The run's settings: its `end_date`.

    Returns:
        `table` without the rows arriving after `end_date` (from 00:00 UTC the
        next day).

    Raises:
        KeyError: If `arrival_ts` is not in the table.
        TypeError: If `arrival_ts` is not a timestamp.
    """
    check_column_type(table, ARRIVAL_COLUMN, TimestampType)
    end_of_window = datetime.combine(
        scenario.end_date + timedelta(days=1), time.min, tzinfo=UTC
    )
    return table.where(
        F.col(ARRIVAL_COLUMN) < F.timestamp_seconds(F.lit(int(end_of_window.timestamp())))
    )


def _check_hour(hour: int, setting_name: str) -> None:
    """Check that an hour is a whole number from 0 to 23.

    Args:
        hour: The hour to check.
        setting_name: The setting it comes from, for the message.

    Raises:
        TypeError: If the hour is not a whole number; `True` and `False` are
            rejected too.
        ValueError: If the hour is not from 0 to 23.
    """
    if isinstance(hour, bool) or not isinstance(hour, int):
        raise TypeError(f"{setting_name} must hold whole numbers, got {hour!r}")
    if not 0 <= hour <= 23:
        raise ValueError(f"{setting_name} must be from 0 to 23, got {hour}")


def _build_utc_hour(on_date: Column, hour: int) -> Column:
    """Build the UTC timestamp of a whole hour on a date.

    Args:
        on_date: Column of dates.
        hour: The UTC hour, from 0 to 23.

    Returns:
        A `timestamp` column expression.
    """
    return F.timestamp_seconds(
        # bigint, so dates from 2038 don't overflow a 32-bit int.
        F.unix_date(on_date).cast("bigint") * SECONDS_PER_DAY + hour * SECONDS_PER_HOUR
    )
