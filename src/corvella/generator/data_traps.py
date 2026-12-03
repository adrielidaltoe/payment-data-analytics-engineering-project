"""Data quality traps: defects put in a source's rows on purpose (SRC-T).

Real sources send flawed data, and the pipeline must catch it. Each trap adds
one kind of defect to a source's rows after they get their `arrival_ts` and
before they are written, so silver's checks have something to catch. Each
trap is one class (Strategy); a source runs its traps in order.
"""

from abc import ABC, abstractmethod

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType, TimestampType

from corvella.generator.arrival_policy import (
    SECONDS_PER_HOUR,
    ArrivalPolicy,
    WorkingHourFiles,
    keep_arrivals_in_window,
)
from corvella.generator.core.checks import (
    check_column_type,
    check_lowercase_name,
    check_share,
    check_utc_session,
)
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario
from corvella.generator.writers import ARRIVAL_COLUMN

RESEND_DELAY_HOURS = (1, 24)
"""A duplicate is resent 1 to 24 whole hours after the original arrived (SRC-T.1)."""


class DataQualityTrap(ABC):
    """Adds one kind of defect to a source's rows."""

    @abstractmethod
    def apply(self, table: DataFrame) -> DataFrame:
        """Add the defect to a source's rows.

        Args:
            table: The source's rows, with their `arrival_ts`.

        Returns:
            The rows with the defect added, with the same columns.
        """


class DuplicateResend(DataQualityTrap):
    """Sends a share of the events a second time, in a later file (SRC-T.1).

    The copy has the same ID and the same values as its event; only its
    `arrival_ts` differs. The source resends the event 1 to 24 whole hours
    after the original arrived, and the copy goes into the file the source's
    arrival policy gives an event sent at that time. Which events are copied,
    and how many hours later, are drawn keyed on the event's ID, so the same
    events are copied on every run (SRC-C.4) and each source copies its own.

    Example:
        policy = HourlyFiles(
            scenario, calendar, "gateway_authorizations", "event_ts", 0.005
        )
        duplicates = DuplicateResend(
            scenario, "gateway_authorizations", "authorization_id", 0.001, policy
        )
        with_duplicates = duplicates.apply(policy.assign_arrival(authorizations))
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        source_name: str,
        id_column: str,
        resend_share: float,
        arrival_policy: ArrivalPolicy,
    ) -> None:
        """Create the trap of one source.

        Args:
            scenario: The run's settings: its seed and `end_date`.
            source_name: The source, such as `gateway_authorizations`: lowercase
                letters, digits and `_`. It makes each source copy different
                events.
            id_column: The column that identifies each event, such as
                `authorization_id`.
            resend_share: The share of events sent twice, from 0 to 1.
            arrival_policy: The source's arrival policy, which places each copy
                in its file. It must read a timestamp and have a file for any
                time, so not `WorkingHourFiles`.

        Raises:
            TypeError: If `resend_share` is not a number, the policy reads a
                date, or the policy is `WorkingHourFiles`.
            ValueError: If `source_name` is invalid, or `resend_share` is not
                from 0 to 1.
        """
        check_lowercase_name(source_name, "source_name")
        check_share(resend_share, "resend_share")
        if arrival_policy.time_column_type is not TimestampType:
            raise TypeError(
                "DuplicateResend needs an arrival policy that reads a timestamp, "
                f"got {type(arrival_policy).__name__}"
            )
        if isinstance(arrival_policy, WorkingHourFiles):
            raise TypeError(
                "DuplicateResend can't use WorkingHourFiles: a resend outside "
                "working hours has no file"
            )
        self._scenario = scenario
        self._source_name = source_name
        self._id_column = id_column
        self._resend_share = resend_share
        self._arrival_policy = arrival_policy
        self._random_values = RandomValueGenerator(scenario)

    def apply(self, table: DataFrame) -> DataFrame:
        """Add a later copy of `resend_share` of the events.

        Args:
            table: The source's rows, with the ID column (a string) and their
                `arrival_ts`.

        Returns:
            Every row of `table`, plus one copy of each event picked. A copy
            arriving after `end_date` is dropped (SRC-C.1).

        Raises:
            ValueError: If the session's time zone is not UTC.
            KeyError: If the ID column or `arrival_ts` is not in the table.
            TypeError: If the ID column is not a string or `arrival_ts` not a
                timestamp.

        The Spark job stops if a row's ID is null, or if a copied event's
        `arrival_ts` is null. Only the copied events are checked here, since a
        null copy would otherwise be dropped without a word; the file writer
        stops the job on a null `arrival_ts` in any row.
        """
        check_utc_session(table.sparkSession)
        check_column_type(table, self._id_column, StringType)
        check_column_type(table, ARRIVAL_COLUMN, TimestampType)
        resend_draw = self._random_values.draw_uniform(
            self._id_column, f"{self._source_name}_duplicate"
        )
        delay_hours = self._random_values.draw_integer(
            self._id_column, f"{self._source_name}_duplicate_hours", *RESEND_DELAY_HOURS
        )
        original_arrival = F.col(ARRIVAL_COLUMN)
        null_message = F.lit(f"{ARRIVAL_COLUMN} is null for a row of {self._source_name}")
        resend_time = F.when(
            original_arrival.isNull(), F.raise_error(null_message)
        ).otherwise(
            F.timestamp_seconds(
                F.unix_seconds(original_arrival) + delay_hours * SECONDS_PER_HOUR
            )
        )
        copies = table.where(resend_draw < self._resend_share).withColumn(
            ARRIVAL_COLUMN, self._arrival_policy.get_file_time(resend_time)
        )
        return table.unionByName(keep_arrivals_in_window(copies, self._scenario))
