import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.errors import SparkRuntimeException
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType, TimestampType

from corvella.generator.arrival_policy import HourlyFiles
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.gateway_source import GatewaySource
from corvella.generator.writers import ARRIVAL_COLUMN, JsonLinesWriter

CAPTURE_INPUT_TYPES = {"capture_id": StringType(), "capture_ts": TimestampType()}
"""The two payments columns the test source reads."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""


class TestEventsSource(GatewaySource):
    """A gateway source whose column mapping is given when it is created."""

    __test__ = False  # not a test class, despite its name

    SOURCE_NAME = "gateway_test_events"
    ID_COLUMN = "capture_id"

    def __init__(
        self, input_columns: Mapping[str, str], arrival_policy: HourlyFiles
    ) -> None:
        """Create the source with the mapping, no trap and the JSON writer."""
        self._input_columns = input_columns
        super().__init__(arrival_policy, [], JsonLinesWriter())

    @property
    def input_columns(self) -> Mapping[str, str]:
        """The mapping given."""
        return self._input_columns

    @property
    def spec_run_volume_rows(self) -> int:
        """A made-up volume."""
        return 1000


def make_captures(
    make_table: Callable[..., DataFrame],
    captures: list[tuple[str | None, str | None]],
) -> DataFrame:
    """Make payments from `(capture_id, capture_ts UTC text or None)`."""
    rows: list[dict[str, Any]] = [
        {
            "capture_id": capture_id,
            "capture_ts": None
            if capture_ts is None
            else datetime.fromisoformat(capture_ts).replace(tzinfo=UTC),
        }
        for capture_id, capture_ts in captures
    ]
    return make_table(CAPTURE_INPUT_TYPES, rows)


@pytest.fixture(scope="module")
def arrival_policy(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> HourlyFiles:
    """Return hourly files with no late file."""
    return HourlyFiles(
        month_scenario, month_calendar, "gateway_test_events", "event_ts", 0.0
    )


@pytest.fixture(scope="module")
def events_source(arrival_policy: HourlyFiles) -> TestEventsSource:
    """Return the test source reading `event_ts` from `capture_ts`."""
    return TestEventsSource(
        {"capture_id": "capture_id", "event_ts": "capture_ts"}, arrival_policy
    )


class TestGatewaySource:
    """Tests of GatewaySource, with a test subclass and hand-made payments."""

    def test_build_source_table_renames_columns(
        self, make_table: Callable[..., DataFrame], events_source: TestEventsSource
    ) -> None:
        """A file column read from another payments column takes the file's name."""
        payments = make_captures(make_table, [("cap_1", "2026-08-14 19:48:12")])

        source_table = events_source.build_source_table({"payments": payments})
        rows = source_table.select(
            "capture_id", F.date_format("event_ts", UTC_TEXT_FORMAT).alias("event_time")
        ).collect()

        assert source_table.columns == ["capture_id", "event_ts", ARRIVAL_COLUMN]
        assert [(row.capture_id, row.event_time) for row in rows] == [
            ("cap_1", "2026-08-14 19:48:12")
        ]

    def test_build_source_table_keeps_rows_with_id(
        self, make_table: Callable[..., DataFrame], events_source: TestEventsSource
    ) -> None:
        """Only the payments whose ID column is set hold an event."""
        payments = make_captures(
            make_table,
            [("cap_1", "2026-08-14 19:48:12"), (None, "2026-08-14 20:10:00")],
        )

        source_table = events_source.build_source_table({"payments": payments})

        assert [row.capture_id for row in source_table.collect()] == ["cap_1"]

    def test_build_source_table_rows_without_id_or_time_dropped(
        self, make_table: Callable[..., DataFrame], events_source: TestEventsSource
    ) -> None:
        """Payments with no event, and so no event time, don't stop the job.

        The payments are cached in one batch, as the real payment paths are:
        Spark then merges the source's ID filter with the arrival policy's and
        may compute the arrival of the rows without an event.
        """
        payments = (
            make_captures(
                make_table,
                [("cap_1", "2026-08-14 19:48:12"), (None, None), (None, None)],
            )
            .coalesce(1)
            .cache()
        )

        try:
            source_table = events_source.build_source_table({"payments": payments})
            rows = source_table.select(
                "capture_id",
                F.date_format("event_ts", UTC_TEXT_FORMAT).alias("event_time"),
            ).collect()
        finally:
            payments.unpersist()

        assert [(row.capture_id, row.event_time) for row in rows] == [
            ("cap_1", "2026-08-14 19:48:12")
        ]

    def test_build_source_table_event_without_time_raises_error(
        self, make_table: Callable[..., DataFrame], events_source: TestEventsSource
    ) -> None:
        """A payment with an event but no event time stops the job, naming both."""
        payments = make_captures(
            make_table, [("cap_1", "2026-08-14 19:48:12"), ("cap_2", None)]
        )

        with pytest.raises(
            SparkRuntimeException,
            match="event_ts is null for a row of gateway_test_events",
        ):
            events_source.build_source_table({"payments": payments}).collect()

    def test_build_source_table_missing_payments_column_raises_error(
        self, make_table: Callable[..., DataFrame], events_source: TestEventsSource
    ) -> None:
        """Payments without a column the source reads stop the job, naming it."""
        payments = make_captures(make_table, [("cap_1", "2026-08-14 19:48:12")]).drop(
            "capture_ts"
        )

        with pytest.raises(KeyError, match="the table has no capture_ts column"):
            events_source.build_source_table({"payments": payments})

    def test_init_unknown_payment_column_raises_error(
        self, arrival_policy: HourlyFiles
    ) -> None:
        """A mapping to a column the payments table doesn't have stops at creation."""
        with pytest.raises(
            KeyError,
            match="gateway_test_events maps reason to void_motive, which is not a "
            "payments column",
        ):
            TestEventsSource(
                {"capture_id": "capture_id", "reason": "void_motive"}, arrival_policy
            )

    def test_init_id_column_not_mapped_raises_error(
        self, arrival_policy: HourlyFiles
    ) -> None:
        """An ID column that is not one of the file columns stops at creation."""
        with pytest.raises(
            KeyError,
            match=re.escape(
                "gateway_test_events's ID column capture_id is not one of its "
                "columns ['event_ts']"
            ),
        ):
            TestEventsSource({"event_ts": "capture_ts"}, arrival_policy)

    def test_init_event_time_not_mapped_raises_error(
        self, arrival_policy: HourlyFiles
    ) -> None:
        """A mapping without event_ts, which sets the hourly file, stops at creation."""
        with pytest.raises(
            KeyError,
            match=re.escape(
                "gateway_test_events has no event_ts column, which sets its hourly "
                "file; its columns are ['capture_id']"
            ),
        ):
            TestEventsSource({"capture_id": "capture_id"}, arrival_policy)

    @pytest.mark.parametrize("constant_name", ["SOURCE_NAME", "ID_COLUMN"])
    def test_init_class_constant_missing_raises_error(
        self,
        arrival_policy: HourlyFiles,
        monkeypatch: pytest.MonkeyPatch,
        constant_name: str,
    ) -> None:
        """A gateway class without SOURCE_NAME or ID_COLUMN stops at creation."""
        monkeypatch.delattr(TestEventsSource, constant_name)

        with pytest.raises(
            TypeError,
            match=f"TestEventsSource doesn't set the class constant {constant_name}, "
            "which every gateway source needs",
        ):
            TestEventsSource(
                {"capture_id": "capture_id", "event_ts": "capture_ts"}, arrival_policy
            )

    def test_summarize_source_table_title_from_source_name(
        self, make_table: Callable[..., DataFrame], events_source: TestEventsSource
    ) -> None:
        """The report's title and volume line come from the source."""
        payments = make_captures(make_table, [("cap_1", "2026-08-14 19:48:12")])
        source_table = events_source.build_source_table({"payments": payments})

        report = events_source.summarize_source_table(
            source_table, {"payments": payments}
        )

        assert report.title == "gateway test events source report"
        assert report.info_lines == (
            "rows over the history: 1 (SRC-V.1 about 1,000 on the spec's window)",
        )
