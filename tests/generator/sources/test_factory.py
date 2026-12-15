import re
from collections.abc import Mapping
from datetime import date

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from corvella.generator.arrival_policy import HourlyFiles, NextDayFiles
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.data_traps import DuplicateResend
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.sources.factory import (
    SOURCE_BUILDERS,
    SourceBuilder,
    SourceGeneratorFactory,
)
from corvella.generator.sources.gateway_authorizations import (
    GatewayAuthorizationsSource,
)
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.sources.merchants import MerchantsSource
from corvella.generator.writers import JsonLinesWriter

SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's settings."""


class NamedSource(SourceGenerator):
    """A minimal source whose name is given when it is created."""

    def __init__(self, name: str, arrival_policy: HourlyFiles) -> None:
        """Create the source named `name`, with no trap and the JSON writer."""
        self._name = name
        super().__init__(arrival_policy, [], JsonLinesWriter())

    @property
    def source_name(self) -> str:
        """The name given."""
        return self._name

    @property
    def columns(self) -> StructType:
        """Not used by these tests."""
        raise NotImplementedError

    @property
    def order_columns(self) -> tuple[str, ...]:
        """Not used by these tests."""
        raise NotImplementedError

    @property
    def input_entities(self) -> tuple[str, ...]:
        """Not used by these tests."""
        raise NotImplementedError

    def _select_source_table(
        self, generator_tables: Mapping[str, DataFrame]
    ) -> DataFrame:
        """Not used by these tests."""
        raise NotImplementedError


def make_builder(name: str) -> SourceBuilder:
    """Make a builder of a `NamedSource` called `name`, with hourly files."""

    def build_source(
        scenario: GenerationScenario, calendar: BusinessCalendar
    ) -> SourceGenerator:
        return NamedSource(
            name, HourlyFiles(scenario, calendar, "test_events", "event_ts", 0.0)
        )

    return build_source


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


class TestSourceGeneratorFactory:
    """Tests of SourceGeneratorFactory, with a fake registry."""

    def test_create_known_source_returns_wired_generator(
        self, calendar: BusinessCalendar
    ) -> None:
        factory = SourceGeneratorFactory(
            SCENARIO, calendar, {"test_events": make_builder("test_events")}
        )
        generator = factory.create("test_events")
        assert generator.source_name == "test_events"
        assert isinstance(generator.arrival_policy, HourlyFiles)
        assert generator.traps == ()
        assert isinstance(generator.writer, JsonLinesWriter)

    def test_create_unknown_source_raises_error(self, calendar: BusinessCalendar) -> None:
        factory = SourceGeneratorFactory(
            SCENARIO, calendar, {"test_events": make_builder("test_events")}
        )
        with pytest.raises(
            KeyError,
            match=re.escape(
                "source 'gateway_auth' is not in the registry; "
                "its sources are ['test_events']"
            ),
        ):
            factory.create("gateway_auth")

    def test_create_builder_with_wrong_name_raises_error(
        self, calendar: BusinessCalendar
    ) -> None:
        factory = SourceGeneratorFactory(
            SCENARIO, calendar, {"gateway_captures": make_builder("gateway_voids")}
        )
        with pytest.raises(
            ValueError,
            match="the builder for 'gateway_captures' made a generator named "
            "'gateway_voids'",
        ):
            factory.create("gateway_captures")

    def test_create_builder_returning_other_type_raises_error(
        self, calendar: BusinessCalendar
    ) -> None:
        def build_nothing(
            scenario: GenerationScenario, calendar: BusinessCalendar
        ) -> SourceGenerator:
            return None  # type: ignore[return-value]  # the mistake under test

        factory = SourceGeneratorFactory(SCENARIO, calendar, {"merchants": build_nothing})
        with pytest.raises(
            TypeError,
            match="the builder for 'merchants' returned NoneType, not a SourceGenerator",
        ):
            factory.create("merchants")

    def test_get_source_names_returns_sorted_names(
        self, calendar: BusinessCalendar
    ) -> None:
        factory = SourceGeneratorFactory(
            SCENARIO,
            calendar,
            {"voids": make_builder("voids"), "captures": make_builder("captures")},
        )
        assert factory.get_source_names() == ["captures", "voids"]

    def test_default_registry_has_merchants_and_authorizations(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1, SRC-B.5, SRC-T.1: the registry builds the merchants source with
        next-day files and no traps, and the authorizations source with hourly
        files 0.5% late and 0.1% resent duplicates, both with the JSON Lines
        writer."""
        factory = SourceGeneratorFactory(SCENARIO, calendar)

        merchants = factory.create("merchants")
        authorizations = factory.create("gateway_authorizations")

        assert list(SOURCE_BUILDERS) == ["gateway_authorizations", "merchants"]
        assert factory.get_source_names() == ["gateway_authorizations", "merchants"]
        assert isinstance(merchants, MerchantsSource)
        assert isinstance(merchants.arrival_policy, NextDayFiles)
        assert merchants.traps == ()
        assert isinstance(merchants.writer, JsonLinesWriter)
        assert isinstance(authorizations, GatewayAuthorizationsSource)
        assert isinstance(authorizations.arrival_policy, HourlyFiles)
        assert authorizations.arrival_policy._late_share == GATEWAY_LATE_FILE_SHARE
        assert len(authorizations.traps) == 1
        assert isinstance(authorizations.traps[0], DuplicateResend)
        assert authorizations.traps[0]._resend_share == GATEWAY_RESEND_SHARE
        assert authorizations.traps[0]._arrival_policy is authorizations.arrival_policy
        assert isinstance(authorizations.writer, JsonLinesWriter)
