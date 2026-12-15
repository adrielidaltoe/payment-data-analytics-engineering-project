"""Builds each source's generator with its delivery parts (Factory).

Each source has its own schedule, late share, traps and file format (SRC-F.1).
They are set in one place: `SOURCE_BUILDERS`, a dict from source name to a
function that builds the source's generator with the spec's settings. Each
source's task adds one builder.
"""

from collections.abc import Callable, Mapping

from corvella.generator.arrival_policy import HourlyFiles, NextDayFiles
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.data_traps import DuplicateResend
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.sources.gateway_authorizations import (
    AUTHORIZATION_ID_COLUMN,
    GatewayAuthorizationsSource,
)
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.sources.merchants import (
    EXTRACT_DATE_COLUMN,
    MERCHANTS_ARRIVAL_HOUR,
    MerchantsSource,
)
from corvella.generator.writers import JsonLinesWriter

SourceBuilder = Callable[[GenerationScenario, BusinessCalendar], SourceGenerator]
"""Builds one source's generator, with its policy, traps and writer."""


def build_merchants_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> MerchantsSource:
    """Build the merchants source: next-day files at 05:00 UTC, no traps, JSON Lines.

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The merchants source's generator.
    """
    arrival_policy = NextDayFiles(
        scenario, calendar, "merchants", EXTRACT_DATE_COLUMN, MERCHANTS_ARRIVAL_HOUR
    )
    return MerchantsSource(arrival_policy, [], JsonLinesWriter())


def build_gateway_authorizations_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> GatewayAuthorizationsSource:
    """Build the authorizations source: hourly files, resent duplicates, JSON Lines.

    0.5% of the hourly files arrive late (SRC-B.5), and 0.1% of the
    authorizations are resent in a later file (SRC-T.1).

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The gateway authorizations source's generator.
    """
    arrival_policy = HourlyFiles(
        scenario, calendar, "gateway_authorizations", "event_ts", GATEWAY_LATE_FILE_SHARE
    )
    duplicates = DuplicateResend(
        scenario,
        "gateway_authorizations",
        AUTHORIZATION_ID_COLUMN,
        GATEWAY_RESEND_SHARE,
        arrival_policy,
    )
    return GatewayAuthorizationsSource(arrival_policy, [duplicates], JsonLinesWriter())


SOURCE_BUILDERS: dict[str, SourceBuilder] = {
    "gateway_authorizations": build_gateway_authorizations_source,
    "merchants": build_merchants_source,
}
"""The builder of each source, by source name; one entry per source."""


class SourceGeneratorFactory:
    """Creates the generator of a source from its name.

    Example:
        factory = SourceGeneratorFactory(scenario, calendar)
        for source_name in factory.get_source_names():
            generator = factory.create(source_name)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        builders: Mapping[str, SourceBuilder] | None = None,
    ) -> None:
        """Create the factory of one generator run.

        Args:
            scenario: The run's settings, passed to every builder.
            calendar: US Eastern business days and hours, passed to every builder.
            builders: The builders by source name; `SOURCE_BUILDERS` if not given.
                Tests pass their own.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._builders = dict(SOURCE_BUILDERS if builders is None else builders)

    def get_source_names(self) -> list[str]:
        """List the names of the sources the factory can create, sorted."""
        return sorted(self._builders)

    def create(self, source_name: str) -> SourceGenerator:
        """Create the generator of a source, with its policy, traps and writer.

        Args:
            source_name: The source, such as `gateway_authorizations`.

        Returns:
            The source's generator.

        Raises:
            KeyError: If the source is not in the registry.
            TypeError: If the builder doesn't return a `SourceGenerator`.
            ValueError: If the builder makes a generator with another name.
        """
        if source_name not in self._builders:
            raise KeyError(
                f"source {source_name!r} is not in the registry; "
                f"its sources are {self.get_source_names()}"
            )
        generator = self._builders[source_name](self._scenario, self._calendar)
        if not isinstance(generator, SourceGenerator):
            raise TypeError(
                f"the builder for {source_name!r} returned "
                f"{type(generator).__name__}, not a SourceGenerator"
            )
        if generator.source_name != source_name:
            raise ValueError(
                f"the builder for {source_name!r} made a generator named "
                f"{generator.source_name!r}"
            )
        return generator
