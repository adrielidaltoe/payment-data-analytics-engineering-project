"""Builds each source's generator with its delivery parts (Factory).

Each source has its own schedule, late share, traps and file format (SRC-F.1).
They are set in one place: `SOURCE_BUILDERS`, a dict from source name to a
function that builds the source's generator with the spec's settings. Each
source's task adds one builder; the gateway sources share `build_gateway_source`.
"""

from collections.abc import Callable, Mapping
from functools import partial

from corvella.generator.arrival_policy import (
    BusinessDayFiles,
    HourlyFiles,
    NetworkBatchFiles,
    NextDayFiles,
    WorkingHourFiles,
)
from corvella.generator.business_rules.alerts import ALERT_BATCH_HOURS
from corvella.generator.business_rules.disputes import DISPUTE_BATCH_HOURS
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.data_traps import DuplicateResend
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.sources.case_actions import (
    ACTION_TIME_COLUMN,
    CASE_ACTION_LATE_FILE_SHARE,
    CaseActionsSource,
)
from corvella.generator.sources.dispute_notifications import (
    NOTIFICATION_RESEND_SHARE,
    RECEIVED_TIME_COLUMN,
    DisputeNotificationsSource,
)
from corvella.generator.sources.early_alerts import ALERT_TIME_COLUMN, EarlyAlertsSource
from corvella.generator.sources.gateway_authorizations import (
    GatewayAuthorizationsSource,
)
from corvella.generator.sources.gateway_captures import GatewayCapturesSource
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.sources.gateway_refunds import GatewayRefundsSource
from corvella.generator.sources.gateway_source import EVENT_TIME_COLUMN, GatewaySource
from corvella.generator.sources.gateway_voids import GatewayVoidsSource
from corvella.generator.sources.merchant_balances import (
    BALANCE_DATE_COLUMN,
    MERCHANT_BALANCES_ARRIVAL_HOUR,
    MerchantBalancesSource,
)
from corvella.generator.sources.merchants import (
    EXTRACT_DATE_COLUMN,
    MERCHANTS_ARRIVAL_HOUR,
    MerchantsSource,
)
from corvella.generator.sources.settlement_files import (
    SETTLEMENT_ARRIVAL_HOUR,
    SETTLEMENT_LATE_FILE_SHARE,
    SETTLEMENT_TIME_COLUMN,
    SettlementFilesSource,
)
from corvella.generator.writers import CsvWriter, JsonLinesWriter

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


def build_merchant_balances_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> MerchantBalancesSource:
    """Build the merchant balances source: next-day files at 06:00 UTC, no traps, CSV.

    The ledger's daily file is never late, and the spec gives it no trap
    (SRC-F.1).

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The merchant balances source's generator.
    """
    arrival_policy = NextDayFiles(
        scenario,
        calendar,
        "merchant_balances",
        BALANCE_DATE_COLUMN,
        MERCHANT_BALANCES_ARRIVAL_HOUR,
    )
    return MerchantBalancesSource(arrival_policy, [], CsvWriter())


def build_early_alerts_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> EarlyAlertsSource:
    """Build the early alerts source: network batches every day, no traps, JSON Lines.

    The networks send alerts at 02:00, 08:00, 14:00 and 20:00 UTC, every day
    (SRC-F.1), the hours the alerts business rule draws its times from. Batches
    are never late, and the spec gives the source no trap.

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The early alerts source's generator.
    """
    arrival_policy = NetworkBatchFiles(
        scenario,
        calendar,
        "early_alerts",
        ALERT_TIME_COLUMN,
        ALERT_BATCH_HOURS,
        is_business_days_only=False,
    )
    return EarlyAlertsSource(arrival_policy, [], JsonLinesWriter())


def build_dispute_notifications_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> DisputeNotificationsSource:
    """Build the dispute notifications source: network batches, resends, JSON Lines.

    The networks send dispute notices at 14:00, 16:00, 18:00 and 20:00 UTC on
    business days (SRC-F.1, SRC-6.5), the hours the dispute rules draw their
    times from. Batches are never late; 0.5% of the notices are resent in a
    later batch, keyed on `notification_id` (SRC-T.1).

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The dispute notifications source's generator.
    """
    arrival_policy = NetworkBatchFiles(
        scenario,
        calendar,
        "dispute_notifications",
        RECEIVED_TIME_COLUMN,
        DISPUTE_BATCH_HOURS,
        is_business_days_only=True,
    )
    duplicates = DuplicateResend(
        scenario,
        "dispute_notifications",
        "notification_id",
        NOTIFICATION_RESEND_SHARE,
        arrival_policy,
    )
    return DisputeNotificationsSource(
        scenario, arrival_policy, [duplicates], JsonLinesWriter()
    )


def build_case_actions_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> CaseActionsSource:
    """Build the case actions source: working-hour files, 1% late, JSON Lines.

    The case system sends one file per working hour, 8:00 to 20:00 US Eastern on
    business days, 5 minutes after the hour (SRC-F.1); 1% of the files arrive
    with the next business day's first file (SRC-B.5). No trap uses this source.

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The case actions source's generator.
    """
    arrival_policy = WorkingHourFiles(
        scenario,
        calendar,
        "case_actions",
        ACTION_TIME_COLUMN,
        CASE_ACTION_LATE_FILE_SHARE,
    )
    return CaseActionsSource(arrival_policy, [], JsonLinesWriter())


def build_settlement_source(
    scenario: GenerationScenario, calendar: BusinessCalendar
) -> SettlementFilesSource:
    """Build the settlement source: business-day files at 10:00 UTC, 2% late, CSV.

    The acquirer sends one file per business day, at 10:00 UTC on the
    settlement date (SRC-F.1); 2% of them arrive one business day late
    (SRC-B.5, SRC-T.4). The adjustments are lines the source builds, not a
    trap run after the arrival policy (task 22, decision A1).

    Args:
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The settlement source's generator.
    """
    arrival_policy = BusinessDayFiles(
        scenario,
        calendar,
        "settlement_files",
        SETTLEMENT_TIME_COLUMN,
        SETTLEMENT_LATE_FILE_SHARE,
        SETTLEMENT_ARRIVAL_HOUR,
    )
    return SettlementFilesSource(scenario, calendar, arrival_policy, [], CsvWriter())


def build_gateway_source(
    source_class: type[GatewaySource],
    scenario: GenerationScenario,
    calendar: BusinessCalendar,
) -> GatewaySource:
    """Build a gateway source: hourly files, resent duplicates, JSON Lines.

    Every gateway source is delivered the same way (SRC-F.1): 0.5% of its
    hourly files arrive late (SRC-B.5), and 0.1% of its events are resent in a
    later file, keyed on its ID column (SRC-T.1).

    Args:
        source_class: The gateway source, such as `GatewayCapturesSource`; its
            `SOURCE_NAME` and `ID_COLUMN` set the policy's and the trap's names.
        scenario: The run's settings.
        calendar: US Eastern business days and hours.

    Returns:
        The gateway source's generator.
    """
    arrival_policy = HourlyFiles(
        scenario,
        calendar,
        source_class.SOURCE_NAME,
        EVENT_TIME_COLUMN,
        GATEWAY_LATE_FILE_SHARE,
    )
    duplicates = DuplicateResend(
        scenario,
        source_class.SOURCE_NAME,
        source_class.ID_COLUMN,
        GATEWAY_RESEND_SHARE,
        arrival_policy,
    )
    return source_class(arrival_policy, [duplicates], JsonLinesWriter())


SOURCE_BUILDERS: dict[str, SourceBuilder] = {
    "case_actions": build_case_actions_source,
    "dispute_notifications": build_dispute_notifications_source,
    "early_alerts": build_early_alerts_source,
    "gateway_authorizations": partial(build_gateway_source, GatewayAuthorizationsSource),
    "gateway_captures": partial(build_gateway_source, GatewayCapturesSource),
    "gateway_refunds": partial(build_gateway_source, GatewayRefundsSource),
    "gateway_voids": partial(build_gateway_source, GatewayVoidsSource),
    "merchant_balances": build_merchant_balances_source,
    "merchants": build_merchants_source,
    "settlement_files": build_settlement_source,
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
