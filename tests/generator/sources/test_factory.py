import re
from collections.abc import Mapping
from datetime import date

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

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
from corvella.generator.core.count_report import CountReport
from corvella.generator.data_traps import DuplicateResend
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.base import SourceGenerator
from corvella.generator.sources.case_actions import CaseActionsSource
from corvella.generator.sources.dispute_notifications import (
    DisputeNotificationsSource,
)
from corvella.generator.sources.early_alerts import EarlyAlertsSource
from corvella.generator.sources.factory import (
    SOURCE_BUILDERS,
    SourceBuilder,
    SourceGeneratorFactory,
)
from corvella.generator.sources.gateway_authorizations import (
    GatewayAuthorizationsSource,
)
from corvella.generator.sources.gateway_captures import GatewayCapturesSource
from corvella.generator.sources.gateway_delivery_shares import (
    GATEWAY_LATE_FILE_SHARE,
    GATEWAY_RESEND_SHARE,
)
from corvella.generator.sources.gateway_refunds import GatewayRefundsSource
from corvella.generator.sources.gateway_source import GatewaySource
from corvella.generator.sources.gateway_voids import GatewayVoidsSource
from corvella.generator.sources.merchant_balances import MerchantBalancesSource
from corvella.generator.sources.merchants import MerchantsSource
from corvella.generator.sources.settlement_files import SettlementFilesSource
from corvella.generator.writers import CsvWriter, JsonLinesWriter

SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
"""The spec's settings."""

GATEWAY_SOURCE_CLASSES: dict[str, type[GatewaySource]] = {
    "gateway_authorizations": GatewayAuthorizationsSource,
    "gateway_captures": GatewayCapturesSource,
    "gateway_refunds": GatewayRefundsSource,
    "gateway_voids": GatewayVoidsSource,
}
"""Each gateway source's class, by source name, in the registry's order."""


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

    def summarize_source_table(
        self, source_table: DataFrame, generator_tables: Mapping[str, DataFrame]
    ) -> CountReport:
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

    def test_default_registry_has_every_source_built(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: the registry builds the merchants source with next-day files and
        no traps, the case actions, dispute notifications and early alerts
        sources, the four gateway sources, the merchant balances and the
        settlement source."""
        factory = SourceGeneratorFactory(SCENARIO, calendar)
        source_names = [
            "case_actions",
            "dispute_notifications",
            "early_alerts",
            *GATEWAY_SOURCE_CLASSES,
            "merchant_balances",
            "merchants",
            "settlement_files",
        ]

        merchants = factory.create("merchants")

        assert list(SOURCE_BUILDERS) == source_names
        assert factory.get_source_names() == source_names
        assert isinstance(merchants, MerchantsSource)
        assert isinstance(merchants.arrival_policy, NextDayFiles)
        assert merchants.traps == ()
        assert isinstance(merchants.writer, JsonLinesWriter)

    @pytest.mark.parametrize("source_name", list(GATEWAY_SOURCE_CLASSES))
    def test_create_gateway_source_has_late_files_and_resends(
        self, calendar: BusinessCalendar, source_name: str
    ) -> None:
        """SRC-F.1, SRC-B.5, SRC-T.1: each gateway source has hourly files 0.5%
        late, 0.1% of its events resent on its own ID column, and JSON Lines."""
        source_class = GATEWAY_SOURCE_CLASSES[source_name]

        generator = SourceGeneratorFactory(SCENARIO, calendar).create(source_name)

        assert isinstance(generator, source_class)
        assert isinstance(generator.arrival_policy, HourlyFiles)
        assert generator.arrival_policy._late_share == GATEWAY_LATE_FILE_SHARE
        assert generator.arrival_policy._source_name == source_name
        assert generator.arrival_policy._time_column == "event_ts"
        assert len(generator.traps) == 1
        resend = generator.traps[0]
        assert isinstance(resend, DuplicateResend)
        assert resend._resend_share == GATEWAY_RESEND_SHARE
        assert resend._source_name == source_name
        assert resend._id_column == source_class.ID_COLUMN
        assert resend._arrival_policy is generator.arrival_policy
        assert isinstance(generator.writer, JsonLinesWriter)

    def test_create_early_alerts_has_network_batches(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: the early alerts arrive in the network's four batches, every
        day, read from alert_ts, with no trap and the JSON Lines writer."""
        generator = SourceGeneratorFactory(SCENARIO, calendar).create("early_alerts")

        assert isinstance(generator, EarlyAlertsSource)
        assert isinstance(generator.arrival_policy, NetworkBatchFiles)
        assert generator.arrival_policy._source_name == "early_alerts"
        assert generator.arrival_policy._time_column == "alert_ts"
        assert generator.arrival_policy._batch_hours == list(ALERT_BATCH_HOURS)
        assert generator.arrival_policy._is_business_days_only is False
        assert generator.traps == ()
        assert isinstance(generator.writer, JsonLinesWriter)

    def test_create_dispute_notifications_has_network_batches_and_resends(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1, SRC-6.5, SRC-T.1: the notices arrive in the network's four
        batches on business days, read from received_ts; 0.5% are resent, keyed
        on notification_id; the writer is JSON Lines."""
        generator = SourceGeneratorFactory(SCENARIO, calendar).create(
            "dispute_notifications"
        )

        (duplicates,) = generator.traps
        assert isinstance(generator, DisputeNotificationsSource)
        assert isinstance(generator.arrival_policy, NetworkBatchFiles)
        assert generator.arrival_policy._source_name == "dispute_notifications"
        assert generator.arrival_policy._time_column == "received_ts"
        assert generator.arrival_policy._batch_hours == list(DISPUTE_BATCH_HOURS)
        assert generator.arrival_policy._is_business_days_only is True
        assert isinstance(duplicates, DuplicateResend)
        assert duplicates._id_column == "notification_id"
        assert duplicates._resend_share == 0.005
        assert duplicates._arrival_policy is generator.arrival_policy
        assert isinstance(generator.writer, JsonLinesWriter)

    def test_create_case_actions_has_working_hour_files(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1, SRC-B.5: the case actions arrive in working-hour files, read
        from action_ts, 1% of them late, with no trap and the JSON Lines writer."""
        generator = SourceGeneratorFactory(SCENARIO, calendar).create("case_actions")

        assert isinstance(generator, CaseActionsSource)
        assert isinstance(generator.arrival_policy, WorkingHourFiles)
        assert generator.arrival_policy._source_name == "case_actions"
        assert generator.arrival_policy._time_column == "action_ts"
        assert generator.arrival_policy._late_share == 0.01
        assert generator.traps == ()
        assert isinstance(generator.writer, JsonLinesWriter)

    def test_create_merchant_balances_has_next_day_files(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1: the merchant balances arrive at 06:00 UTC the next day, read
        from balance_date, with no trap and the CSV writer."""
        generator = SourceGeneratorFactory(SCENARIO, calendar).create("merchant_balances")

        assert isinstance(generator, MerchantBalancesSource)
        assert isinstance(generator.arrival_policy, NextDayFiles)
        assert generator.arrival_policy._source_name == "merchant_balances"
        assert generator.arrival_policy._time_column == "balance_date"
        assert generator.arrival_policy._arrival_hour == 6
        assert generator.traps == ()
        assert isinstance(generator.writer, CsvWriter)

    def test_create_settlement_has_business_day_files(
        self, calendar: BusinessCalendar
    ) -> None:
        """SRC-F.1, SRC-T.4: the settlement files arrive at 10:00 UTC on each
        business day, read from settlement_date, 2% of them late, with no trap and
        the CSV writer."""
        generator = SourceGeneratorFactory(SCENARIO, calendar).create("settlement_files")

        assert isinstance(generator, SettlementFilesSource)
        assert isinstance(generator.arrival_policy, BusinessDayFiles)
        assert generator.arrival_policy._source_name == "settlement_files"
        assert generator.arrival_policy._time_column == "settlement_date"
        assert generator.arrival_policy._arrival_hour == 10
        assert generator.arrival_policy._late_share == 0.02
        assert generator.traps == ()
        assert isinstance(generator.writer, CsvWriter)
