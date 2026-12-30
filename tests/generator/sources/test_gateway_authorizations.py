import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame, Window
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    StringType,
    TimestampType,
)

from corvella.generator.arrival_policy import HourlyFiles
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import build_share_count_check
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import (
    build_gateway_source,
    build_merchants_source,
)
from corvella.generator.sources.gateway_authorizations import (
    GatewayAuthorizationsSource,
)
from corvella.generator.sources.merchants import EXTRACT_DATE_COLUMN, MERCHANTS_COLUMNS
from corvella.generator.writers import ARRIVAL_COLUMN, JsonLinesWriter

SRC_1_1_COLUMN_TYPES: dict[str, DataType] = {
    "authorization_id": StringType(),
    "payment_id": StringType(),
    "merchant_id": StringType(),
    "event_ts": TimestampType(),
    "amount": DecimalType(18, 2),
    "currency": StringType(),
    "channel": StringType(),
    "card_brand": StringType(),
    "card_type": StringType(),
    "card_bin": StringType(),
    "card_last4": StringType(),
    "issuer_country": StringType(),
    "mcc": StringType(),
    "risk_score": DecimalType(5, 4),
    "status": StringType(),
    "response_code": StringType(),
    "decline_type": StringType(),
    "decline_source": StringType(),
    "auth_code": StringType(),
}
"""The columns of an authorization, with their types, in the spec's order."""

SRC_1_1_COLUMNS = list(SRC_1_1_COLUMN_TYPES)

PAYMENT_DEFAULTS: dict[str, Any] = {
    "payment_id": "pay_3DDAMRTXA9",
    "merchant_id": "mer_00412",
    "amount": Decimal("52.40"),
    "currency": "USD",
    "channel": "card_present",
    "card_brand": "visa",
    "card_type": "credit",
    "card_bin": "423757",
    "card_last4": "4821",
    "issuer_country": "US",
    "mcc": "5812",
    "risk_score": Decimal("0.0412"),
    "status": "approved",
    "response_code": "00",
    "auth_code": "834201",
    "segment": "restaurants",
    "sequence_number": 1,
}
"""The values of a hand-made payment, apart from its ID and time."""

RISK_ENGINE_BLOCK: dict[str, Any] = {
    "risk_score": Decimal("0.9100"),
    "status": "declined",
    "response_code": None,
    "decline_type": "hard",
    "decline_source": "risk_engine",
    "auth_code": None,
}
"""The values of a payment the risk engine blocked (SRC-1.3)."""

UTC_TEXT_FORMAT = "yyyy-MM-dd HH:mm:ss"
"""Timestamps are compared as UTC text: collected datetimes are in local time."""

SOURCE_REASON = "rows were lost or added between the payments and the files"
"""The end of the source report's error message."""


def make_payments(
    make_table: Callable[..., DataFrame], payments: list[tuple[str, dict[str, Any]]]
) -> DataFrame:
    """Make payments from `(event_ts UTC text, values)`, numbered `auth_1`, `auth_2`…"""
    rows = [
        {
            **PAYMENT_DEFAULTS,
            **values,
            "authorization_id": f"auth_{position}",
            "event_ts": datetime.fromisoformat(event_ts).replace(tzinfo=UTC),
        }
        for position, (event_ts, values) in enumerate(payments, start=1)
    ]
    return make_table(PAYMENT_COLUMN_TYPES, rows)


def collect_arrivals(source_table: DataFrame) -> list[tuple[str, str]]:
    """Collect each row's `event_ts` and `arrival_ts`, as UTC text, in time order."""
    rows = (
        source_table.select(
            F.date_format("event_ts", UTC_TEXT_FORMAT).alias("event_time"),
            F.date_format(ARRIVAL_COLUMN, UTC_TEXT_FORMAT).alias("arrival"),
        )
        .orderBy("event_time", "arrival")
        .collect()
    )
    return [(row.event_time, row.arrival) for row in rows]


def find_originals(source_table: DataFrame) -> DataFrame:
    """Keep each authorization's earliest row, the original, as copies come later."""
    by_authorization = Window.partitionBy("authorization_id").orderBy(ARRIVAL_COLUMN)
    return (
        source_table.withColumn("row_position", F.row_number().over(by_authorization))
        .where(F.col("row_position") == 1)
        .drop("row_position")
    )


@pytest.fixture(scope="module")
def authorizations_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayAuthorizationsSource:
    """Return the authorizations source, as the factory builds it."""
    source = build_gateway_source(
        GatewayAuthorizationsSource, month_scenario, month_calendar
    )
    assert isinstance(source, GatewayAuthorizationsSource)
    return source


@pytest.fixture(scope="module")
def exact_source(
    month_scenario: GenerationScenario, month_calendar: BusinessCalendar
) -> GatewayAuthorizationsSource:
    """Return the authorizations source with no late file and no duplicate."""
    arrival_policy = HourlyFiles(
        month_scenario, month_calendar, "gateway_authorizations", "event_ts", 0.0
    )
    return GatewayAuthorizationsSource(arrival_policy, [], JsonLinesWriter())


@pytest.fixture(scope="module")
def month_source_table(
    authorizations_source: GatewayAuthorizationsSource,
    month_payment_paths: DataFrame,
    save_table: Callable[[DataFrame], DataFrame],
) -> DataFrame:
    """Build the hand-made month's source table once, saved."""
    return save_table(
        authorizations_source.build_source_table({"payments": month_payment_paths})
    )


class TestGatewayAuthorizationsSource:
    """Tests of GatewayAuthorizationsSource, with hand-made payments and month."""

    def test_build_source_table_spec_columns_in_order(
        self,
        authorizations_source: GatewayAuthorizationsSource,
        month_payment_paths: DataFrame,
    ) -> None:
        """SRC-1.1: the files hold the spec's columns, in order, with their types;
        the payments' hidden and path columns are gone."""
        source_table = authorizations_source.build_source_table(
            {"payments": month_payment_paths}
        )

        assert source_table.columns == [*SRC_1_1_COLUMNS, ARRIVAL_COLUMN]
        assert [field.dataType for field in source_table.schema.fields[:-1]] == list(
            SRC_1_1_COLUMN_TYPES.values()
        )

    def test_build_source_table_every_attempt_once(
        self, month_payment_paths: DataFrame, month_source_table: DataFrame
    ) -> None:
        """SRC-1.1: every payment, approved or declined, has one original row."""
        source_ids = month_source_table.select("authorization_id").distinct()
        payment_ids = month_payment_paths.select("authorization_id")
        status_counts = {
            row.status: row["count"]
            for row in find_originals(month_source_table)
            .groupBy("status")
            .count()
            .collect()
        }

        assert source_ids.count() == payment_ids.count()
        assert source_ids.exceptAll(payment_ids).count() == 0
        assert set(status_counts) == {"approved", "declined"}
        assert sum(status_counts.values()) == payment_ids.count()

    def test_build_source_table_arrives_five_minutes_after_the_hour(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayAuthorizationsSource,
    ) -> None:
        """SRC-F.1: each attempt arrives in the file of its hour, 5 minutes after
        the hour ends."""
        payments = make_payments(
            make_table,
            [
                ("2026-08-14 15:32:07", {}),
                ("2026-08-14 15:59:59", {}),
                ("2026-08-14 16:00:00", {}),
            ],
        )

        source_table = exact_source.build_source_table({"payments": payments})

        assert collect_arrivals(source_table) == [
            ("2026-08-14 15:32:07", "2026-08-14 16:05:00"),
            ("2026-08-14 15:59:59", "2026-08-14 16:05:00"),
            ("2026-08-14 16:00:00", "2026-08-14 17:05:00"),
        ]

    def test_build_source_table_late_files_one_to_48_hours(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-B.5: each original row arrives on time or 1 to 48 whole hours late,
        and the rows of a late file are late together."""
        on_time_arrival = F.timestamp_seconds(
            F.unix_seconds(F.date_trunc("hour", "event_ts")) + 65 * 60
        )
        delays = find_originals(month_source_table).select(
            on_time_arrival.alias("on_time_arrival"),
            (F.unix_seconds(ARRIVAL_COLUMN) - F.unix_seconds(on_time_arrival)).alias(
                "delay_seconds"
            ),
        )
        file_delays = (
            delays.groupBy("on_time_arrival")
            .agg(F.collect_set("delay_seconds").alias("delays"))
            .collect()
        )
        late_hours = {row.delays[0] // 3600 for row in file_delays if row.delays != [0]}

        assert all(len(row.delays) == 1 for row in file_delays)
        assert late_hours
        assert late_hours <= set(range(1, 49))
        assert all(row.delays[0] % 3600 == 0 for row in file_delays if row.delays != [0])

    def test_build_source_table_duplicates_resent_later(
        self, month_source_table: DataFrame
    ) -> None:
        """SRC-T.1: each copy has its original's values and arrives 2 to 25 hours
        after it, at 5 minutes past an hour; about 0.1% are copied."""
        originals = find_originals(month_source_table)
        copies = month_source_table.exceptAll(originals)
        copy_pairs = copies.alias("copy").join(
            originals.alias("original"), "authorization_id"
        )
        hours_later = (
            F.unix_seconds(f"copy.{ARRIVAL_COLUMN}")
            - F.unix_seconds(f"original.{ARRIVAL_COLUMN}")
        ) / 3600
        mismatched_values = F.lit(False)
        for column_name in SRC_1_1_COLUMNS[1:]:
            mismatched_values = mismatched_values | ~F.col(
                f"copy.{column_name}"
            ).eqNullSafe(F.col(f"original.{column_name}"))
        copy_rows = copy_pairs.select(
            hours_later.alias("hours_later"),
            F.minute(f"copy.{ARRIVAL_COLUMN}").alias("arrival_minute"),
            mismatched_values.alias("is_mismatched"),
        ).collect()
        share_check = build_share_count_check(
            "resent duplicates", len(copy_rows), originals.count(), 0.001
        )

        assert copy_rows
        assert share_check.is_in_range()
        assert all(2 <= row.hours_later <= 25 for row in copy_rows)
        assert {row.arrival_minute for row in copy_rows} == {5}
        assert not any(row.is_mismatched for row in copy_rows)

    def test_build_source_table_end_date_rows_dropped(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayAuthorizationsSource,
    ) -> None:
        """SRC-C.1: an attempt whose file arrives after end_date gets no row."""
        payments = make_payments(
            make_table,
            [("2026-10-31 22:30:00", {}), ("2026-10-31 23:40:00", {})],
        )

        source_table = exact_source.build_source_table({"payments": payments})

        assert collect_arrivals(source_table) == [
            ("2026-10-31 22:30:00", "2026-10-31 23:05:00"),
        ]

    def test_build_source_table_first_day_before_merchant_record(
        self,
        make_table: Callable[..., DataFrame],
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        exact_source: GatewayAuthorizationsSource,
    ) -> None:
        """SRC-T.5: a merchant onboarded at 10:00 Eastern sells that day, and each
        of its first-day authorizations before 23:00 Eastern arrives before the
        merchants file holding its onboarding row."""
        onboarding_ts = datetime(2025, 11, 22, 15, 0, tzinfo=UTC)
        onboarding_version = {
            "merchant_id": "mer_00413",
            "legal_name": "Harbor Grill LLC",
            "mcc": "5812",
            "segment": "restaurants",
            "risk_tier": "low",
            "reserve_rate": Decimal("0.0000"),
            "status": "active",
            "account_manager_id": "acm_007",
            "contact_email": "owner_00413@example.com",
            "onboarding_date": date(2025, 11, 22),
            "updated_at": onboarding_ts,
            EXTRACT_DATE_COLUMN: date(2025, 11, 22),
        }
        versions = make_table(
            {
                **{field.name: field.dataType for field in MERCHANTS_COLUMNS.fields},
                EXTRACT_DATE_COLUMN: DateType(),
            },
            [onboarding_version],
        )
        first_day_payments = make_payments(
            make_table,
            [
                ("2025-11-22 15:15:00", {"merchant_id": "mer_00413"}),
                ("2025-11-22 19:30:00", {"merchant_id": "mer_00413"}),
                ("2025-11-23 03:45:00", {"merchant_id": "mer_00413"}),
            ],
        )
        merchants_source = build_merchants_source(month_scenario, month_calendar)

        merchant_arrivals = collect_arrivals(
            merchants_source.build_source_table(
                {"merchant_versions": versions}
            ).withColumnRenamed("updated_at", "event_ts")
        )
        authorization_arrivals = collect_arrivals(
            exact_source.build_source_table({"payments": first_day_payments})
        )

        assert merchant_arrivals == [("2025-11-22 15:00:00", "2025-11-23 05:00:00")]
        assert [arrival for _, arrival in authorization_arrivals] == [
            "2025-11-22 16:05:00",
            "2025-11-22 20:05:00",
            "2025-11-23 04:05:00",
        ]

    def test_write_files_writes_hourly_json_files(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayAuthorizationsSource,
        tmp_path: Path,
    ) -> None:
        """SRC-F.1, SRC-F.2, SRC-C.10: each hour is one JSON Lines file named after
        its arrival hour, with decimals as text, UTC times ending in Z and nulls as
        null."""
        payments = make_payments(
            make_table,
            [("2026-08-14 15:32:07", {}), ("2026-08-14 16:10:00", RISK_ENGINE_BLOCK)],
        )
        source_table = exact_source.build_source_table({"payments": payments})

        written_files = exact_source.write_files(
            source_table, tmp_path, date(2026, 8, 14), date(2026, 8, 14)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "gateway_authorizations/arrival_date=2026-08-14/"
            "gateway_authorizations_20260814T16.json",
            "gateway_authorizations/arrival_date=2026-08-14/"
            "gateway_authorizations_20260814T17.json",
        ]
        approved = json.loads(written_files[0].read_text(encoding="utf-8"))
        blocked = json.loads(written_files[1].read_text(encoding="utf-8"))
        assert list(approved) == SRC_1_1_COLUMNS
        assert approved["amount"] == "52.40"
        assert approved["risk_score"] == "0.0412"
        assert approved["event_ts"] == "2026-08-14T15:32:07Z"
        assert approved["decline_type"] is None
        assert blocked["response_code"] is None
        assert blocked["auth_code"] is None

    def test_summarize_source_table_counts(
        self,
        authorizations_source: GatewayAuthorizationsSource,
        month_payment_paths: DataFrame,
        month_source_table: DataFrame,
    ) -> None:
        """The report counts every payment once, the copies and the late files,
        each in its range, with the volume as an information line."""
        payment_count = month_payment_paths.count()
        row_count = month_source_table.count()

        report = authorizations_source.summarize_source_table(
            month_source_table, {"payments": month_payment_paths}
        )

        rows_check, resent_check, late_files_check = report.count_checks
        assert report.title == "gateway authorizations source report"
        assert report.info_lines == (
            f"rows over the history: {row_count:,} "
            "(SRC-V.1 about 3,650,000 on the spec's window)",
        )
        assert (rows_check.name, rows_check.actual_count) == ("rows", payment_count)
        assert rows_check.expected_count == payment_count
        assert resent_check.name == "resent duplicates"
        assert resent_check.actual_count == row_count - payment_count
        assert late_files_check.name == "late files"
        assert late_files_check.actual_count > 0
        assert all(count_check.is_in_range() for count_check in report.count_checks)

    def test_summarize_source_table_lost_rows_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayAuthorizationsSource,
    ) -> None:
        """A source table missing a payment's row stops the job, with both counts."""
        payments = make_payments(
            make_table, [("2026-08-14 15:32:07", {}), ("2026-08-14 15:40:00", {})]
        )
        source_table = exact_source.build_source_table({"payments": payments})
        source_table_missing_row = source_table.where(
            F.col("authorization_id") != "auth_2"
        )

        with pytest.raises(
            ValueError,
            match=re.escape(f"the source table's rows: 1, expected 2; {SOURCE_REASON}"),
        ):
            exact_source.summarize_source_table(
                source_table_missing_row, {"payments": payments}
            )

    def test_summarize_source_table_missing_arrival_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayAuthorizationsSource,
    ) -> None:
        """A source table without arrival_ts stops the report, naming the column."""
        payments = make_payments(make_table, [("2026-08-14 15:32:07", {})])
        source_table = exact_source.build_source_table({"payments": payments})

        with pytest.raises(KeyError, match="the table has no arrival_ts column"):
            exact_source.summarize_source_table(
                source_table.drop(ARRIVAL_COLUMN), {"payments": payments}
            )

    def test_build_source_table_missing_column_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        exact_source: GatewayAuthorizationsSource,
    ) -> None:
        """Payments without auth_code stop the job, naming the column."""
        payments = make_payments(make_table, [("2026-08-14 15:32:07", {})]).drop(
            "auth_code"
        )

        with pytest.raises(KeyError, match="the table has no auth_code column"):
            exact_source.build_source_table({"payments": payments})
