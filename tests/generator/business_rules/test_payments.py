import math
import re
import statistics
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import StructField, StructType

from corvella.generator.business_rules import payments as payments_module
from corvella.generator.business_rules.payment_volume import (
    MERCHANT_DAY_COLUMN_TYPES,
    PAYMENT_SLOT_COLUMN_TYPES,
    PaymentVolume,
)
from corvella.generator.business_rules.payments import (
    CARD_BINS,
    PAYMENT_COLUMN_TYPES,
    PaymentBuilder,
)
from corvella.generator.core.calendar import EASTERN_TIME_ZONE, BusinessCalendar
from corvella.generator.scenario import GenerationScenario, SaleMonth

SMALL_SCENARIO = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.001,
    seed=42,
    dispute_window_days=120,
)
"""The spec's window at 0.1%: about 500 payments a day."""

MARCH_2026 = SaleMonth(first_day=date(2026, 3, 1), last_day=date(2026, 3, 31))
"""A sale month with the spring daylight saving change, on 8 March."""

SEGMENTS = ("ecommerce", "subscriptions", "restaurants", "retail")

MERCHANTS_PER_SEGMENT = 10

SPREAD_STANDARD_DEVIATIONS = 4
"""Width of a share's allowed range, in standard deviations."""


@dataclass(frozen=True)
class PaymentMonth:
    """The hand-made month the share and mean tests read.

    Attributes:
        payments: The payments table, cached.
        merchant_payment_date_counts: The day counts it was built from, cached.
        rows: The payments, collected.
    """

    payments: DataFrame
    merchant_payment_date_counts: DataFrame
    rows: list[Row]


@pytest.fixture(scope="module")
def calendar(spark: SparkSession) -> BusinessCalendar:
    """Return a calendar on the UTC test session."""
    return BusinessCalendar(spark)


@pytest.fixture(scope="module")
def payment_builder(calendar: BusinessCalendar) -> PaymentBuilder:
    """Return the payment builder of the small scenario."""
    return PaymentBuilder(SMALL_SCENARIO, calendar)


def make_merchant_days(spark: SparkSession, sale_month: SaleMonth) -> DataFrame:
    """Make 10 merchants per segment, each selling every day of the month."""
    schema = StructType(
        [
            StructField(column_name, column_type)
            for column_name, column_type in MERCHANT_DAY_COLUMN_TYPES.items()
        ]
    )
    month_days = (sale_month.last_day - sale_month.first_day).days + 1
    rows = [
        (
            f"mer_{segment_position * 100 + merchant_position:05d}",
            sale_month.first_day + timedelta(days=offset),
            segment,
            "5999",
            1.0,
            0,
        )
        for segment_position, segment in enumerate(SEGMENTS, start=1)
        for merchant_position in range(1, MERCHANTS_PER_SEGMENT + 1)
        for offset in range(month_days)
    ]
    return spark.createDataFrame(rows, schema)


def make_slots(
    spark: SparkSession,
    slots: list[tuple[str, date, str, int]],
    sells_from_second: int = 0,
) -> DataFrame:
    """Make payment slots from (merchant_id, sale_date, segment, payment_index) rows,
    all selling from `sells_from_second`."""
    schema = StructType(
        [
            StructField(column_name, column_type)
            for column_name, column_type in PAYMENT_SLOT_COLUMN_TYPES.items()
        ]
    )
    return spark.createDataFrame(
        [
            (merchant_id, sale_date, segment, "5999", sells_from_second, payment_index)
            for merchant_id, sale_date, segment, payment_index in slots
        ],
        schema,
    )


@pytest.fixture(scope="module")
def payment_month(
    spark: SparkSession, calendar: BusinessCalendar, payment_builder: PaymentBuilder
) -> Iterator[PaymentMonth]:
    """Build the payments of 40 hand-made merchants over March 2026, about 15,000."""
    payment_volume = PaymentVolume(SMALL_SCENARIO, calendar)
    merchant_payment_date_counts = payment_volume.count_merchant_payment_dates(
        make_merchant_days(spark, MARCH_2026), MARCH_2026
    ).cache()
    payments = payment_builder.build_payments(
        payment_volume.build_payment_slots(merchant_payment_date_counts), MARCH_2026
    ).cache()
    yield PaymentMonth(payments, merchant_payment_date_counts, payments.collect())
    payments.unpersist()
    merchant_payment_date_counts.unpersist()


def assert_share_close(count: int, total: int, share: float) -> None:
    """Assert that `count` of `total` is within 4 standard deviations of `share`."""
    spread = SPREAD_STANDARD_DEVIATIONS * math.sqrt(total * share * (1 - share))
    assert abs(count - total * share) <= spread, (count, total, share)


class TestPaymentBuilder:
    """Tests of PaymentBuilder: each payment's authorization and the month's report."""

    def test_build_payments_columns_in_order(self, payment_month: PaymentMonth) -> None:
        """SRC-1.1: the authorization columns with their types, then segment."""
        assert {
            field.name: field.dataType for field in payment_month.payments.schema.fields
        } == PAYMENT_COLUMN_TYPES
        assert payment_month.payments.columns == list(PAYMENT_COLUMN_TYPES)
        assert payment_month.payments.columns[-1] == "segment"

    def test_build_payments_ids_unique_and_formatted(
        self, payment_month: PaymentMonth
    ) -> None:
        """SRC-C.12: pay_ and auth_ IDs of 10 characters, all unique."""
        payment_ids = [row["payment_id"] for row in payment_month.rows]
        authorization_ids = [row["authorization_id"] for row in payment_month.rows]

        assert all(re.fullmatch(r"pay_[0-9A-Z]{10}", value) for value in payment_ids)
        assert all(
            re.fullmatch(r"auth_[0-9A-Z]{10}", value) for value in authorization_ids
        )
        assert len(set(payment_ids)) == len(payment_ids)
        assert len(set(authorization_ids)) == len(authorization_ids)

    def test_build_payments_channel_by_segment(self, payment_month: PaymentMonth) -> None:
        """SRC-1.5: online segments are card-not-present; the others 90% card-present."""
        channels_by_segment: dict[str, Counter[str]] = {
            segment: Counter() for segment in SEGMENTS
        }
        for row in payment_month.rows:
            channels_by_segment[row["segment"]][row["channel"]] += 1

        for segment in ("ecommerce", "subscriptions"):
            assert set(channels_by_segment[segment]) == {"card_not_present"}
        in_person = channels_by_segment["restaurants"] + channels_by_segment["retail"]
        assert_share_close(in_person["card_present"], in_person.total(), 0.9)

    def test_build_payments_event_ts_on_sale_date_in_channel_hours(
        self,
        spark: SparkSession,
        payment_builder: PaymentBuilder,
        payment_month: PaymentMonth,
    ) -> None:
        month_days = [
            MARCH_2026.first_day + timedelta(days=offset) for offset in range(31)
        ]
        slots = make_slots(
            spark, [("mer_00101", on_date, "ecommerce", 1) for on_date in month_days]
        )
        one_per_day = payment_builder.build_payments(slots, MARCH_2026)
        eastern_ts = F.from_utc_timestamp("event_ts", EASTERN_TIME_ZONE)

        eastern_dates = [
            row[0] for row in one_per_day.select(F.to_date(eastern_ts)).collect()
        ]
        hours_by_channel = {
            row["channel"]: set(row["hours"])
            for row in payment_month.payments.groupBy("channel")
            .agg(F.collect_set(F.hour(eastern_ts)).alias("hours"))
            .collect()
        }

        assert sorted(eastern_dates) == month_days
        assert hours_by_channel["card_present"] == set(range(7, 23))
        assert hours_by_channel["card_not_present"] == set(range(24))

    def test_build_payments_amounts_by_segment(self, payment_month: PaymentMonth) -> None:
        """SRC-1.6, SRC-C.7: segment means near $85, $35, $45 and $60, from $1 to $5,000,
        with two decimals."""
        mean_tickets = {
            "ecommerce": 85,
            "subscriptions": 35,
            "restaurants": 45,
            "retail": 60,
        }
        amounts_by_segment: dict[str, list[Decimal]] = {
            segment: [] for segment in SEGMENTS
        }
        for row in payment_month.rows:
            amounts_by_segment[row["segment"]].append(row["amount"])

        for segment, amounts in amounts_by_segment.items():
            assert float(statistics.mean(amounts)) == pytest.approx(
                mean_tickets[segment], rel=0.05
            )
            assert min(amounts) >= Decimal("1.00")
            assert max(amounts) <= Decimal("5000.00")
            assert all(amount.as_tuple().exponent == -2 for amount in amounts)
        assert {row["currency"] for row in payment_month.rows} == {"USD"}

    def test_build_payments_card_shares(self, payment_month: PaymentMonth) -> None:
        """SRC-1.7: Visa 65%, credit 55%, debit 40%, prepaid 5%, US 95%; each card from
        the BIN pool."""
        payment_count = len(payment_month.rows)
        brands = Counter(row["card_brand"] for row in payment_month.rows)
        card_types = Counter(row["card_type"] for row in payment_month.rows)
        countries = Counter(row["issuer_country"] for row in payment_month.rows)
        pool = {
            (card_bin.card_bin, card_bin.card_brand, card_bin.card_type,
             card_bin.issuer_country)
            for card_bin in CARD_BINS
        }  # fmt: skip

        assert_share_close(brands["visa"], payment_count, 0.65)
        assert_share_close(card_types["credit"], payment_count, 0.55)
        assert_share_close(card_types["debit"], payment_count, 0.40)
        assert_share_close(card_types["prepaid"], payment_count, 0.05)
        assert_share_close(countries["US"], payment_count, 0.95)
        assert all(
            (row["card_bin"], row["card_brand"], row["card_type"], row["issuer_country"])
            in pool
            for row in payment_month.rows
        )

    def test_build_payments_card_data_only_bin_and_last4(
        self, payment_month: PaymentMonth
    ) -> None:
        """SRC-C.8: only card_bin and card_last4 hold card digits."""
        card_columns = {
            column_name
            for column_name in payment_month.payments.columns
            if column_name.startswith("card_")
        }

        assert card_columns == {"card_brand", "card_type", "card_bin", "card_last4"}
        assert all(
            re.fullmatch(r"[0-9]{4}", row["card_last4"]) for row in payment_month.rows
        )

    def test_build_payments_risk_score_distribution(
        self, payment_month: PaymentMonth
    ) -> None:
        """SRC-1.8: the risk score is mostly low, with mean 0.12, from 0 to 1."""
        scores = [float(row["risk_score"]) for row in payment_month.rows]

        assert statistics.mean(scores) == pytest.approx(0.12, abs=0.01)
        assert min(scores) >= 0
        assert max(scores) <= 1
        assert statistics.median(scores) < 0.06

    def test_build_payments_approvals(self, payment_month: PaymentMonth) -> None:
        """SRC-1.2: 92% approved, each with 00, a six-digit approval code and no
        decline fields."""
        approved = [row for row in payment_month.rows if row["status"] == "approved"]

        assert_share_close(len(approved), len(payment_month.rows), 0.92)
        for row in approved:
            assert row["response_code"] == "00"
            assert re.fullmatch(r"[0-9]{6}", row["auth_code"])
            assert row["decline_type"] is None
            assert row["decline_source"] is None

    def test_build_payments_risk_engine_blocks(self, payment_month: PaymentMonth) -> None:
        """SRC-1.3: every score of 0.85 or more, and only those, is blocked, hard, with
        no codes; about 0.4% of attempts."""
        blocked = [
            row for row in payment_month.rows if row["decline_source"] == "risk_engine"
        ]
        high_scores = [
            row for row in payment_month.rows if row["risk_score"] >= Decimal("0.85")
        ]

        assert {row["payment_id"] for row in blocked} == {
            row["payment_id"] for row in high_scores
        }
        for row in blocked:
            assert row["status"] == "declined"
            assert row["decline_type"] == "hard"
            assert row["response_code"] is None
            assert row["auth_code"] is None
        assert_share_close(len(blocked), len(payment_month.rows), 0.004)

    def test_build_payments_issuer_declines(self, payment_month: PaymentMonth) -> None:
        """SRC-1.4: issuer declines are 60% soft (51, 91) and 40% hard (05, 14, 54,
        43)."""
        declines = [
            row for row in payment_month.rows if row["decline_source"] == "issuer"
        ]
        soft_codes = {
            row["response_code"] for row in declines if row["decline_type"] == "soft"
        }
        hard_codes = {
            row["response_code"] for row in declines if row["decline_type"] == "hard"
        }
        soft_count = sum(1 for row in declines if row["decline_type"] == "soft")

        assert_share_close(soft_count, len(declines), 0.6)
        assert soft_codes == {"51", "91"}
        assert hard_codes == {"05", "14", "54", "43"}
        assert all(
            row["status"] == "declined" and row["auth_code"] is None for row in declines
        )

    def test_build_payments_same_seed_same_rows(
        self, spark: SparkSession, calendar: BusinessCalendar
    ) -> None:
        """SRC-C.4: two builds with the same seed give the same payments."""
        slots = make_slots(
            spark,
            [
                (f"mer_{merchant:05d}", date(2026, 3, day), segment, index)
                for merchant, segment in enumerate(SEGMENTS, start=1)
                for day in (1, 2)
                for index in range(1, 6)
            ],
        )

        def build_rows(seed: int) -> list[Row]:
            """Build the slots' payments with `seed`, in ID order."""
            scenario = GenerationScenario(
                start_date=SMALL_SCENARIO.start_date,
                end_date=SMALL_SCENARIO.end_date,
                scale=SMALL_SCENARIO.scale,
                seed=seed,
                dispute_window_days=SMALL_SCENARIO.dispute_window_days,
            )
            builder = PaymentBuilder(scenario, calendar)
            return (
                builder.build_payments(slots, MARCH_2026).orderBy("payment_id").collect()
            )

        assert build_rows(42) == build_rows(42)
        assert build_rows(42) != build_rows(43)

    def test_summarize_payments_counts(
        self, payment_builder: PaymentBuilder, payment_month: PaymentMonth
    ) -> None:
        report = payment_builder.summarize_payments(
            payment_month.payments, payment_month.merchant_payment_date_counts
        )

        assert report.title == "payments report"
        assert re.fullmatch(
            r"payments per day: [0-9,]+ over 31 days \(window average 500, "
            r"before growth and season\)",
            report.info_lines[0],
        )
        assert [check.name for check in report.count_checks] == [
            "payments",
            "approved",
            "issuer declines",
            "risk engine blocks",
        ]
        assert report.count_checks[0].actual_count == len(payment_month.rows)
        assert all(check.is_in_range() for check in report.count_checks)

    def test_summarize_payments_rows_differ_from_counts_raises_error(
        self, payment_builder: PaymentBuilder, payment_month: PaymentMonth
    ) -> None:
        fewer_payments = payment_month.payments.limit(10)

        with pytest.raises(
            ValueError,
            match="the payments table's rows: 10, expected [0-9]+; the payments were not",
        ):
            payment_builder.summarize_payments(
                fewer_payments, payment_month.merchant_payment_date_counts
            )

    def test_summarize_payments_missing_column_raises_error(
        self, payment_builder: PaymentBuilder, payment_month: PaymentMonth
    ) -> None:
        with pytest.raises(KeyError, match="the table has no decline_source column"):
            payment_builder.summarize_payments(
                payment_month.payments.drop("decline_source"),
                payment_month.merchant_payment_date_counts,
            )

    def test_build_payments_event_ts_after_version_start(
        self, spark: SparkSession, payment_builder: PaymentBuilder
    ) -> None:
        # 54,000 seconds is 15:00 Eastern: the version took effect then.
        slots = make_slots(
            spark,
            [
                (merchant_id, date(2026, 3, 10), segment, index)
                for merchant_id, segment in (
                    ("mer_00101", "ecommerce"),
                    ("mer_00301", "restaurants"),
                )
                for index in range(1, 201)
            ],
            sells_from_second=54000,
        )
        eastern_ts = F.from_utc_timestamp("event_ts", EASTERN_TIME_ZONE)
        eastern_seconds = (
            F.hour(eastern_ts) * 3600 + F.minute(eastern_ts) * 60 + F.second(eastern_ts)
        )

        times = (
            payment_builder.build_payments(slots, MARCH_2026)
            .select(
                "channel",
                F.to_date(eastern_ts).alias("eastern_date"),
                eastern_seconds.alias("seconds"),
            )
            .collect()
        )

        assert {row["eastern_date"] for row in times} == {date(2026, 3, 10)}
        assert {row["channel"] for row in times} == {"card_present", "card_not_present"}
        assert min(row["seconds"] for row in times) >= 54000
        assert (
            max(row["seconds"] for row in times if row["channel"] == "card_present")
            < 23 * 3600
        )

    def test_build_payments_version_after_last_hour_raises_error(
        self, spark: SparkSession, payment_builder: PaymentBuilder
    ) -> None:
        slots = make_slots(
            spark,
            [
                ("mer_00301", date(2026, 3, 10), "restaurants", index)
                for index in range(1, 21)
            ],
            sells_from_second=23 * 3600 + 60,
        )

        payments = payment_builder.build_payments(slots, MARCH_2026)

        with pytest.raises(
            SparkRuntimeException,
            match="merchant mer_00301 sells from second 82860 of 2026-03-10, after the "
            "last hour of channel card_present",
        ):
            payments.collect()

    def test_build_payments_segment_without_mean_ticket_raises_error(
        self,
        spark: SparkSession,
        payment_builder: PaymentBuilder,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # The segment gets a channel, so only the amount can stop the job.
        monkeypatch.setattr(
            payments_module,
            "CARD_NOT_PRESENT_SEGMENTS",
            (*payments_module.CARD_NOT_PRESENT_SEGMENTS, "travel"),
        )
        slots = make_slots(spark, [("mer_00001", date(2026, 3, 2), "travel", 1)])

        payments = payment_builder.build_payments(slots, MARCH_2026)

        with pytest.raises(
            SparkRuntimeException, match="no mean ticket for segment travel"
        ):
            payments.collect()

    def test_build_payments_unknown_segment_raises_error(
        self, spark: SparkSession, payment_builder: PaymentBuilder
    ) -> None:
        slots = make_slots(spark, [("mer_00001", date(2026, 3, 2), "travel", 1)])

        payments = payment_builder.build_payments(slots, MARCH_2026)

        with pytest.raises(SparkRuntimeException, match="no channel for segment travel"):
            payments.collect()

    def test_build_payments_missing_column_raises_error(
        self, spark: SparkSession, payment_builder: PaymentBuilder
    ) -> None:
        slots = make_slots(spark, [("mer_00001", date(2026, 3, 2), "retail", 1)]).drop(
            "payment_index"
        )

        with pytest.raises(KeyError, match="the table has no payment_index column"):
            payment_builder.build_payments(slots, MARCH_2026)


class TestBuildCardBins:
    """Tests of build_card_bins: the fixed BIN pool."""

    def test_build_card_bins_brands_types_and_countries(self) -> None:
        """SRC-1.7, SRC-C.8: 200 unique six-digit BINs, Visa from 4, Mastercard from 51
        to 55, with the pool's brand, type and country counts."""
        type_counts = Counter(
            (card_bin.card_brand, card_bin.card_type) for card_bin in CARD_BINS
        )
        non_us_counts = Counter(
            card_bin.card_brand
            for card_bin in CARD_BINS
            if card_bin.issuer_country != "US"
        )
        countries = Counter(card_bin.issuer_country for card_bin in CARD_BINS)

        assert len({card_bin.card_bin for card_bin in CARD_BINS}) == 200
        for card_bin in CARD_BINS:
            assert re.fullmatch(r"[0-9]{6}", card_bin.card_bin)
            if card_bin.card_brand == "visa":
                assert card_bin.card_bin.startswith("4")
            else:
                assert 51 <= int(card_bin.card_bin[:2]) <= 55
        assert type_counts == {
            ("visa", "credit"): 72,
            ("visa", "debit"): 52,
            ("visa", "prepaid"): 6,
            ("mastercard", "credit"): 38,
            ("mastercard", "debit"): 28,
            ("mastercard", "prepaid"): 4,
        }
        assert non_us_counts == {"visa": 7, "mastercard": 3}
        assert countries == {"US": 190, "CA": 2, "GB": 2, "MX": 2, "DE": 2, "BR": 2}
