"""Tests for the internal ledger: entries, merchant days, the fold and its report."""

from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.balances import (
    BALANCE_COLUMN_TYPES,
    MAX_LEDGER_DAYS,
    BalanceBuilder,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.scenario import GenerationScenario

TableMaker = Callable[[Mapping[str, DataType], list[dict[str, Any]]], DataFrame]

MONEY = DecimalType(18, 2)

SCENARIO = GenerationScenario(
    start_date=date(2026, 3, 1),
    end_date=date(2026, 6, 30),
    scale=0.001,
    seed=42,
    dispute_window_days=5,
)
"""A short window: payments start on Tuesday 24 February 2026, 127 ledger days."""

DISPUTE_FEE = Decimal("15.00")

VERSION_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "updated_at": TimestampType(),
    "change_kind": StringType(),
    "status": StringType(),
    "reserve_rate": DecimalType(5, 4),
}
PAYMENT_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "path": StringType(),
    "channel": StringType(),
    "captured_amount": MONEY,
    "settlement_date": DateType(),
}
REFUND_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "refund_amount": MONEY,
    "settlement_date": DateType(),
}
DISPUTE_TYPES: dict[str, DataType] = {
    "dispute_id": StringType(),
    "merchant_id": StringType(),
}
ROUND_TYPES: dict[str, DataType] = {
    "dispute_id": StringType(),
    "stage": StringType(),
    "outcome": StringType(),
    "opened_ts": TimestampType(),
    "round_amount": MONEY,
    "merchant_accepted_ts": TimestampType(),
    "ruling_ts": TimestampType(),
    "returned_amount": MONEY,
}
"""The columns the ledger reads from each table."""

MERCHANT = "mer_00001"
"""The merchant most tests follow."""


def at_noon(on_date: date) -> datetime:
    """Return 15:00 UTC on a date: 10:00 or 11:00 US Eastern, the same ledger day."""
    return datetime(on_date.year, on_date.month, on_date.day, 15, 0, tzinfo=UTC)


def make_version(
    merchant_id: str = MERCHANT,
    updated_at: datetime = datetime(2026, 2, 1, 14, 0, tzinfo=UTC),
    status: str = "active",
    reserve_rate: str = "0.0500",
    change_kind: str = "initial_extract",
) -> dict[str, Any]:
    """Make a merchant version."""
    return {
        "merchant_id": merchant_id,
        "updated_at": updated_at,
        "change_kind": change_kind,
        "status": status,
        "reserve_rate": Decimal(reserve_rate),
    }


def make_sales(
    settlement_date: date,
    sale_count: int,
    amount: str = "100.00",
    channel: str = "card_not_present",
    merchant_id: str = MERCHANT,
) -> list[dict[str, Any]]:
    """Make settled sales of one merchant on one day."""
    return [
        {
            "merchant_id": merchant_id,
            "path": "captured",
            "channel": channel,
            "captured_amount": Decimal(amount),
            "settlement_date": settlement_date,
        }
        for _ in range(sale_count)
    ]


def make_round(
    dispute_id: str,
    stage: str,
    outcome: str,
    opened_on: date,
    amount: str = "100.00",
    ruled_on: date | None = None,
    accepted_on: date | None = None,
) -> dict[str, Any]:
    """Make a round; a won round returns its amount and a lost one 0."""
    returned_amount = {"won": Decimal(amount), "lost": Decimal("0.00")}.get(outcome)
    return {
        "dispute_id": dispute_id,
        "stage": stage,
        "outcome": outcome,
        "opened_ts": at_noon(opened_on),
        "round_amount": Decimal(amount),
        "merchant_accepted_ts": at_noon(accepted_on) if accepted_on else None,
        "ruling_ts": at_noon(ruled_on) if ruled_on else None,
        "returned_amount": returned_amount,
    }


@pytest.fixture(scope="module")
def builder(spark: SparkSession) -> BalanceBuilder:
    """Return the builder of the short window, with a $15 dispute fee."""
    return BalanceBuilder(SCENARIO, BusinessCalendar(spark), DISPUTE_FEE)


@pytest.fixture(scope="module")
def make_inputs(make_table: TableMaker) -> Callable[..., dict[str, DataFrame]]:
    """Return a function that makes the five input tables from rows."""

    def make(
        versions: list[dict[str, Any]] | None = None,
        sales: list[dict[str, Any]] | None = None,
        refunds: list[dict[str, Any]] | None = None,
        disputes: list[dict[str, Any]] | None = None,
        rounds: list[dict[str, Any]] | None = None,
    ) -> dict[str, DataFrame]:
        return {
            "merchant_versions": make_table(
                VERSION_TYPES, versions if versions is not None else [make_version()]
            ),
            "payments": make_table(PAYMENT_TYPES, sales or []),
            "refunds": make_table(REFUND_TYPES, refunds or []),
            "disputes": make_table(DISPUTE_TYPES, disputes or []),
            "dispute_rounds": make_table(ROUND_TYPES, rounds or []),
        }

    return make


def build_balances(builder: BalanceBuilder, tables: dict[str, DataFrame]) -> DataFrame:
    """Build the balances from the five input tables."""
    return builder.build_balances(
        tables["merchant_versions"],
        tables["payments"],
        tables["refunds"],
        tables["disputes"],
        tables["dispute_rounds"],
    )


def collect_days(balances: DataFrame, merchant_id: str = MERCHANT) -> dict[date, Row]:
    """Collect one merchant's ledger rows, by date."""
    return {
        row["balance_date"]: row
        for row in balances.where(F.col("merchant_id") == merchant_id).collect()
    }


def summarize_day(row: Row) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """Return a day's available, reserve, written off and payout amounts."""
    return (
        row["available_balance"],
        row["reserve_balance"],
        row["written_off_amount"],
        row["payout_amount"],
    )


def amounts(*values: str) -> tuple[Decimal, ...]:
    """Turn amount strings into Decimals."""
    return tuple(Decimal(value) for value in values)


def collect_entries(entries: DataFrame) -> list[tuple[str, date, Decimal]]:
    """Collect the entries' kind, date and amount, sorted."""
    return sorted(
        (row["entry_kind"], row["ledger_date"], row["amount"])
        for row in entries.collect()
    )


class TestBalanceBuilder:
    """Tests for `BalanceBuilder`."""

    def test_build_balances_spec_columns_in_order(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.2: the columns, their order and types, without nulls."""
        balances = build_balances(
            builder, make_inputs(sales=make_sales(date(2026, 3, 2), 2))
        )

        assert [(field.name, field.dataType) for field in balances.schema.fields] == list(
            BALANCE_COLUMN_TYPES.items()
        )
        null_counts = balances.agg(
            *[
                F.count(F.when(F.col(column_name).isNull(), True)).alias(column_name)
                for column_name in BALANCE_COLUMN_TYPES
            ]
        ).first()
        assert null_counts is not None
        assert set(null_counts.asDict().values()) == {0}

    def test_build_ledger_entries_sales_net_of_fees(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.3, SRC-10.5: each sale net of its channel's fee, rounded half up;
        the day's contribution at its reserve rate, rounded to the cent."""
        sale_date = date(2026, 3, 2)
        tables = make_inputs(
            sales=make_sales(sale_date, 1, "100.00", "card_not_present")
            + make_sales(sale_date, 1, "100.00", "card_present")
            + make_sales(sale_date, 1, "12.50", "card_present")
        )
        entries = builder.build_ledger_entries(
            tables["payments"],
            tables["refunds"],
            tables["disputes"],
            tables["dispute_rounds"],
        )
        merchant_days = builder.build_merchant_days(tables["merchant_versions"], entries)
        sale_day = merchant_days.where(F.col("balance_date") == sale_date).first()

        # 2.9% + 0.30 = 3.20; 2.6% + 0.10 = 2.70; 0.325 + 0.10 = 0.425 -> 0.43.
        assert collect_entries(entries) == [
            ("sale", sale_date, Decimal("12.07")),
            ("sale", sale_date, Decimal("96.80")),
            ("sale", sale_date, Decimal("97.30")),
        ]
        assert sale_day is not None
        # 5% of 212.50 = 10.625 -> 10.63.
        assert sale_day["contribution"] == Decimal("10.63")
        assert sale_day["entries_amount"] == Decimal("206.17")

    def test_build_ledger_entries_refunds_and_chargebacks(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.4: a refund on its settlement date; a chargeback with the fee on
        its notice's US Eastern date."""
        chargeback = make_round("dsp_1", "first_chargeback", "expired", date(2026, 3, 2))
        # 02:00 UTC on 3 March is 21:00 on 2 March in US Eastern.
        chargeback["opened_ts"] = datetime(2026, 3, 3, 2, 0, tzinfo=UTC)
        tables = make_inputs(
            refunds=[
                {
                    "merchant_id": MERCHANT,
                    "refund_amount": Decimal("20.00"),
                    "settlement_date": date(2026, 3, 5),
                }
            ],
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[chargeback],
        )
        entries = builder.build_ledger_entries(
            tables["payments"],
            tables["refunds"],
            tables["disputes"],
            tables["dispute_rounds"],
        )

        assert collect_entries(entries) == [
            ("chargeback", date(2026, 3, 2), Decimal("-115.00")),
            ("refund", date(2026, 3, 5), Decimal("-20.00")),
        ]

    def test_build_ledger_entries_later_rounds(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.3, SRC-10.4: a won first round or arbitration credits its amount;
        an accepted or lost pre-arbitration debits it again, without a fee; a won
        pre-arbitration and a lost arbitration move nothing."""
        opened_on = date(2026, 3, 2)
        won_on = date(2026, 3, 10)
        rounds = [
            make_round("dsp_a", "first_chargeback", "won", opened_on, ruled_on=won_on),
            make_round(
                "dsp_a",
                "pre_arbitration",
                "merchant_accepted",
                date(2026, 3, 20),
                accepted_on=date(2026, 3, 24),
            ),
            make_round("dsp_b", "first_chargeback", "won", opened_on, ruled_on=won_on),
            make_round(
                "dsp_b",
                "pre_arbitration",
                "won",
                date(2026, 3, 20),
                ruled_on=date(2026, 4, 20),
            ),
            make_round("dsp_c", "first_chargeback", "won", opened_on, ruled_on=won_on),
            make_round(
                "dsp_c",
                "pre_arbitration",
                "lost",
                date(2026, 3, 20),
                ruled_on=date(2026, 4, 21),
            ),
            make_round(
                "dsp_c",
                "arbitration",
                "won",
                date(2026, 4, 30),
                ruled_on=date(2026, 5, 29),
            ),
            make_round("dsp_d", "first_chargeback", "won", opened_on, ruled_on=won_on),
            make_round(
                "dsp_d",
                "pre_arbitration",
                "lost",
                date(2026, 3, 20),
                ruled_on=date(2026, 4, 22),
            ),
            make_round(
                "dsp_d",
                "arbitration",
                "lost",
                date(2026, 4, 30),
                ruled_on=date(2026, 5, 28),
            ),
        ]
        tables = make_inputs(
            disputes=[
                {"dispute_id": dispute_id, "merchant_id": MERCHANT}
                for dispute_id in ("dsp_a", "dsp_b", "dsp_c", "dsp_d")
            ],
            rounds=rounds,
        )
        entries = builder.build_ledger_entries(
            tables["payments"],
            tables["refunds"],
            tables["disputes"],
            tables["dispute_rounds"],
        )

        chargeback = ("chargeback", opened_on, Decimal("-115.00"))
        won = ("chargeback_won", won_on, Decimal("100.00"))
        assert collect_entries(entries) == sorted(
            [
                *[chargeback] * 4,
                *[won] * 4,
                ("pre_arbitration_debited", date(2026, 3, 24), Decimal("-100.00")),
                ("pre_arbitration_debited", date(2026, 4, 21), Decimal("-100.00")),
                ("pre_arbitration_debited", date(2026, 4, 22), Decimal("-100.00")),
                ("arbitration_won", date(2026, 5, 29), Decimal("100.00")),
            ]
        )

    def test_build_ledger_entries_after_end_date_left_out(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-C.1: an entry dated after `end_date` is not counted."""
        tables = make_inputs(
            sales=make_sales(date(2026, 6, 30), 1) + make_sales(date(2026, 7, 1), 1)
        )
        entries = builder.build_ledger_entries(
            tables["payments"],
            tables["refunds"],
            tables["disputes"],
            tables["dispute_rounds"],
        )

        assert [row["ledger_date"] for row in entries.collect()] == [date(2026, 6, 30)]

    def test_build_ledger_entries_unknown_channel_raises_error(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.3: a sale whose channel has no fee stops the job, naming it."""
        tables = make_inputs(sales=make_sales(date(2026, 3, 2), 1, channel="phone"))
        entries = builder.build_ledger_entries(
            tables["payments"],
            tables["refunds"],
            tables["disputes"],
            tables["dispute_rounds"],
        )

        with pytest.raises(
            SparkRuntimeException,
            match=f"settled sale of merchant {MERCHANT} has channel 'phone'",
        ):
            entries.collect()

    def test_build_balances_worked_example(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.3, SRC-10.4, SRC-10.5: the task's worked example, to the cent."""
        monday, tuesday, wednesday, thursday = (
            date(2026, 3, 2),
            date(2026, 3, 3),
            date(2026, 3, 4),
            date(2026, 3, 5),
        )
        tables = make_inputs(
            sales=make_sales(monday, 10) + make_sales(wednesday, 5),
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[make_round("dsp_1", "first_chargeback", "expired", tuesday)],
        )
        days = collect_days(build_balances(builder, tables))

        assert summarize_day(days[monday]) == amounts("918.00", "50.00", "0.00", "0.00")
        assert summarize_day(days[tuesday]) == amounts(
            "-115.00", "50.00", "0.00", "918.00"
        )
        assert summarize_day(days[wednesday]) == amounts(
            "344.00", "75.00", "0.00", "0.00"
        )
        assert summarize_day(days[thursday]) == amounts("0.00", "75.00", "0.00", "344.00")

    def test_build_balances_no_payout_on_weekend(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.5: Friday's balance waits through the weekend for Monday's payout."""
        friday = date(2026, 3, 6)
        tables = make_inputs(sales=make_sales(friday, 1))
        days = collect_days(build_balances(builder, tables))

        # 100.00 - 3.20 fee - 5.00 reserve.
        for weekend_day in (friday, date(2026, 3, 7), date(2026, 3, 8)):
            assert summarize_day(days[weekend_day]) == amounts(
                "91.80", "5.00", "0.00", "0.00"
            )
        assert summarize_day(days[date(2026, 3, 9)]) == amounts(
            "0.00", "5.00", "0.00", "91.80"
        )

    def test_build_balances_reserve_released_after_90_days(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.6: a contribution moves to the available balance 90 days later,
        then is paid out the next business day."""
        tables = make_inputs(sales=make_sales(date(2026, 3, 2), 10))
        days = collect_days(build_balances(builder, tables))

        # 2 March + 90 days is Sunday 31 May; the payout runs on Monday 1 June.
        assert summarize_day(days[date(2026, 5, 30)]) == amounts(
            "0.00", "50.00", "0.00", "0.00"
        )
        assert summarize_day(days[date(2026, 5, 31)]) == amounts(
            "50.00", "0.00", "0.00", "0.00"
        )
        assert summarize_day(days[date(2026, 6, 1)]) == amounts(
            "0.00", "0.00", "0.00", "50.00"
        )

    def test_build_balances_closed_merchant_loss_covered_then_written_off(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.7, SRC-B.3: a dispute after closure is covered by the reserve
        first, the rest is written off, and both balances end at 0."""
        closed_on = date(2026, 3, 10)
        disputed_on = date(2026, 3, 16)
        tables = make_inputs(
            versions=[
                make_version(reserve_rate="0.1000"),
                make_version(
                    updated_at=at_noon(closed_on),
                    status="closed",
                    reserve_rate="0.1000",
                    change_kind="closure",
                ),
            ],
            sales=make_sales(date(2026, 3, 2), 4),
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[make_round("dsp_1", "first_chargeback", "expired", disputed_on)],
        )
        days = collect_days(build_balances(builder, tables))

        assert summarize_day(days[date(2026, 3, 13)]) == amounts(
            "0.00", "40.00", "0.00", "0.00"
        )
        # -115.00: 40.00 from the reserve, 75.00 written off.
        assert summarize_day(days[disputed_on]) == amounts(
            "0.00", "0.00", "75.00", "0.00"
        )

    def test_build_balances_release_capped_after_loss(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.6, SRC-10.7: after a loss used part of the reserve, the release
        gives back only what is left."""
        tables = make_inputs(
            versions=[
                make_version(reserve_rate="0.1000"),
                make_version(
                    updated_at=at_noon(date(2026, 3, 10)),
                    status="suspended",
                    reserve_rate="0.1000",
                    change_kind="suspension",
                ),
            ],
            sales=make_sales(date(2026, 3, 2), 4),
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[
                make_round(
                    "dsp_1", "first_chargeback", "expired", date(2026, 3, 16), "5.00"
                )
            ],
        )
        days = collect_days(build_balances(builder, tables))

        # -20.00 covered by the reserve: 20.00 left of the 40.00 contribution.
        assert summarize_day(days[date(2026, 3, 16)]) == amounts(
            "0.00", "20.00", "0.00", "0.00"
        )
        assert summarize_day(days[date(2026, 5, 31)]) == amounts(
            "20.00", "0.00", "0.00", "0.00"
        )
        assert summarize_day(days[date(2026, 6, 1)]) == amounts(
            "0.00", "0.00", "0.00", "20.00"
        )

    def test_build_balances_active_merchant_negative_balance_kept(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.7: an active merchant's negative balance carries over, unpaid and
        not written off."""
        disputed_on = date(2026, 3, 3)
        tables = make_inputs(
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[make_round("dsp_1", "first_chargeback", "expired", disputed_on)],
        )
        days = collect_days(build_balances(builder, tables))

        for later_day in (disputed_on, date(2026, 3, 4), date(2026, 6, 30)):
            assert summarize_day(days[later_day]) == amounts(
                "-115.00", "0.00", "0.00", "0.00"
            )

    def test_build_balances_rows_reported(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.1: every day from the merchant's first day is in the table;
        `is_reported` from `start_date`, while open, holding money, on the day
        of a write-off, and on a closed merchant's closing row."""
        onboarded = "mer_00002"
        tables = make_inputs(
            versions=[
                make_version(reserve_rate="0.1000"),
                make_version(
                    updated_at=at_noon(date(2026, 3, 10)),
                    status="closed",
                    reserve_rate="0.1000",
                    change_kind="closure",
                ),
                make_version(
                    merchant_id=onboarded,
                    updated_at=at_noon(date(2026, 4, 1)),
                    change_kind="onboarding",
                ),
            ],
            sales=make_sales(date(2026, 3, 2), 4),
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[
                make_round("dsp_1", "first_chargeback", "expired", date(2026, 3, 16))
            ],
        )
        balances = build_balances(builder, tables)
        closed_days = collect_days(balances)
        onboarded_days = collect_days(balances, onboarded)

        assert min(closed_days) == date(2026, 2, 24)
        assert max(closed_days) == date(2026, 6, 30)
        assert min(onboarded_days) == date(2026, 4, 1)
        reported = {day for day, row in closed_days.items() if row["is_reported"]}
        # From 1 March: open until the closure, then holding the reserve until the
        # write-off on 16 March empties it, then the closing row on 17 March.
        assert reported == {date(2026, 3, day_number) for day_number in range(1, 18)}
        assert all(row["is_reported"] for row in onboarded_days.values())

    def test_build_balances_closed_merchant_closing_row(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.1: a closed merchant's first day holding nothing is reported, with
        zero balances, and the days after it are not."""
        tables = make_inputs(
            versions=[
                make_version(reserve_rate="0.1000"),
                make_version(
                    updated_at=at_noon(date(2026, 3, 10)),
                    status="closed",
                    reserve_rate="0.1000",
                    change_kind="closure",
                ),
            ],
            sales=make_sales(date(2026, 3, 2), 4),
        )
        days = collect_days(build_balances(builder, tables))

        # The 40.00 reserve is released on Sunday 31 May and paid out on Monday.
        assert days[date(2026, 5, 31)]["is_reported"]
        assert summarize_day(days[date(2026, 6, 1)]) == amounts(
            "0.00", "0.00", "0.00", "40.00"
        )
        assert days[date(2026, 6, 1)]["is_reported"]
        assert not days[date(2026, 6, 2)]["is_reported"]

    def test_build_balances_same_inputs_same_table(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-C.4: two builds from the same tables give the same rows."""
        tables = make_inputs(
            sales=make_sales(date(2026, 3, 2), 3) + make_sales(date(2026, 3, 4), 2),
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[make_round("dsp_1", "first_chargeback", "lost", date(2026, 3, 3))],
        )

        first_rows = sorted(build_balances(builder, tables).collect())
        second_rows = sorted(build_balances(builder, tables).collect())

        assert first_rows == second_rows

    def test_build_balances_entry_without_merchant_day_raises_error(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.1: an entry of a merchant with no day on its date stops the job,
        naming the merchant and the date."""
        tables = make_inputs(
            sales=make_sales(date(2026, 3, 2), 1, merchant_id="mer_00009")
        )

        with pytest.raises(
            SparkRuntimeException,
            match="merchant mer_00009 has ledger entries on 2026-03-02 but no "
            "merchant day",
        ):
            build_balances(builder, tables).collect()

    def test_build_balances_entry_without_date_raises_error(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.4: an entry without a date stops the job, naming the merchant."""
        tables = make_inputs(
            refunds=[
                {
                    "merchant_id": MERCHANT,
                    "refund_amount": Decimal("20.00"),
                    "settlement_date": None,
                }
            ]
        )

        with pytest.raises(
            SparkRuntimeException,
            match=f"ledger entry refund of merchant {MERCHANT} has no date",
        ):
            build_balances(builder, tables).collect()

    @pytest.mark.parametrize(
        ("table_name", "column_name"),
        [
            ("merchant_versions", "reserve_rate"),
            ("payments", "channel"),
            ("refunds", "refund_amount"),
            ("disputes", "merchant_id"),
            ("dispute_rounds", "returned_amount"),
        ],
    )
    def test_build_balances_missing_column_raises_error(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
        table_name: str,
        column_name: str,
    ) -> None:
        """SRC-10.2: a table without a column the ledger reads raises a KeyError."""
        tables = make_inputs()
        tables[table_name] = tables[table_name].drop(column_name)

        with pytest.raises(KeyError, match=column_name):
            build_balances(builder, tables)

    def test_init_negative_dispute_fee_raises_error(self, spark: SparkSession) -> None:
        """A dispute fee below 0 raises a ValueError naming it."""
        with pytest.raises(
            ValueError, match="dispute_fee must not be below 0, got -1.00"
        ):
            BalanceBuilder(SCENARIO, BusinessCalendar(spark), Decimal("-1.00"))

    def test_init_history_longer_than_limit_raises_error(
        self, spark: SparkSession
    ) -> None:
        """A run with more ledger days than the fold is sized for raises a
        ValueError naming the days and the limit."""
        long_scenario = GenerationScenario(
            start_date=date(2023, 1, 1),
            end_date=date(2026, 6, 30),
            scale=0.001,
            seed=42,
            dispute_window_days=120,
        )

        with pytest.raises(
            ValueError,
            match=f"the ledger runs 1397 days, .* at most {MAX_LEDGER_DAYS} days",
        ):
            BalanceBuilder(long_scenario, BusinessCalendar(spark), DISPUTE_FEE)

    def test_from_seeds_reads_dispute_fee(
        self,
        spark: SparkSession,
        repository_root: Path,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.4: the dispute fee comes from the policy seed: 15.00."""
        seeded_builder = BalanceBuilder.from_seeds(
            SCENARIO,
            BusinessCalendar(spark),
            SeedReader(repository_root / "dbt" / "seeds"),
        )
        tables = make_inputs(
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[make_round("dsp_1", "first_chargeback", "expired", date(2026, 3, 3))],
        )
        entries = seeded_builder.build_ledger_entries(
            tables["payments"],
            tables["refunds"],
            tables["disputes"],
            tables["dispute_rounds"],
        )

        assert collect_entries(entries) == [
            ("chargeback", date(2026, 3, 3), Decimal("-115.00"))
        ]

    def test_build_balances_month_tables_balance(
        self,
        spark: SparkSession,
        month_scenario: GenerationScenario,
        month_payment_paths: DataFrame,
        month_all_refunds: DataFrame,
        month_disputes: DataFrame,
        month_first_rounds: DataFrame,
        make_table: TableMaker,
    ) -> None:
        """SRC-10.1, SRC-10.5: on the month's tables, over the spec's window, every
        merchant has a day from payments start and the ledger balances."""
        merchant_ids = [
            row["merchant_id"]
            for row in month_payment_paths.select("merchant_id").distinct().collect()
        ]
        versions = make_table(
            VERSION_TYPES,
            [
                make_version(
                    merchant_id=merchant_id,
                    updated_at=datetime(2024, 7, 1, 4, 0, tzinfo=UTC),
                )
                for merchant_id in merchant_ids
            ],
        )
        month_builder = BalanceBuilder(
            month_scenario, BusinessCalendar(spark), DISPUTE_FEE
        )
        balances = month_builder.build_balances(
            versions,
            month_payment_paths,
            month_all_refunds,
            month_disputes,
            month_first_rounds,
        ).localCheckpoint(eager=True)
        report = month_builder.summarize_balances(balances)
        ledger_days = (month_scenario.end_date - month_scenario.payments_start).days + 1

        assert balances.count() == len(merchant_ids) * ledger_days
        assert report.list_lines()[-1].endswith(" ok")

    def test_summarize_balances_counts(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.1, SRC-B.3: the report's lines on a closed merchant's ledger."""
        tables = make_inputs(
            versions=[
                make_version(reserve_rate="0.1000"),
                make_version(
                    updated_at=at_noon(date(2026, 3, 10)),
                    status="closed",
                    reserve_rate="0.1000",
                    change_kind="closure",
                ),
            ],
            sales=make_sales(date(2026, 3, 2), 4),
            disputes=[{"dispute_id": "dsp_1", "merchant_id": MERCHANT}],
            rounds=[
                make_round("dsp_1", "first_chargeback", "expired", date(2026, 3, 16))
            ],
        )

        report = builder.summarize_balances(build_balances(builder, tables))

        # 387.20 net of fees - 115.00 = 272.20 in; 347.20 paid out, 75.00 written off.
        assert report.title == "merchant balances report"
        assert report.list_lines() == [
            "rows to report: 17 of 127 ledger days (SRC-V.1 about 330,000 on the "
            "spec's window)",
            "written off over the last 12 months: $75.00 by 1 merchants (SRC-B.3 "
            "about $19,000 on the spec's window)",
            "ledger balances: credits − debits 272.20 = paid out 347.20 + held 0.00 "
            "− written off 75.00 ok",
        ]

    def test_summarize_balances_unbalanced_ledger_raises_error(
        self,
        builder: BalanceBuilder,
        make_inputs: Callable[..., dict[str, DataFrame]],
    ) -> None:
        """SRC-10.5: a lost payout stops the run, with the amounts."""
        balances = build_balances(
            builder, make_inputs(sales=make_sales(date(2026, 3, 2), 10))
        )
        lost_payout = balances.withColumn(
            "payout_amount",
            F.when(F.col("balance_date") == date(2026, 3, 3), F.lit(Decimal("0.00")))
            .otherwise(F.col("payout_amount"))
            .cast(MONEY),
        )

        with pytest.raises(
            ValueError,
            match="the ledger doesn't balance: credits − debits 968.00 = paid out "
            "50.00 \\+ held 0.00 − written off 0.00",
        ):
            builder.summarize_balances(lost_payout)
