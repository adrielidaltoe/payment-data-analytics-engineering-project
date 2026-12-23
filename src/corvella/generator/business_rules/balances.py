"""The internal ledger: each merchant's balance, reserve and losses, day by day.

`BalanceBuilder` keeps a simple ledger per merchant and US Eastern day, from
the tables the other business rules built (SRC-10.3 to SRC-10.7). It runs once,
after the last sale month, in four steps:

1. the ledger entries: one row per money movement (sales net of Corvella Pay's
   fees, refunds, chargebacks with their fee, and the later rounds' credits
   and debits);
2. the merchant days: every day of each merchant from its first day to
   `end_date`, with its status, its entries and its reserve contribution;
3. the ledger run: a fold over each merchant's days with `F.aggregate`, since
   each day starts from the day before's balances (task 28, decision A1);
4. the rows to report: a flag for the days Source 10 sends (decision D1).

The table keeps every day of the ledger, not only the reported ones, so the
report can check that the ledger balances to the cent (decisions G1 and H).
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Self

import pyspark.sql.functions as F
from dateutil.relativedelta import relativedelta
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    StringType,
)

from corvella.generator.business_rules.dispute_round_input import (
    join_rounds_to_disputes,
)
from corvella.generator.business_rules.dispute_rounds import (
    DISPUTE_ROUND_COLUMN_TYPES,
    FIRST_CHARGEBACK_STAGE,
    LOST_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    WON_OUTCOME,
)
from corvella.generator.business_rules.disputes import DISPUTE_COLUMN_TYPES
from corvella.generator.business_rules.later_rounds import (
    ARBITRATION_STAGE,
    PRE_ARBITRATION_STAGE,
)
from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    build_change_order,
)
from corvella.generator.business_rules.payment_path_format import (
    PAYMENT_PATH_COLUMN_TYPES,
    is_settled_payment,
)
from corvella.generator.business_rules.refunds import REFUND_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.columns import MONEY_TYPE, round_to_cent
from corvella.generator.core.count_report import CountReport
from corvella.generator.reference.seed_reader import SeedReader
from corvella.generator.scenario import GenerationScenario

CORVELLA_FEE_BY_CHANNEL: dict[str, tuple[Decimal, Decimal]] = {
    "card_not_present": (Decimal("0.029"), Decimal("0.30")),
    "card_present": (Decimal("0.026"), Decimal("0.10")),
}
"""Corvella Pay's fee on a sale, by channel: a rate and a fixed amount (SRC-10.3)."""

RESERVE_HOLD_DAYS = 90
"""Days a reserve contribution is held before its release (SRC-10.6)."""

MAX_LEDGER_DAYS = 1100
"""The most days the ledger runs: the fold's time grows faster than the days, so
a longer history is refused rather than run slowly (task 28, decision A1)."""

OPEN_STATUSES = ("active", "suspended")
"""The statuses of a merchant whose account is still open (decision D1)."""

LOSS_STATUSES = ("suspended", "closed")
"""The statuses under which a negative balance is covered or written off (SRC-10.7)."""

SALE_ENTRY = "sale"
REFUND_ENTRY = "refund"
CHARGEBACK_ENTRY = "chargeback"
CHARGEBACK_WON_ENTRY = "chargeback_won"
PRE_ARBITRATION_DEBITED_ENTRY = "pre_arbitration_debited"
ARBITRATION_WON_ENTRY = "arbitration_won"
"""The kinds of ledger entry (SRC-10.3, SRC-10.4)."""

SPEC_RUN_VOLUME_ROWS = 330000
"""SRC-V.1's volume of the merchant balances on the spec's 24-month run, in rows."""

WRITE_OFF_TARGET = 19000
"""SRC-B.3's written-off amount over the last 12 months of the spec's run, in dollars."""

WRITE_OFF_REPORT_MONTHS = 12
"""The months before `end_date` whose write-offs the report sums (SRC-B.3)."""

LEDGER_ENTRY_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "ledger_date": DateType(),
    "entry_kind": StringType(),
    "amount": MONEY_TYPE,
    "sales_amount": MONEY_TYPE,
}
"""The columns of the ledger entries, in order: `amount` is positive for a credit;
`sales_amount` is a sale's gross, for the reserve contribution, 0 otherwise."""

MERCHANT_DAY_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "balance_date": DateType(),
    "is_business_day": BooleanType(),
    "is_open": BooleanType(),
    "is_loss_covered": BooleanType(),
    "entries_amount": MONEY_TYPE,
    "contribution": MONEY_TYPE,
    "scheduled_release": MONEY_TYPE,
}
"""The columns of the merchant days, in order, the fold's input."""

BALANCE_COLUMN_TYPES: dict[str, DataType] = {
    "balance_date": DateType(),
    "merchant_id": StringType(),
    "available_balance": MONEY_TYPE,
    "reserve_balance": MONEY_TYPE,
    "written_off_amount": MONEY_TYPE,
    "entries_amount": MONEY_TYPE,
    "payout_amount": MONEY_TYPE,
    "is_reported": BooleanType(),
}
"""The columns of the balances table, in order: the SRC-10.2 columns, then the
hidden day's entries, payout and whether Source 10 reports the day."""

_PAYMENT_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: PAYMENT_PATH_COLUMN_TYPES[column_name]
    for column_name in (
        "merchant_id",
        "path",
        "channel",
        "captured_amount",
        "settlement_date",
    )
}
"""The columns of the payments table that the ledger reads."""

_REFUND_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: REFUND_COLUMN_TYPES[column_name]
    for column_name in ("merchant_id", "refund_amount", "settlement_date")
}
"""The columns of the refunds table that the ledger reads."""

_ROUND_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: DISPUTE_ROUND_COLUMN_TYPES[column_name]
    for column_name in (
        "dispute_id",
        "stage",
        "outcome",
        "opened_ts",
        "round_amount",
        "merchant_accepted_ts",
        "ruling_ts",
        "returned_amount",
    )
}
"""The columns of the rounds table that the ledger reads."""

_DISPUTE_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    column_name: DISPUTE_COLUMN_TYPES[column_name]
    for column_name in ("dispute_id", "merchant_id")
}
"""The columns of the disputes table that the ledger reads: each round's merchant."""

_VERSION_INPUT_COLUMN_TYPES: dict[str, DataType] = {
    **{
        column_name: CHANGE_COLUMN_TYPES[column_name]
        for column_name in ("merchant_id", "updated_at", "change_kind", "status")
    },
    "reserve_rate": DecimalType(5, 4),
}
"""The columns of the versions table that the merchant days read."""

_VALID_FROM_COLUMN = "valid_from"
_VALID_UNTIL_COLUMN = "valid_until"
_CHANGE_ORDER_COLUMN = "change_order"
_SALES_AMOUNT_COLUMN = "sales_amount"
_HAS_DAY_COLUMN = "has_day"
_DAYS_COLUMN = "days"
_IS_KEPT_COLUMN = "is_kept"
_LEDGER_COLUMN = "ledger"
"""Temporary columns of the steps."""


@dataclass(frozen=True)
class _LedgerEntryRule:
    """How one kind of round gives a ledger entry.

    Attributes:
        entry_kind: The entry's kind, such as `chargeback`.
        applies: Whether a round gives this entry.
        ledger_ts: When the money moves.
        amount: The amount, positive for a credit.
    """

    entry_kind: str
    applies: Column
    ledger_ts: Column
    amount: Column


class BalanceBuilder:
    """Builds the internal ledger of every merchant, one row per merchant and day.

    Example:
        balance_builder = BalanceBuilder.from_seeds(scenario, calendar, seed_reader)
        balances = balance_builder.build_balances(
            merchant_versions, payments, refunds, disputes, dispute_rounds
        )
        balance_builder.summarize_balances(balances).write_to_log(logger)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        dispute_fee: Decimal,
    ) -> None:
        """Create the builder for one run.

        Args:
            scenario: The run's settings: its window and `payments_start`.
            calendar: The calendar, for Eastern dates and business days.
            dispute_fee: The `dispute_fee` policy threshold, charged on each
                chargeback (SRC-10.4).

        Raises:
            ValueError: If `dispute_fee` is below 0, or the run has more than
                `MAX_LEDGER_DAYS` days from `payments_start` to `end_date`.
        """
        if dispute_fee < 0:
            raise ValueError(f"dispute_fee must not be below 0, got {dispute_fee}")
        ledger_day_count = (scenario.end_date - scenario.payments_start).days + 1
        if ledger_day_count > MAX_LEDGER_DAYS:
            raise ValueError(
                f"the ledger runs {ledger_day_count} days, from "
                f"{scenario.payments_start} to {scenario.end_date}; the fold is "
                f"sized for at most {MAX_LEDGER_DAYS} days (task 28, decision A1)"
            )
        self._scenario = scenario
        self._calendar = calendar
        self._dispute_fee = dispute_fee

    @classmethod
    def from_seeds(
        cls,
        scenario: GenerationScenario,
        calendar: BusinessCalendar,
        seed_reader: SeedReader,
    ) -> Self:
        """Create the builder with the `dispute_fee` valid on `start_date`.

        Args:
            scenario: The run's settings.
            calendar: The calendar, for Eastern dates and business days.
            seed_reader: The dbt seeds, for the `dispute_fee` threshold.

        Returns:
            The builder.

        Raises:
            KeyError: If the seed has no `dispute_fee` valid on `start_date`.
            ValueError: As `BalanceBuilder` raises it.
        """
        dispute_fee = seed_reader.get_threshold_value("dispute_fee", scenario.start_date)
        return cls(scenario, calendar, dispute_fee)

    def build_balances(
        self,
        merchant_versions: DataFrame,
        payments: DataFrame,
        refunds: DataFrame,
        disputes: DataFrame,
        dispute_rounds: DataFrame,
    ) -> DataFrame:
        """Build the ledger of every merchant, from its first day to `end_date`.

        Args:
            merchant_versions: The merchant versions, for the status and the
                reserve rate of each day.
            payments: The finished payments table, for the settled sales.
            refunds: The refunds table, ordinary and alert refunds.
            disputes: The disputes, for each round's merchant.
            dispute_rounds: The rounds of every stage.

        Returns:
            One row per merchant and day, with the columns of
            `BALANCE_COLUMN_TYPES` in order. Spark computes nothing yet.

        Raises:
            KeyError: If a table lacks a column the ledger reads.
            TypeError: If one of those columns has another type.
        """
        ledger_entries = self.build_ledger_entries(
            payments, refunds, disputes, dispute_rounds
        )
        merchant_days = self.build_merchant_days(merchant_versions, ledger_entries)
        return self.run_ledger(merchant_days)

    def build_ledger_entries(
        self,
        payments: DataFrame,
        refunds: DataFrame,
        disputes: DataFrame,
        dispute_rounds: DataFrame,
    ) -> DataFrame:
        """Build one row per money movement, dated on its US Eastern ledger day.

        Sales settle net of Corvella Pay's fee, rounded half up to the cent per
        sale (SRC-10.3); refunds settle with their batch; a chargeback debits
        its amount and the dispute fee on its notice; a won first round or
        arbitration credits its amount back; an accepted or lost
        pre-arbitration debits its amount again (SRC-10.4). Entries dated
        after `end_date` are left out.

        Args:
            payments: The finished payments table.
            refunds: The refunds table.
            disputes: The disputes, for each round's merchant.
            dispute_rounds: The rounds of every stage.

        Returns:
            The columns of `LEDGER_ENTRY_COLUMN_TYPES`. The Spark job stops on a
            sale with an unknown channel, an entry without a date, or a round
            that is not valid (see `join_rounds_to_disputes`).

        Raises:
            KeyError: If a table lacks a column the ledger reads.
            TypeError: If one of those columns has another type.
        """
        check_column_types(payments, _PAYMENT_INPUT_COLUMN_TYPES)
        check_column_types(refunds, _REFUND_INPUT_COLUMN_TYPES)
        sale_entries = payments.where(is_settled_payment()).select(
            "merchant_id",
            F.col("settlement_date").alias("ledger_date"),
            F.lit(SALE_ENTRY).alias("entry_kind"),
            (F.col("captured_amount") - _build_corvella_fee())
            .cast(MONEY_TYPE)
            .alias("amount"),
            F.col("captured_amount").alias(_SALES_AMOUNT_COLUMN),
        )
        refund_entries = refunds.select(
            "merchant_id",
            F.col("settlement_date").alias("ledger_date"),
            F.lit(REFUND_ENTRY).alias("entry_kind"),
            (-F.col("refund_amount")).cast(MONEY_TYPE).alias("amount"),
            _build_zero().alias(_SALES_AMOUNT_COLUMN),
        )
        round_entries = self._build_round_entries(disputes, dispute_rounds)
        end_date = F.lit(self._scenario.end_date)
        return (
            sale_entries.unionByName(refund_entries)
            .unionByName(round_entries)
            .withColumn("ledger_date", _check_ledger_date())
            .where(F.col("ledger_date") <= end_date)
            .select(*LEDGER_ENTRY_COLUMN_TYPES)
        )

    def build_merchant_days(
        self, merchant_versions: DataFrame, ledger_entries: DataFrame
    ) -> DataFrame:
        """Build every day of each merchant, with its entries and reserve movements.

        A merchant's days run from its first version (or `payments_start`, if
        later) to `end_date`. Each day has the status and reserve rate of the
        last version that took effect by its end, the day's entries summed, the
        reserve contribution (the reserve rate times the day's settled sales,
        rounded to the cent, SRC-10.5), and the contribution made
        `RESERVE_HOLD_DAYS` days before, due for release (SRC-10.6).

        Args:
            merchant_versions: The merchant versions.
            ledger_entries: The entries, as `build_ledger_entries` returned them.

        Returns:
            The columns of `MERCHANT_DAY_COLUMN_TYPES`. The Spark job stops,
            naming the merchant and the date, on an entry whose merchant has no
            day that date.

        Raises:
            KeyError: If a table lacks a column the step reads.
            TypeError: If one of those columns has another type.
        """
        check_column_types(merchant_versions, _VERSION_INPUT_COLUMN_TYPES)
        check_column_types(ledger_entries, LEDGER_ENTRY_COLUMN_TYPES)
        days = self._spread_versions_over_days(merchant_versions)
        daily_entries = (
            ledger_entries.groupBy(
                "merchant_id", F.col("ledger_date").alias("balance_date")
            )
            .agg(
                F.sum("amount").cast(MONEY_TYPE).alias("entries_amount"),
                F.sum(_SALES_AMOUNT_COLUMN).cast(MONEY_TYPE).alias(_SALES_AMOUNT_COLUMN),
            )
            .join(
                days.select(
                    "merchant_id", "balance_date", F.lit(True).alias(_HAS_DAY_COLUMN)
                ),
                ["merchant_id", "balance_date"],
                "left",
            )
            .where(_build_merchant_day_check())
            .drop(_HAS_DAY_COLUMN)
        )
        days_with_entries = (
            days.join(daily_entries, ["merchant_id", "balance_date"], "left")
            .withColumn("entries_amount", F.coalesce("entries_amount", _build_zero()))
            .withColumn(
                "contribution",
                round_to_cent(
                    F.col("reserve_rate")
                    * F.coalesce(_SALES_AMOUNT_COLUMN, _build_zero())
                ),
            )
        )
        releases = days_with_entries.select(
            "merchant_id",
            # A contribution is due for release RESERVE_HOLD_DAYS later.
            F.date_add("balance_date", RESERVE_HOLD_DAYS).alias("balance_date"),
            F.col("contribution").alias("scheduled_release"),
        )
        return (
            days_with_entries.join(releases, ["merchant_id", "balance_date"], "left")
            .select(
                "merchant_id",
                "balance_date",
                self._calendar.is_business_day(F.col("balance_date")).alias(
                    "is_business_day"
                ),
                F.col("status").isin(*OPEN_STATUSES).alias("is_open"),
                F.col("status").isin(*LOSS_STATUSES).alias("is_loss_covered"),
                "entries_amount",
                "contribution",
                F.coalesce("scheduled_release", _build_zero()).alias("scheduled_release"),
            )
            .select(*MERCHANT_DAY_COLUMN_TYPES)
        )

    def run_ledger(self, merchant_days: DataFrame) -> DataFrame:
        """Run each merchant's ledger over its days, in date order.

        A fold with `F.aggregate` carries the available balance and the reserve
        from day to day (decision A1). Each day, in this order:

        1. on a business day, a positive balance from the day before is paid
           out (SRC-10.5, decision B1);
        2. the scheduled release moves from the reserve to the available
           balance, at most what the reserve holds (SRC-10.6, decision C1);
        3. the day's entries are added, and its contribution moves from the
           available balance to the reserve;
        4. if the merchant is suspended or closed and the available balance is
           negative, the reserve covers it, the rest is written off, and the
           available balance becomes 0 (SRC-10.7).

        Args:
            merchant_days: The days, as `build_merchant_days` returned them.

        Returns:
            One row per merchant and day, with the columns of
            `BALANCE_COLUMN_TYPES` in order; `is_reported` marks the days from
            `start_date` when the merchant is open, holds money, or wrote off a
            loss (SRC-10.1, decision D1), and a closed merchant's first day
            holding nothing, its closing row.

        Raises:
            KeyError: If the days lack a column of `MERCHANT_DAY_COLUMN_TYPES`.
            TypeError: If one of those columns has another type.
        """
        check_column_types(merchant_days, MERCHANT_DAY_COLUMN_TYPES)
        day_fields = [
            column_name
            for column_name in MERCHANT_DAY_COLUMN_TYPES
            if column_name != "merchant_id"
        ]
        # sort_array orders the structs by their first field, balance_date.
        merchant_histories = merchant_days.groupBy("merchant_id").agg(
            F.sort_array(F.collect_list(F.struct(*day_fields))).alias(_DAYS_COLUMN)
        )
        ledger = F.aggregate(F.col(_DAYS_COLUMN), _build_start_state(), _run_ledger_day)[
            "rows"
        ]
        ledger_rows = merchant_histories.select(
            "merchant_id", F.explode(ledger).alias(_LEDGER_COLUMN)
        ).select("merchant_id", f"{_LEDGER_COLUMN}.*")
        history = Window.partitionBy("merchant_id").orderBy("balance_date")
        is_kept = F.col(_IS_KEPT_COLUMN)
        # The day after the last kept one is the closing row: its zero balances
        # show that the money is gone (code review of task 28).
        is_reported = is_kept | F.coalesce(F.lag(is_kept).over(history), F.lit(False))
        return (
            ledger_rows.withColumn(_IS_KEPT_COLUMN, self._is_kept())
            .withColumn("is_reported", is_reported)
            .select(*BALANCE_COLUMN_TYPES)
        )

    def summarize_balances(self, balances: DataFrame) -> CountReport:
        """Report the ledger's rows and losses, and check that it balances.

        Everything that came in (credits − debits) is either paid out or still
        held at `end_date`, apart from what was written off: a lost or doubled
        movement in the fold breaks the equation. It runs one Spark job: call it
        on the saved balances.

        Args:
            balances: The table `build_balances` returned.

        Returns:
            The "merchant balances report": the rows to report against SRC-V.1's
            volume, the last 12 months' write-off against SRC-B.3's target, and
            the ledger's balance, as information lines.

        Raises:
            KeyError: If the table lacks a column of `BALANCE_COLUMN_TYPES`.
            TypeError: If one of those columns has another type.
            ValueError: If the ledger doesn't balance to the cent.
        """
        check_column_types(balances, BALANCE_COLUMN_TYPES)
        end_date = self._scenario.end_date
        write_off_start = end_date - relativedelta(months=WRITE_OFF_REPORT_MONTHS)
        is_recent_write_off = (F.col("balance_date") > F.lit(write_off_start)) & (
            F.col("written_off_amount") > 0
        )
        held_amount = F.col("available_balance") + F.col("reserve_balance")
        totals = balances.agg(
            F.count(F.lit(1)).alias("day_count"),
            F.count(F.when(F.col("is_reported"), True)).alias("reported_count"),
            F.coalesce(F.sum("entries_amount"), _build_zero()).alias("entries_amount"),
            F.coalesce(F.sum("payout_amount"), _build_zero()).alias("payout_amount"),
            F.coalesce(F.sum("written_off_amount"), _build_zero()).alias(
                "written_off_amount"
            ),
            F.coalesce(
                F.sum(F.when(F.col("balance_date") == F.lit(end_date), held_amount)),
                _build_zero(),
            ).alias("held_amount"),
            F.coalesce(
                F.sum(F.when(is_recent_write_off, F.col("written_off_amount"))),
                _build_zero(),
            ).alias("recent_written_off_amount"),
            F.count_distinct(F.when(is_recent_write_off, F.col("merchant_id"))).alias(
                "recent_write_off_merchants"
            ),
        ).first()
        if totals is None:
            raise ValueError("the balances totals query returned no row")
        entries_amount = Decimal(totals["entries_amount"])
        payout_amount = Decimal(totals["payout_amount"])
        held = Decimal(totals["held_amount"])
        written_off = Decimal(totals["written_off_amount"])
        balance_line = (
            f"credits − debits {entries_amount:,.2f} = paid out {payout_amount:,.2f} "
            f"+ held {held:,.2f} − written off {written_off:,.2f}"
        )
        if entries_amount != payout_amount + held - written_off:
            raise ValueError(
                "the ledger doesn't balance: "
                f"{balance_line}; a movement was lost or counted twice"
            )
        return CountReport(
            title="merchant balances report",
            info_lines=(
                f"rows to report: {int(totals['reported_count']):,} of "
                f"{int(totals['day_count']):,} ledger days (SRC-V.1 about "
                f"{SPEC_RUN_VOLUME_ROWS:,} on the spec's window)",
                f"written off over the last {WRITE_OFF_REPORT_MONTHS} months: "
                f"${Decimal(totals['recent_written_off_amount']):,.2f} by "
                f"{int(totals['recent_write_off_merchants'])} merchants (SRC-B.3 about "
                f"${WRITE_OFF_TARGET:,} on the spec's window)",
                f"ledger balances: {balance_line} ok",
            ),
            count_checks=(),
        )

    def _build_round_entries(
        self, disputes: DataFrame, dispute_rounds: DataFrame
    ) -> DataFrame:
        """Build the entries of the rounds: chargebacks and the later rounds' money.

        Args:
            disputes: The disputes, for each round's merchant.
            dispute_rounds: The rounds of every stage.

        Returns:
            The columns of `LEDGER_ENTRY_COLUMN_TYPES`, one row per entry; a
            round gives none, one or two entries.
        """
        rounds = join_rounds_to_disputes(
            dispute_rounds,
            disputes,
            _ROUND_INPUT_COLUMN_TYPES,
            _DISPUTE_INPUT_COLUMN_TYPES,
            is_outcome_checked=True,
        )
        stage = F.col("stage")
        outcome = F.col("outcome")
        fee = F.lit(self._dispute_fee).cast(MONEY_TYPE)
        entry_rules = (
            _LedgerEntryRule(
                CHARGEBACK_ENTRY,
                stage == FIRST_CHARGEBACK_STAGE,
                F.col("opened_ts"),
                -(F.col("round_amount") + fee),
            ),
            _LedgerEntryRule(
                CHARGEBACK_WON_ENTRY,
                (stage == FIRST_CHARGEBACK_STAGE) & (outcome == WON_OUTCOME),
                F.col("ruling_ts"),
                F.col("returned_amount"),
            ),
            _LedgerEntryRule(
                PRE_ARBITRATION_DEBITED_ENTRY,
                (stage == PRE_ARBITRATION_STAGE)
                & outcome.isin(MERCHANT_ACCEPTED_OUTCOME, LOST_OUTCOME),
                F.when(
                    outcome == MERCHANT_ACCEPTED_OUTCOME, F.col("merchant_accepted_ts")
                ).otherwise(F.col("ruling_ts")),
                -F.col("round_amount"),
            ),
            _LedgerEntryRule(
                ARBITRATION_WON_ENTRY,
                (stage == ARBITRATION_STAGE) & (outcome == WON_OUTCOME),
                F.col("ruling_ts"),
                F.col("returned_amount"),
            ),
        )
        entries = F.array(
            *[
                F.when(
                    entry_rule.applies,
                    F.struct(
                        F.lit(entry_rule.entry_kind).alias("entry_kind"),
                        self._calendar.get_eastern_date_or_null(
                            entry_rule.ledger_ts
                        ).alias("ledger_date"),
                        entry_rule.amount.cast(MONEY_TYPE).alias("amount"),
                    ),
                )
                for entry_rule in entry_rules
            ]
        )
        return rounds.select(
            "merchant_id",
            F.explode(F.filter(entries, lambda entry: entry.isNotNull())).alias("entry"),
        ).select(
            "merchant_id",
            F.col("entry.ledger_date").alias("ledger_date"),
            F.col("entry.entry_kind").alias("entry_kind"),
            F.col("entry.amount").alias("amount"),
            _build_zero().alias(_SALES_AMOUNT_COLUMN),
        )

    def _spread_versions_over_days(self, merchant_versions: DataFrame) -> DataFrame:
        """Give each merchant day the status and reserve rate in force at its end.

        A version takes effect on the Eastern date of its `updated_at` and lasts
        until the day before the next version's date; of two versions on one
        day, the later one holds that day.

        Args:
            merchant_versions: The merchant versions.

        Returns:
            One row per merchant and day from `payments_start` to `end_date`,
            with `merchant_id`, `balance_date`, `status` and `reserve_rate`.
        """
        history = Window.partitionBy("merchant_id").orderBy(
            "updated_at", _CHANGE_ORDER_COLUMN
        )
        first_day = F.greatest(
            F.col(_VALID_FROM_COLUMN), F.lit(self._scenario.payments_start)
        )
        last_day = F.least(
            F.coalesce(
                F.date_sub(F.col(_VALID_UNTIL_COLUMN), 1),
                F.lit(self._scenario.end_date),
            ),
            F.lit(self._scenario.end_date),
        )
        return (
            merchant_versions.select(
                "merchant_id",
                "updated_at",
                build_change_order().alias(_CHANGE_ORDER_COLUMN),
                "status",
                "reserve_rate",
                self._calendar.get_eastern_date(F.col("updated_at")).alias(
                    _VALID_FROM_COLUMN
                ),
            )
            .withColumn(_VALID_UNTIL_COLUMN, F.lead(_VALID_FROM_COLUMN).over(history))
            .where(first_day <= last_day)
            .select(
                "merchant_id",
                F.explode(F.sequence(first_day, last_day)).alias("balance_date"),
                "status",
                "reserve_rate",
            )
        )

    def _is_kept(self) -> Column:
        """Check whether a ledger day is one Source 10 keeps (SRC-10.1, decision D1).

        A closed merchant's first day after the last kept one is reported too,
        as its closing row.

        Returns:
            A `boolean` column expression: true from `start_date` on a day the
            merchant is open, holds money, or wrote off a loss.
        """
        return (F.col("balance_date") >= F.lit(self._scenario.start_date)) & (
            F.col("is_open")
            | (F.col("reserve_balance") > 0)
            | (F.col("available_balance") != 0)
            | (F.col("written_off_amount") > 0)
        )


def _build_corvella_fee() -> Column:
    """Build Corvella Pay's fee on a sale, by its channel (SRC-10.3).

    Returns:
        A `decimal(18,2)` column expression, rounded half up to the cent. The
        Spark job stops on a channel without a fee.
    """
    unknown_channel_message = F.concat(
        F.lit("settled sale of merchant "),
        F.coalesce(F.col("merchant_id"), F.lit("null")),
        F.lit(" has channel '"),
        F.coalesce(F.col("channel"), F.lit("null")),
        F.lit(f"', not one of {sorted(CORVELLA_FEE_BY_CHANNEL)}"),
    )
    fee: Column = F.raise_error(unknown_channel_message)
    for channel, (rate, fixed_fee) in CORVELLA_FEE_BY_CHANNEL.items():
        fee = F.when(
            F.col("channel") == F.lit(channel),
            round_to_cent(F.col("captured_amount") * F.lit(rate) + F.lit(fixed_fee)),
        ).otherwise(fee)
    return fee.cast(MONEY_TYPE)


def _check_ledger_date() -> Column:
    """Check an entry's date, stopping the job on an entry without one.

    The check is in the date column itself, not a filter of its own: the later
    joins on the date let Spark infer a "date is not null" filter, which it ran
    before a separate check and so dropped the entry silently.

    Returns:
        A `date` column expression, the entry's `ledger_date`. The job stops,
        naming the entry's kind and merchant, if it is null.
    """
    missing_date_message = F.concat(
        F.lit("ledger entry "),
        F.col("entry_kind"),
        F.lit(" of merchant "),
        F.coalesce(F.col("merchant_id"), F.lit("null")),
        F.lit(" has no date"),
    )
    return F.when(
        F.col("ledger_date").isNull(), F.raise_error(missing_date_message)
    ).otherwise(F.col("ledger_date"))


def _build_merchant_day_check() -> Column:
    """Build the filter that stops the job on entries without a merchant day.

    Returns:
        A `boolean` column expression, true when the merchant has a day on the
        entries' date. The job stops, naming the merchant and the date,
        otherwise.
    """
    missing_day_message = F.concat(
        F.lit("merchant "),
        F.coalesce(F.col("merchant_id"), F.lit("null")),
        F.lit(" has ledger entries on "),
        F.col("balance_date").cast("string"),
        F.lit(" but no merchant day then (not onboarded, or not in the versions)"),
    )
    return F.when(
        F.col(_HAS_DAY_COLUMN).isNull(), F.raise_error(missing_day_message)
    ).otherwise(F.lit(True))


def _build_start_state() -> Column:
    """Build the fold's start: nothing available, nothing held, no rows yet.

    Returns:
        A `struct` column expression with `available`, `reserve` and `rows`.
    """
    row_type = (
        "array<struct<balance_date:date,available_balance:decimal(18,2),"
        "reserve_balance:decimal(18,2),written_off_amount:decimal(18,2),"
        "entries_amount:decimal(18,2),payout_amount:decimal(18,2),"
        "is_open:boolean>>"
    )
    return F.struct(
        _build_zero().alias("available"),
        _build_zero().alias("reserve"),
        F.array().cast(row_type).alias("rows"),
    )


def _run_ledger_day(state: Column, day: Column) -> Column:
    """Run one day of a merchant's ledger: payout, release, entries, loss.

    Args:
        state: The day before's `available` and `reserve`, and the rows so far.
        day: The day, with the fields of `MERCHANT_DAY_COLUMN_TYPES` but the
            merchant.

    Returns:
        The new state, with the day's row added to `rows`.
    """
    payout = F.when(
        day["is_business_day"], F.greatest(state["available"], _build_zero())
    ).otherwise(_build_zero())
    release = F.least(day["scheduled_release"], state["reserve"])
    reserve = _to_money(state["reserve"] + day["contribution"] - release)
    available = _to_money(
        state["available"]
        - payout
        + release
        + day["entries_amount"]
        - day["contribution"]
    )
    loss = F.when(day["is_loss_covered"] & (available < 0), -available).otherwise(
        _build_zero()
    )
    covered = F.least(_to_money(loss), reserve)
    written_off = _to_money(loss - covered)
    reserve_after_loss = _to_money(reserve - covered)
    available_after_loss = _to_money(available + loss)
    row = F.struct(
        day["balance_date"].alias("balance_date"),
        available_after_loss.alias("available_balance"),
        reserve_after_loss.alias("reserve_balance"),
        written_off.alias("written_off_amount"),
        day["entries_amount"].alias("entries_amount"),
        _to_money(payout).alias("payout_amount"),
        day["is_open"].alias("is_open"),
    )
    return F.struct(
        available_after_loss.alias("available"),
        reserve_after_loss.alias("reserve"),
        F.concat(state["rows"], F.array(row)).alias("rows"),
    )


def _to_money(amount: Column) -> Column:
    """Cast a sum of amounts back to the money type, as the fold's state needs.

    Args:
        amount: A `decimal` column expression, such as a sum of two amounts.

    Returns:
        A `decimal(18,2)` column expression.
    """
    return amount.cast(MONEY_TYPE)


def _build_zero() -> Column:
    """Build a zero amount of money, of the money type.

    Returns:
        A `decimal(18,2)` column expression.
    """
    return F.lit(Decimal("0.00")).cast(MONEY_TYPE)
