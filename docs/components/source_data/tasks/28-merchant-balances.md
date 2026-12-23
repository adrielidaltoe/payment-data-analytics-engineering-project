# Task 28: Merchant balances (Source 10)

**Status:** done · [Plan](../plan.md) · [PR #61](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/61)

## Why this task is needed

Every other source says what happened to a payment or a dispute. Only the internal ledger says what it cost: how much of each merchant's money Corvella Pay still holds, and what it lost when a merchant couldn't pay. Without it:

- question 8 (is each risky merchant's reserve enough to cover its open disputes?) and metric M15 (reserve coverage) have no reserve to divide;
- metric M13 (unrecovered losses, "the $1.9 million problem") and SRC-B.3's target of about $19,000 written off over the last 12 months have no data;
- the last ten rules of the source data spec (SRC-10.1 to SRC-10.7, SRC-B.3) stay untested.

This task keeps a simple ledger per merchant and day, from the tables the business rules already built, and writes it as one CSV a day.

## The rules, from the spec

- **SRC-10.1 Grain:** end-of-day balance per merchant, for every merchant that is active or still has money held.
- **SRC-10.2 Columns:** `balance_date` (the US Eastern ledger day), `merchant_id`, `available_balance`, `reserve_balance`, `written_off_amount`, none of them null.
- **SRC-10.3 Credits:** settled sales minus Corvella Pay's fees (2.9% + $0.30 card-not-present, 2.6% + $0.10 card-present); the amount recovered on a won first chargeback or a won arbitration. A won pre-arbitration moves no money.
- **SRC-10.4 Debits:** refunds; on each chargeback, the disputed amount plus the `dispute_fee` from the policy seed. When the merchant accepts or loses a pre-arbitration, its amount is debited again on that date, with no new fee. A lost arbitration moves no money.
- **SRC-10.5 Payouts:** each business day, a positive available balance is paid out, minus the reserve contribution (the reserve rate times that day's settled sales). Payouts are not a file.
- **SRC-10.6 Reserve release:** contributions are released into the available balance after 90 days.
- **SRC-10.7 Losses:** when the available balance is negative and the merchant is suspended or closed, the reserve covers it first; the rest is written off that day, and the available balance goes back to 0.
- **SRC-B.3 Unrecovered losses:** closed merchants keep receiving disputes on their past sales for up to 120 days, which their reserve doesn't fully cover. The target (about $19,000 over the last 12 months) is checked on the full run, in task 31.
- **SRC-F.1, SRC-F.2:** one CSV per day, arriving at 06:00 UTC the next day, named `merchant_balances_<YYYYMMDD>T06.csv`. **SRC-C.11:** the CSV conventions. **SRC-V.1:** about 330,000 rows over the window.

Three of these leave a choice the code has to make, so the spec needs a sentence more in each (decisions B, C and D below).

## Worked example

A card-not-present merchant with a 5% reserve rate (times in US Eastern ledger days):

| Day | What happens | Available after | Reserve after | Written off |
| --- | --- | --- | --- | --- |
| Mon | 10 sales of $100 settle: +$1,000 − fees $32.00 (10 × $3.20) − reserve $50.00 | 918.00 | 50.00 | 0.00 |
| Tue | Monday's 918.00 paid out at the start of the day; a $100 chargeback: −$100 − $15 fee | −115.00 | 50.00 | 0.00 |
| Wed | No payout (the balance is negative); 5 sales of $100: +$500 − $16.00 − $25.00 | 344.00 | 75.00 | 0.00 |

Ninety days after Monday, its $50.00 moves from the reserve into the available balance and is paid out the next business day.

Later the merchant is closed, with $40.00 left in reserve, and a dispute on an old sale arrives: available −$115.00, the reserve covers $40.00, $75.00 is written off, and both balances end at 0.00. That day's row exists only because of the write-off (decision D).

## What will be built

### `business_rules/balances.py` (new): `BalanceBuilder`

`BalanceBuilder(scenario, calendar, dispute_fee)`, with `from_seeds(scenario, calendar, seed_reader)` reading `dispute_fee` on `start_date`, as `DisputeRoundBuilder` reads `auto_accept_limit`. Its one public method:

`build_balances(merchant_versions, payments, refunds, disputes, dispute_rounds) -> DataFrame`: the `merchant_balances` table, the full daily ledger (decision H), built in four steps, each a `DataFrame -> DataFrame` function tested on its own:

1. **Ledger entries:** one row per money movement, with `merchant_id`, `ledger_date` (US Eastern), `entry_kind`, `amount` (positive for a credit) and `sales_amount` (the gross of a sale, 0 for the other kinds):

   | `entry_kind` | From | Date | Amount |
   | --- | --- | --- | --- |
   | `sale` | settled payments | `settlement_date` | `captured_amount` − Corvella's fee (rounded to the cent per sale, half up, by `channel`); `sales_amount` is `captured_amount` |
   | `refund` | refunds (ordinary and alert) | `settlement_date` | − `refund_amount` |
   | `chargeback` | first rounds | `opened_ts` | − (`round_amount` + `dispute_fee`) |
   | `chargeback_won` | first rounds won | `ruling_ts` | + `returned_amount` |
   | `pre_arbitration_debited` | pre-arbitrations accepted or lost | `merchant_accepted_ts` or `ruling_ts` | − `round_amount` |
   | `arbitration_won` | arbitrations won | `ruling_ts` | + `returned_amount` |

   Entries dated after `end_date` are left out. The rounds are joined to their disputes for the merchant with `join_rounds_to_disputes` (decision E), outcome checked.
2. **Merchant days:** every day of each merchant from `payments_start` (or its onboarding date, if later) to `end_date`, with whether it is a business day, the status and reserve rate in force at the end of the day (from `merchant_versions`), the day's entries summed, its contribution (the reserve rate × the day's `sales_amount`, rounded to the cent), and the contribution made 90 days before (the scheduled release).
3. **Ledger run (decision A):** for each merchant, a fold over its days in date order, with the available balance and the reserve as its state. Each day, in this order:
   1. on a business day, a positive balance from the day before is paid out (decision B);
   2. the scheduled release moves from the reserve to the available balance, at most what the reserve holds (decision C);
   3. the day's entries are added, and its contribution moves from the available balance to the reserve;
   4. if the merchant is suspended or closed and the available balance is negative, the reserve covers it, the rest is written off, and the available balance becomes 0.
4. **Rows to report (decisions D and H):** `is_reported` is true from `start_date` on each day the merchant is open (active or suspended), holds money (a reserve above 0 or an available balance other than 0), or wrote off a loss. Every day stays in the table, so the ledger can be checked whole.

**Output columns:** `balance_date`, `merchant_id`, `available_balance`, `reserve_balance`, `written_off_amount` (SRC-10.2, all `DECIMAL(18,2)` but the first two), then the hidden `entries_amount` (the day's credits − debits) and `payout_amount` (paid out that day), which the report needs to check that the ledger balances (decision G), and `is_reported` (decision H). One row per merchant and day, from its first day to `end_date`: about 1 million rows on the full run.

**Checks:** the input columns and types (`check_column_types`, KeyError, TypeError); `dispute_fee` not below 0 (ValueError); the run's days, from `payments_start` to `end_date`, no more than `MAX_LEDGER_DAYS` (ValueError, decision A). The Spark job stops, naming the merchant and the date, on an entry whose merchant has no day that date (a sale before onboarding, a merchant missing from the versions), and on an entry with no date (a refund without its `settlement_date`).

**`summarize_balances(balances) -> CountReport`**, the "merchant balances report" (decision G):

```
merchant balances report
rows to report: 328,410 of 1,012,300 ledger days (SRC-V.1 about 330,000 on the spec's window)
written off over the last 12 months: $17,902.10 by 14 merchants (SRC-B.3 about $19,000 on the spec's window)
ledger balances: credits − debits 41,280,512.80 = paid out 41,102,330.15 + held 196,823.40 − written off 18,640.75 ok
```

(illustrative numbers). The last line is exact: a lost or doubled movement stops the run.

Usage:

```python
balance_builder = BalanceBuilder.from_seeds(scenario, calendar, seed_reader)
balances = balance_builder.build_balances(
    merchant_versions, payments, refunds, disputes, dispute_rounds
)
balance_builder.summarize_balances(balances).write_to_log(logger)
```

Constants: `CORVELLA_FEE_BY_CHANNEL` (rate and fixed fee, SRC-10.3), `RESERVE_HOLD_DAYS = 90` (SRC-10.6), `MAX_LEDGER_DAYS = 1100` (decision A), the six entry kinds, `SPEC_RUN_VOLUME_ROWS = 330000`, `WRITE_OFF_TARGET = 19000`.

### `sources/merchant_balances.py` (new): `MerchantBalancesSource`

A `SourceGenerator`, like `MerchantsSource`.

- **`source_name`:** `merchant_balances`. **`columns`:** the SRC-10.2 columns with their types; the hidden `entries_amount`, `payout_amount` and `is_reported` are not written. **`order_columns`:** `("balance_date", "merchant_id")`. **`input_entities`:** `("merchant_balances",)`.
- **`_select_source_table`:** the rows with `is_reported`, and the five columns. The day `end_date` arrives the next day, so the arrival policy drops it (SRC-C.1).
- **`summarize_source_table(source_table, balances) -> CountReport`:** rows, exact, against the balances the arrival policy keeps.

### `sources/factory.py` (changed): `build_merchant_balances_source`

`NextDayFiles(scenario, calendar, "merchant_balances", "balance_date", 6)`, no traps, `CsvWriter`; registered in `SOURCE_BUILDERS`.

### Shared code

- `join_rounds_to_disputes` moves from `sources/dispute_round_input.py` to `business_rules/dispute_round_input.py` (decision E). The two sources import it from there; same notices and actions.
- `settlement.py`'s private `_round_to_cent` moves to `core/columns.py` as `round_to_cent`, used by settlement and the balances. Same fees.

### Checks

| Check | How |
| --- | --- |
| Input columns and types | `check_column_types` on every table (KeyError, TypeError) |
| `dispute_fee` below 0 | ValueError naming the value |
| More days than `MAX_LEDGER_DAYS` | ValueError naming the days and the limit (decision A) |
| Round without its dispute, unknown stage or outcome | the Spark job stops, naming the dispute (shared join) |
| Entry without a merchant day, or without a date | the Spark job stops, naming the merchant and the date |
| Sale with a channel without a fee | the Spark job stops, naming the merchant and the channel (added while coding) |
| The ledger balances | the report's exact line (ValueError, with the amounts) |
| Every balance written | the source report's exact rows check (ValueError) |
| Rows after `end_date` | dropped by the arrival policy (SRC-C.1) |

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-10.1 Grain | All of it, with decision D's wording | — |
| SRC-10.2 Columns | All of it | — |
| SRC-10.3, SRC-10.4 Credits and debits | Each entry kind, amount and date | — |
| SRC-10.5 Payouts | Decision B's timing | — |
| SRC-10.6 Reserve release | After 90 days, capped at what is left | — |
| SRC-10.7 Losses | Reserve first, then written off | — |
| SRC-B.3 Unrecovered losses | A closed merchant's late dispute written off; the report's line | The target, on the full run (task 31) |
| SRC-F.1, SRC-F.2 Delivery and file names | Source 10 | — |
| SRC-C.11 CSV | The balances file | — |
| SRC-C.4 Reproducibility | Same tables, same balances | — |

After this task, the rule coverage command should list only SRC-6.3 (the silver dbt models).

## Tests

### `tests/generator/business_rules/test_balances.py` (new)

On hand-made tables of two or three merchants over a few weeks, so each amount can be worked out by hand, and on the month's tables (conftest) for a run of real size.

| Test | Rules | Checks |
| --- | --- | --- |
| `TestBalanceBuilder.test_build_balances_spec_columns_in_order` | SRC-10.2 | the columns, their order and types; no nulls |
| `test_build_ledger_entries_sales_net_of_fees` | SRC-10.3 | card-present and card-not-present fees per sale, rounded half up; the contribution at the day's reserve rate |
| `test_build_ledger_entries_refunds_and_chargebacks` | SRC-10.4 | a refund on its settlement date; a chargeback with the fee on its notice date |
| `test_build_ledger_entries_later_rounds` | SRC-10.3, SRC-10.4 | first round won credited; pre-arbitration won nothing, accepted or lost debited without a fee; arbitration won credited, lost nothing |
| `test_build_ledger_entries_after_end_date_left_out` | SRC-C.1 | an entry dated after `end_date` is not counted |
| `test_build_ledger_entries_unknown_channel_raises_error` | SRC-10.3 | a sale whose channel has no fee stops the job, naming it (added while coding) |
| `test_build_balances_worked_example` | SRC-10.3 to SRC-10.5 | the three days of the worked example, to the cent |
| `test_build_balances_no_payout_on_weekend` | SRC-10.5 | the balance builds up from Friday to Monday's payout |
| `test_build_balances_reserve_released_after_90_days` | SRC-10.6 | a contribution moves to the available balance on day 90, then is paid out |
| `test_build_balances_closed_merchant_loss_covered_then_written_off` | SRC-10.7, SRC-B.3 | a dispute after closure: the reserve covers part, the rest is written off, both balances 0 |
| `test_build_balances_release_capped_after_loss` | SRC-10.6, SRC-10.7 | a release after the reserve was used releases only what is left |
| `test_build_balances_active_merchant_negative_balance_kept` | SRC-10.7 | an active merchant's negative balance carries over, nothing written off |
| `test_build_balances_rows_reported` | SRC-10.1 | every day from the merchant's first day in the table; `is_reported` from `start_date`, while open, holding money, on a write-off day, and on the closing row |
| `test_build_balances_closed_merchant_closing_row` | SRC-10.1 | a closed merchant's first day holding nothing reported with zero balances, the next day not (code review) |
| `test_build_balances_month_tables_balance` | SRC-10.1, SRC-10.5 | on the month's tables, the ledger balances to the cent |
| `test_build_balances_same_inputs_same_table` | SRC-C.4 | two builds give the same rows |
| `test_build_balances_entry_without_merchant_day_raises_error` | SRC-10.1 | the job stops, naming the merchant and the date |
| `test_build_balances_entry_without_date_raises_error` | SRC-10.4 | the job stops, naming the merchant |
| `test_build_balances_missing_column_raises_error` | SRC-10.2 | KeyError naming the column (parametrized over the five tables) |
| `test_init_negative_dispute_fee_raises_error` | SRC-10.4 | ValueError naming the value |
| `test_init_history_longer_than_limit_raises_error` | SRC-10.1 | a window past `MAX_LEDGER_DAYS` days: ValueError naming the days and the limit |
| `test_from_seeds_reads_dispute_fee` | SRC-10.4 | 15.00 from the real seed, in a chargeback's debit |
| `test_summarize_balances_counts` | SRC-10.1, SRC-B.3 | the report's exact lines on the hand-made table |
| `test_summarize_balances_unbalanced_ledger_raises_error` | SRC-10.5 | a lost payout stops the run, with the amounts |

### `tests/generator/sources/test_merchant_balances.py` (new)

| Test | Rules | Checks |
| --- | --- | --- |
| `test_build_source_table_spec_columns_in_order` | SRC-10.2 | the five columns, without the hidden ones |
| `test_build_source_table_reported_rows_only` | SRC-10.1 | the rows without `is_reported` are not written |
| `test_build_source_table_next_day_files` | SRC-F.1 | each day's rows arrive at 06:00 UTC the next day |
| `test_build_source_table_end_date_rows_dropped` | SRC-C.1 | the rows of `end_date` are not in the table |
| `test_write_files_writes_daily_csv_files` | SRC-F.2, SRC-C.11 | `merchant_balances_<YYYYMMDD>T06.csv`, header row, amounts with two decimals |
| `test_build_source_table_missing_column_raises_error` | SRC-10.2 | KeyError naming the column |
| `test_summarize_source_table_counts` | SRC-10.1 | the report's exact lines |
| `test_summarize_source_table_lost_rows_raises_error` | SRC-10.1 | a dropped row stops the run, with the counts |

### Changed test files

- `tests/generator/sources/test_factory.py`: `test_create_merchant_balances_has_next_day_files` (06:00 UTC, no traps, CSV); the registry test covers the new entry.
- `tests/generator/sources/test_dispute_round_input.py` moves to `tests/generator/business_rules/` with its module (decision E); the notifications and case actions tests pass unchanged.
- `tests/generator/core/test_columns.py`: `TestRoundToCent.test_round_to_cent_half_up_to_money_type`; the settlement tests pass unchanged.

## Reuses

- `SourceGenerator`, `NextDayFiles` (built for this source and the merchants), `CsvWriter`.
- `join_rounds_to_disputes` (task 27, moved), `round_to_cent` (moved from settlement), `is_settled_payment` (payment path format).
- `BusinessCalendar.get_eastern_date` and `is_business_day`; `SeedReader.get_threshold_value`.
- `MERCHANT`, payment, refund, dispute and round column types for the input checks; the stage and outcome constants of the rounds.
- `CountReport`, `build_exact_count_check`, `check_count_matches`.

## Decisions to make

**A. How the ledger runs day after day.** Each day's balance depends on the day before, through the payouts, the capped release and the losses, so it can't be summed in one pass.

- **A1:** a fold in Spark: each merchant's days collected in date order, then `F.aggregate` carries the balance and the reserve from day to day and gives back each day's row. Pure Spark, no new library. A prototype at full scale (1,150 merchants × 850 days, about 1 million days) ran in 28 seconds on the local Spark of the tests.
- **A2:** window functions only. The payouts alone have a closed form (a running sum and a running minimum), but the release capped at what is left and the losses don't, so the rules would have to be simplified.
- **A3:** `applyInPandas`, a Python loop per merchant. Simple to read, but it needs pandas and pyarrow as declared dependencies, outside the fixed stack, and the plan says nothing runs per row.

- **Guard for A1:** the fold's time grows faster than the days, as each day's row is added to a growing list. Measured on the local Spark of the tests (2 cores, 2 GB driver), with 1,150 merchants each open every day:

  | Days per merchant | Merchant-days | Time | Query plan |
  | --- | --- | --- | --- |
  | 425 | 0.5 million | 13 s | 5,700 characters |
  | 850 (the spec's window and warm-up) | 1.0 million | 30 s | 5,700 characters |
  | 1,700 | 2.0 million | 101 s | 5,700 characters |

  The plan stays the same size, since the step is written once. `BalanceBuilder` refuses a run with more than `MAX_LEDGER_DAYS = 1100` days (about three years), naming the days and the limit, so a longer history fails at once instead of running slowly. A fold in yearly chunks (one per year, each starting from the year before's end state) would grow in line with the days, at the cost of three Spark passes; not worth it for the 24-month window.

Recommended: A1 with the guard.

**B. When the payout runs (a sentence more in SRC-10.5).** The spec says a positive balance is paid out each business day, but not whether before or after that day's movements.

- **B1:** at the start of each business day, the balance at the end of the day before is paid out if positive; the day's contribution moves from the available balance to the reserve on the day its sales settle. The end-of-day balance shows what came in that day, as the spec's example (1,240.18 on a Monday) does.
- **B2:** at the end of each business day, after its movements. The available balance is then 0 or negative on every business day.

Recommended: B1. The new SRC-10.5: "**Payouts:** at the start of each business day, a positive available balance from the day before is paid out. The reserve contribution (the reserve rate times that day's settled sales) moves from the available balance to the reserve on the day the sales settle. Payouts are not a source file; they only move the balance."

**C. What is released after a loss (a sentence more in SRC-10.6).** Once the reserve has covered a loss, the contributions it held are partly gone.

- **C1:** each day, the contribution made 90 days before is released, at most what the reserve still holds.
- **C2:** nothing is released once the merchant is suspended or closed. Its reserve then never empties, and a closed merchant keeps a row every day to `end_date`.

Recommended: C1. The new SRC-10.6: "**Reserve release:** each reserve contribution is released into the available balance after 90 days, or what is left of the reserve if losses have used it."

**D. Which days have a row (a sentence more in SRC-10.1).** A closed merchant whose reserve is gone still gets disputes on old sales (SRC-B.3): written off the same day, they leave both balances at 0, so "active or still has money held" gives that day no row, and the write-off would be in no file.

- **D1:** from `start_date`, a row for each day the merchant is open (active or suspended), holds money (a reserve above 0 or an available balance other than 0), or wrote off a loss. The ledger runs from `payments_start`, so the first rows carry the warm-up's sales.
- **D2:** D1, with rows from `payments_start`. About 15% more rows, past SRC-V.1's 330,000 ± 10%.

Recommended: D1. The new SRC-10.1: "**Grain.** End-of-day balance per merchant, from `start_date`, for every day the merchant is active or suspended, still has money held, or wrote off a loss. The ledger itself starts at `payments_start`, so the first day's balances include the warm-up's sales."

**E. Where the round join lives.** The balances need each round's merchant, from its dispute, and task 27 put `join_rounds_to_disputes` in `sources/`. A business rule importing from `sources/` would run the dependency backwards.

- **E1:** move `dispute_round_input.py` to `business_rules/`, unchanged; the two sources import it from there.
- **E2:** a join of its own in the balances, checking only what they need.

Recommended: E1, as CLAUDE.md asks for one shared check.

**F. Disputes with the unmatched reference trap (SRC-T.2).** 0.3% of disputes carry an `acquirer_reference` that matches no settlement line.

- **F1:** debited like any other. The trap is in the notice's reference; the ledger knows the dispute's merchant.
- **F2:** left out of the ledger.

Recommended: F1. The trap tests silver's matching, not the money.

**G. What the balances report checks.**

- **G1:** the ledger balances to the cent (credits − debits = paid out + held at the end − written off), from the hidden `entries_amount` and `payout_amount` columns of the table; information lines for the rows and the last 12 months' write-off.
- **G2:** information lines only.

Recommended: G1. A wrong step in the fold would otherwise show only as odd balances in the dashboard.

## Decisions made

Approved 2026-12-23:

- **A1 with the guard:** the ledger is a fold with `F.aggregate` over each merchant's days; `BalanceBuilder` refuses a run of more than `MAX_LEDGER_DAYS = 1100` days, as the fold's time grows faster than the days.
- **B1:** the payout runs at the start of each business day, on the day before's balance; the contribution moves to the reserve on the day the sales settle.
- **C1:** each day releases the contribution made 90 days before, at most what the reserve holds.
- **D1:** rows from `start_date`, while the merchant is open, holds money, or wrote off a loss that day.
- **E1:** `dispute_round_input.py` moves to `business_rules/`.
- **F1:** a dispute with an unmatched reference is debited like any other. Its sale settled and was paid to the merchant; only the notice's reference is wrong, and the case actions already treat its merchant as known (manual matching in the real process).
- **G1:** the report checks that the ledger balances to the cent, from the hidden `entries_amount` and `payout_amount` columns.
- **H (found while coding), option 1:** the table holds the full daily ledger, every merchant's every day from its first day to `end_date`, with a hidden `is_reported` flag computed from D1; the source writes only the flagged rows. Kept to D1's rows, the table would miss the warm-up's movements and a closed merchant's last payout, and the ledger check couldn't balance. Option 2 (an opening balance and a row for every day money moved) widened SRC-10.1 again; option 3 dropped the check.

## Spec changes (with the code, if approved)

The new SRC-10.1, SRC-10.5 and SRC-10.6 of decisions D, B and C.

## Code review

`/code-review` on the branch's diff (2026-12-23): one important finding.

- **A closed merchant's last file row still showed money held.** D1 didn't report the day its balances reached 0 (the final payout, or the release that empties the reserve), so a model taking each merchant's latest row would count money already gone. Options: report one closing row with zero balances (1), or keep D1 and state in the spec that a merchant missing from a day's file holds nothing (2). **Approved: 1.** `is_reported` is also true on the day after the last kept one; SRC-10.1 gains the clause "and on the first day a closed merchant holds nothing, with zero balances". New test `test_build_balances_closed_merchant_closing_row`; the reported-rows and report tests count the closing row.


## Result

- **Code:**
  - `BalanceBuilder` in `business_rules/balances.py`: the ledger entries (sales net of fees, refunds, chargebacks with the fee, the later rounds' money; decision F1), the merchant days, the fold with `F.aggregate` and its 1,100-day guard (A1), payouts at the start of each business day (B1), releases capped at what is left (C1), losses covered then written off; the full daily ledger with a hidden `is_reported` flag (D1, H) and a closed merchant's closing row (code review); the report's exact ledger balance (G1).
  - `MerchantBalancesSource` in `sources/merchant_balances.py`: the reported days, one CSV a day at 06:00 UTC. Registered in the factory.
  - `join_rounds_to_disputes` moved to `business_rules/dispute_round_input.py` (E1); `round_to_cent` moved to `core/columns.py`. Same notices, actions and fees.
- **Spec:** new SRC-10.1 (grain from `start_date`, write-off days and the closing row), SRC-10.5 (payout timing) and SRC-10.6 (release capped after losses). **Plan:** `balances.py`, `dispute_round_input.py` and `columns.py` in the code layout; task 28 ticked.
- **Report:** the lines on a closed merchant's hand-made ledger are in `test_summarize_balances_counts` and the PR.
- **Tests:** 940 pass in CI in 8.5 minutes (lint and unit tests, bundle validate and dbt build), with 99% line coverage (the lines not covered: the two in `disputes.py` and `later_rounds.py`, and a guard in `balances.py` for an aggregate returning no row). ruff, mypy and sqlfluff are clean; the rule coverage command lists only SRC-6.3, tested later by the silver dbt models, and no unknown IDs.
- **`/code-review`:** one important finding, fixed with the closing row (see Code review).
- **Not yet:** the orchestrator and saving each stage (task 29); the acceptance tests (task 30); the full run, where SRC-B.3's $19,000 write-off target is checked (task 31); linking a dispute to its sale (SRC-6.3) in the silver dbt models.
