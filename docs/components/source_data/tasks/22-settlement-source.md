# Task 22: Settlement source (Source 5)

**Status:** done · **PR:** [#54](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/54) · [Plan](../plan.md)

## Why this task is needed

Task 16 settled every captured payment: its settlement date, its acquirer reference and its fees. Task 19 settled every refund with its merchant's batch. Nothing writes the acquirer's settlement files yet. Without them:

- silver has no sales: a payment becomes a sale only through its settlement line;
- disputes and alerts can't be linked to their payment, because the settlement line is the only record that carries both the `payment_id` and the network's `acquirer_reference` (SRC-6.3);
- the adjustment trap (SRC-T.3) and the late settlement file (SRC-T.4) have nothing to put their defects in.

This task writes the source the way the acquirer sends it (SRC-F.1):

| # | Source | One file per | Arrives | Late files | Traps |
| --- | --- | --- | --- | --- | --- |
| 5 | `settlement_files` | Business day | 10:00 UTC on the settlement date | 2% of files, one business day late (SRC-B.5, SRC-T.4) | Adjustment lines on 0.05% of sales (SRC-T.3) |

Three things are new compared with the gateway sources:

1. **Two input tables.** A file holds sale lines (from the payments) and refund lines (from the refunds). A refund line carries the `acquirer_reference` of its sale, so the refunds are joined to the payments.
2. **Lines that belong to a file.** Each line has the acquirer's `file_name` and its `line_number` in that file. Both are set by the settlement date, before the arrival policy runs, so a late file keeps its own name and numbers when it arrives with the next day's file (task 9, decision 1).
3. **CSV.** The first source written with `CsvWriter` (task 8), and the first whose `file_prefix` (`settlement`) differs from its folder (`settlement_files`).

## The rules, from the spec

- **SRC-5.1:** each line has the columns `file_name`, `line_number`, `settlement_date`, `acquirer_reference`, `payment_id`, `transaction_type` (`sale`, `refund` or `adjustment`), `gross_amount`, `interchange_fee`, `network_fee`, `acquirer_fee`, `net_amount`, `currency` (always `USD`), in that order. `net_amount` is `gross_amount` less the three fees.
- **SRC-5.3:** refund and adjustment lines carry the reference of the sale they belong to.
- **SRC-5.5:** a refund line has the settled refund amount as a negative `gross_amount`, with zero fees, on its batch's settlement date. Voided payments never reach settlement (SRC-3.5).
- **SRC-5.6, SRC-T.3:** about 0.05% of sales get an adjustment line in a later file, 1 to 10 business days later: `gross_amount` 0 and a fee correction of a few cents, positive or negative.
- **SRC-T.4, SRC-B.5:** 2% of settlement files arrive one business day late.
- **SRC-F.1, SRC-F.2:** one file per business day at 10:00 UTC, named `settlement_<YYYYMMDD>T10.csv`; the `file_name` column keeps the acquirer's own name.
- **SRC-C.11:** CSV with a header row, commas and `.` as the decimal separator.
- **SRC-C.1:** nothing arrives after `end_date`.
- **SRC-V.1:** about 3.4 million lines over the spec's 24 months.

## Worked example

One payment of `mer_00412`, a $100.00 credit sale captured on Friday 14 August 2026, refunded $40.00 on 24 August, and picked for an adjustment:

| Line | Comes from | settlement_date | transaction_type | gross_amount | interchange_fee | network_fee | acquirer_fee | net_amount |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Sale | The payments table (task 16) | 2026-08-17 | sale | 100.00 | 2.10 | 0.14 | 0.20 | 97.56 |
| Adjustment | Drawn here, 3 business days after the sale | 2026-08-20 | adjustment | 0.00 | 0.03 | 0.00 | 0.00 | -0.03 |
| Refund | The refunds table (task 19), its batch's settlement date | 2026-08-25 | refund | -40.00 | 0.00 | 0.00 | 0.00 | -40.00 |

All three lines carry the sale's `acquirer_reference` (`24692166229000012345671`) and `payment_id` (`pay_8F3K2Q7A1B`), and `currency = USD`.

The sale line in `settlement_files/arrival_date=2026-08-17/settlement_20260817T10.csv`:

```csv
file_name,line_number,settlement_date,acquirer_reference,payment_id,transaction_type,gross_amount,interchange_fee,network_fee,acquirer_fee,net_amount,currency
acq_settlement_20260817.csv,1834,2026-08-17,24692166229000012345671,pay_8F3K2Q7A1B,sale,100.00,2.10,0.14,0.20,97.56,USD
```

**If 17 August's file is late** (SRC-T.4), its lines arrive at 10:00 UTC on Tuesday 18 August, in `settlement_20260818T10.csv` together with 18 August's lines. Each line keeps `file_name = acq_settlement_20260817.csv` and its own `line_number`, so silver can tell the two files apart and see that the 17th's arrived a day late. Line numbers restart at 1 in each `file_name`, so the writer orders the rows by `file_name`, then `line_number`.

## What will be built

### `sources/settlement_files.py`: `SettlementFilesSource(SourceGenerator)`

**Constants:**

- `SETTLEMENT_FILE_COLUMNS`: the SRC-5.1 columns, in order, with their types (`line_number` int, `settlement_date` date, the amounts decimal(18,2), the rest string).
- `SALE_LINE`, `REFUND_LINE`, `ADJUSTMENT_LINE`: the three `transaction_type` values.
- `SETTLEMENT_TIME_COLUMN = "settlement_date"`, `SETTLEMENT_ARRIVAL_HOUR = 10` and `SETTLEMENT_LATE_FILE_SHARE = 0.02`, which the factory gives the arrival policy.
- `ADJUSTMENT_SHARE = 0.0005`, `ADJUSTMENT_BUSINESS_DAYS = (1, 10)` and `ADJUSTMENT_CENTS = (1, 5)` (decision B).
- `ACQUIRER_FILE_NAME_FORMAT`: `acq_settlement_<yyyyMMdd>.csv`.
- `SPEC_RUN_VOLUME_ROWS = 3_400_000`.

**The class:**

| Member | What it does |
| --- | --- |
| `source_name` | `settlement_files` |
| `file_prefix` | `settlement` (SRC-F.2) |
| `columns` | `SETTLEMENT_FILE_COLUMNS` |
| `order_columns` | `("file_name", "line_number")` |
| `input_entities` | `("payments", "refunds")` |
| `_select_source_table(generator_tables)` | Checks both tables have the columns it reads, with their types (`PAYMENT_PATH_COLUMN_TYPES`, `REFUND_COLUMN_TYPES`). Builds the three kinds of lines below, unions them, then adds `file_name` and `line_number`. |
| `summarize_source_table(source_table, payments, refunds)` | The "settlement files source report", below. |

**The three kinds of lines**, each a private method:

- `_select_sale_lines(payments)`: the settled payments (`is_settled_payment`, task 16), with their settlement date, reference and fees; `gross_amount` is the captured amount. Voided payments have no settlement date, so they have no line (SRC-3.5). The rows that are not settled get a placeholder date before the filter, the guard of task 18's decision D: Spark may merge the filter with the arrival policy's and check the date first.
- `_select_refund_lines(refunds, sale_lines)`: each refund joined to its sale line on `payment_id`, for the `acquirer_reference`; `gross_amount` is the negated refund amount, the fees 0, `net_amount` equal to `gross_amount`, on the refund's `settlement_date`. A refund whose payment has no sale line stops the job.
- `_build_adjustment_lines(sale_lines)`: `ADJUSTMENT_SHARE` of the sale lines, drawn on `payment_id`, get one adjustment line 1 to 10 business days after the sale's settlement date (decision A). `gross_amount` is 0; the interchange fee is corrected by 1 to 5 cents, up or down; the other fees are 0; `net_amount` is the negated correction (decision B).

**File name and line number** (decision C): `file_name` is built from the settlement date. `line_number` counts from 1 within each settlement date: sale lines first, then refunds, then adjustments, each ordered by `acquirer_reference`, with the `refund_id` breaking ties between two refunds of one payment on the same date. The numbers are computed on the whole table before the arrival policy, so a line keeps its number whether its file is on time or late, and whether or not it is written.

**The report** on the saved source table and the payments and refunds:

```
settlement files source report
rows over the history: 14,950 (SRC-V.1 about 3,400,000 on the spec's window)
lines: 14,520 sale, 420 refund, 10 adjustment
rows: 14,950 (expected 14,950) ok
adjustment lines: 10 (expected 7, range …) ok
late files: 1 (expected 1, range …) ok
```

(Numbers for illustration; the hand-made month's real ones go in the Result.) The expected rows are the lines the arrival policy keeps, as in the other reports. The adjustments are counted against `ADJUSTMENT_SHARE` of the sale lines, and the late files (a `file_name` arriving after its settlement date) against `SETTLEMENT_LATE_FILE_SHARE` of the files.

```python
settlement_source = factory.create("settlement_files")
source_table = settlement_source.build_source_table(
    {"payments": payments, "refunds": refunds}
)
report = settlement_source.summarize_source_table(source_table, payments, refunds)
report.write_to_log(logger)
```

`refunds` holds the ordinary and the alert refunds (task 21, decision A1); the tests use `month_all_refunds`.

### `sources/factory.py` (changed)

`"settlement_files": build_settlement_source`, a new builder: `BusinessDayFiles(scenario, calendar, "settlement_files", SETTLEMENT_TIME_COLUMN, SETTLEMENT_LATE_FILE_SHARE, SETTLEMENT_ARRIVAL_HOUR)`, no traps (the adjustments are lines of the table, decision A), `CsvWriter()`.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| The payments or the refunds lack a column the source reads, or it has another type | `KeyError` / `TypeError`, naming the column | `check_column_types` (core) |
| A refund's payment has no sale line | The job stops: `refund ref_… of payment pay_… has no settled sale` | new, in `_select_refund_lines` |
| A settled payment of a card type without a fee, or a null fee | Already stopped in task 16 | `SettlementBuilder` |
| A settlement date on a weekend | The job stops, naming the date | `BusinessDayFiles` (task 9) |
| Two lines with the same `file_name` and `line_number` in one file | The job stops, naming the file | The writer (task 8) |
| Rows lost or added between the tables and the source table | `ValueError` with both counts | `check_count_matches` |
| A summary of a source table without `arrival_ts` | `KeyError: the table has no arrival_ts column` | `check_column_type` (core) |

**Reuses:** `SourceGenerator`, `BusinessDayFiles`, `CsvWriter` and the factory (tasks 8, 9, 11); `is_settled_payment`, `PAYMENT_PATH_COLUMN_TYPES` and `SETTLEMENT_COLUMN_TYPES` (task 16); `REFUND_COLUMN_TYPES` (task 19); `RandomValueGenerator` (`draw_uniform`, `draw_integer`); `BusinessCalendar.add_business_days`; `check_column_type`, `check_column_types`, `CountReport`, `build_exact_count_check`, `build_share_count_check` and `check_count_matches`; the placeholder-date guard of task 18's decision D; `month_payment_paths` and `month_all_refunds` from `conftest.py`.

**Not in this task:**

- Saving the refunds table with the alert refunds: task 29.
- The disputes that link through the settlement lines, and the unmatched-reference trap (SRC-T.2): task 23.
- SRC-V.1 on the whole window: task 30.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-5.1 Columns | The 12 columns, in order, with their types; `net_amount` = `gross_amount` less the fees on every line | — |
| SRC-5.3 Acquirer reference | Refund and adjustment lines carry their sale's reference; one sale line per reference | — |
| SRC-5.5 Refund lines | Negative gross, zero fees, on the refund's settlement date | — |
| SRC-5.6 Adjustments | The share, the 1 to 10 business days, gross 0, a fee correction of a few cents | — |
| SRC-T.3 Settlement adjustments | Same as SRC-5.6 | — |
| SRC-T.4 Late settlement file | 2% of the files, one business day late, keeping their `file_name` | — |
| SRC-3.5 Voided payments never settle | No line for a voided payment | — |
| SRC-F.1 Delivery schedule | Source 5 at 10:00 UTC on business days | Tasks 26, 27, 28 |
| SRC-F.2 File names | `settlement_<YYYYMMDD>T10.csv`; `file_name` keeps the acquirer's name | Same |
| SRC-B.5 Late arrivals | The settlement files' 2% | Task 27 |
| SRC-C.11 CSV files | Header row, commas, `.` decimals | Task 28 |
| SRC-C.1 History window | A line arriving after `end_date` is dropped | Each source's task |

## Tests

The hand-made month (`tests/generator/conftest.py`) has about 14,000 settled sales and 418 refunds. It is expected to have about 7 adjustments, but less than one late file (about 22 business days at 2%), so the late files are tested on hand-made sales, one per business day, as in task 21's decision D.

### `tests/generator/sources/test_settlement_files.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestSettlementFilesSource.test_build_source_table_spec_columns_in_order` | The 12 SRC-5.1 columns in order with their types, then `arrival_ts` | SRC-5.1 |
| `test_build_source_table_one_sale_line_per_settled_payment` | On the hand-made month: one sale line per settled payment, with its date, reference, amount and fees; no line for a voided or expired payment; every `currency` is `USD` | SRC-5.1, SRC-5.3, SRC-3.5 |
| `test_build_source_table_refund_lines` | On the hand-made month: one refund line per refund, alert refunds included, with the negated amount, zero fees, the refund's settlement date and the sale's reference | SRC-5.5, SRC-5.3 |
| `test_build_source_table_adjustment_lines` | On the hand-made month: adjustments exist, their count is in the 0.05% range; each is 1 to 10 business days after its sale, with the sale's reference, gross 0, an interchange correction of 1 to 5 cents up or down and the other fees 0 | SRC-5.6, SRC-T.3, SRC-5.3 |
| `test_build_source_table_net_is_gross_less_fees` | On the hand-made month, every line | SRC-5.1 |
| `test_build_source_table_line_numbers_per_file` | On the hand-made month: each `file_name` is `acq_settlement_<settlement date>.csv`, its line numbers run 1 to its line count, sales before refunds before adjustments | SRC-5.1, SRC-F.2 |
| `test_build_source_table_late_files_next_business_day` | One hand-made sale per business day for about 1,000 business days, through the factory's source: late files exist, their count is in the 2% range, each arrives at 10:00 UTC on the next business day with its `file_name` unchanged | SRC-T.4, SRC-B.5 |
| `test_build_source_table_arrives_at_10_on_settlement_date` | A hand-made sale settled on a Monday arrives at 10:00 UTC that day | SRC-F.1 |
| `test_build_source_table_end_date_rows_dropped` | A refund settling after `end_date` gets no line | SRC-C.1 |
| `test_build_source_table_unsettled_rows_cached_together_kept_out` | Settled and voided hand-made payments cached in one batch: the job runs, and only the settled one has a line (the decision D guard) | SRC-3.5 |
| `test_build_source_table_refund_without_sale_raises_error` | A refund of a payment that has no sale line stops the job, naming both IDs | — |
| `test_build_source_table_missing_payments_column_raises_error` | Payments without `acquirer_reference` raise `KeyError` naming it | — |
| `test_build_source_table_missing_refunds_column_raises_error` | Refunds without `settlement_date` raise `KeyError` naming it | — |
| `test_write_files_writes_daily_csv_files` | Hand-made lines written to `settlement_files/arrival_date=…/settlement_<YYYYMMDD>T10.csv`; read back, the header row and amounts like `-40.00` | SRC-F.1, SRC-F.2, SRC-C.11 |
| `test_write_files_late_file_shares_next_days_file` | A late file and the next day's lines in one CSV, ordered by `file_name`, then `line_number` | SRC-T.4, SRC-F.2 |
| `test_summarize_source_table_counts` | The report's lines on the hand-made month | — |
| `test_summarize_source_table_lost_rows_raises_error` | A source table missing one line raises `ValueError` with both counts | — |
| `test_summarize_source_table_missing_arrival_raises_error` | A source table without `arrival_ts` raises `KeyError` naming it | — |

### `tests/generator/sources/test_factory.py` (changed)

| Test | Cases | Rules |
| --- | --- | --- |
| `test_default_registry_has_every_source_built` | Adds `settlement_files` | SRC-F.1 |
| `test_create_settlement_has_business_day_files` (new) | `BusinessDayFiles` on `settlement_date` at 10:00 with a 2% late share; no traps; `CsvWriter` | SRC-F.1, SRC-T.4 |

## Decisions to make

**A. Where the adjustment lines are built.** The spec lists adjustments as a trap (SRC-T.3), and no other table needs them: the merchant balances charge Corvella Pay's own fees, not the acquirer's (SRC-10.3).

- **A1 (recommended):** in the source's select step, drawn from the sale lines, before the line numbers and the arrival policy. An adjustment line then gets its `file_name`, its `line_number` and its file's lateness like any other line. Nothing is saved, and the payments table stays as task 16 left it.
- A2: a business rule (`business_rules/settlement_adjustments.py`) building a `generator_settlement_adjustments` table per sale month, saved in task 29. Follows "business rules decide each fact once", but adds a table that only this source reads.
- A3: a `DataQualityTrap`, like `DuplicateResend`. Traps run after the arrival policy and the column check, so the line would need its number before it exists, and it couldn't follow its file when that file is late: an adjustment would arrive on time in a file of its own while the rest of its date's file arrives a day later.

**B. The fee correction of an adjustment.** The spec says "a fee correction of a few cents, positive or negative".

- **B1 (recommended):** only the interchange fee is corrected, by 1 to 5 cents, up or down with equal odds; the network and acquirer fees are 0; `net_amount` is the negated correction. The interchange fee is the one acquirers most often correct (an interchange downgrade), and one changed fee is easy to test.
- B2: each of the three fees is corrected by 0 to 5 cents. Closer to a full re-rating, but most lines would have only one or two non-zero fees anyway, and the tests get harder to read.
- B3: as B1, with 1 to 10 cents.

**C. The order of the lines in a file.** The spec only says `line_number` is the line's position.

- **C1 (recommended):** sale lines, then refunds, then adjustments; within each, by `acquirer_reference`, then `refund_id`. Real acquirer files usually group by transaction type, and the order never depends on Spark.
- C2: every line by `acquirer_reference`, so a payment's lines sit together. Mixes the types, which makes the file harder to read by eye.

## Decisions made

Approved on 2026-12-17, all with the recommended option:

- **A1:** the adjustment lines are built in the source's select step, from the sale lines, before the line numbers and the arrival policy; no table is saved.
- **B1:** an adjustment corrects only the interchange fee, by 1 to 5 cents up or down with equal odds; the other fees are 0 and `net_amount` is the negated correction.
- **C1:** in each file, sale lines, then refunds, then adjustments; within each, by `acquirer_reference`, then `refund_id`.

### Found while coding (approved 2026-12-17)

- **D. The placeholder date of unsettled payments.** The spec gives the payments that don't settle a placeholder settlement date before the sale lines' filter, task 18's guard (its decision D). With the guard removed, `test_build_source_table_unsettled_rows_cached_together_kept_out` still passed, so the test can't show the guard is needed. Spark's optimized plan explains why: it pushes the arrival policy's filter (with its null-date check) through the line numbering and the union, down onto the cached payments, but as a separate filter above the "settled" filter, which therefore runs first. In task 18, Spark merged the two into one condition and checked the date first. Spark doesn't promise either order.
  - **Chosen:** keep the guard, as the spec says. It holds however Spark orders the filters, and the test stays as a regression check.
  - Not chosen: drop the guard and rely on the filters staying separate; a Spark upgrade or a later change could merge them, and the job would then stop on `settlement_date is null for a row of settlement_files`.

### Code review

`/code-review` on the branch's changes found no important findings, so nothing was changed.

## Result

- **Code:** `SettlementFilesSource` in `sources/settlement_files.py`.
  - Sale lines come from the settled payments, refund lines from the refunds with their sale's `acquirer_reference`.
  - Adjustment lines are drawn in the source before line numbering and arrival (decision A1), correcting only the interchange fee by 1 to 5 cents (decision B1).
  - Each line keeps the acquirer's `file_name` and its `line_number`, sales first, then refunds, then adjustments (decision C1).
  - Unsettled payments keep the placeholder-date guard (decision D).
  - The factory builds it with `BusinessDayFiles` (10:00 UTC, 2% late) and `CsvWriter`.
- **Spec:** unchanged. **Plan:** task 22 ticked.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - rows over the history: 14,629 (SRC-V.1 about 3,400,000 on the spec's window)
  - lines: 14,205 sale, 418 refund, 6 adjustment
  - rows: 14629 (expected 14629) ok
  - adjustment lines: 6 (expected 7, range 0 to 18) ok
  - late files: 0 (expected 1, range 0 to 5) ok; the late files are tested on 1,000 hand-made business days
- **Tests:** 738 pass in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff and mypy are clean. The rule coverage command finds tests for SRC-5.1, SRC-5.3, SRC-5.5, SRC-5.6, SRC-T.3, SRC-T.4, SRC-3.5, SRC-F.1, SRC-F.2, SRC-B.5, SRC-C.11 and SRC-C.1. No Source 5 rule is untested, and there are no unknown IDs.
- **`/code-review`:** no important findings.
- **Not yet:** disputes linked through the settlement lines and the unmatched-reference trap (task 23); the refunds table with the alert refunds (task 29); SRC-V.1 on the whole window (task 30).
