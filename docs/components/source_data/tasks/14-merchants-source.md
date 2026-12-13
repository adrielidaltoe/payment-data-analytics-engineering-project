# Task 14: Merchants source (Source 9)

**Status:** done · **PR:** [#45](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/45) · [Plan](../plan.md)

## Why this task is needed

Tasks 12 to 13c decided everything that happens to the merchants and turned it into versions: one row per merchant and change, with all its attributes at that moment and the day whose extract holds it (`extract_date`). Nothing has been written yet. This task delivers those versions as the Know Your Customer system does: a JSON Lines file each day, arriving at 05:00 UTC the next morning, with only the merchants created or changed that day (SRC-F.1, SRC-9.1).

It is the first real source, so it is also the first use of task 11's `SourceGenerator` and factory. The business rules are already done, so the source does very little itself:

- **Select:** keep the 11 SRC-9.2 columns of the versions, plus the hidden `extract_date` for the arrival policy.
- **Arrival:** `NextDayFiles` (task 9) puts each row in the file of the day after its `extract_date`, at 05:00 UTC.
- **Traps:** none. Source 9 has no trap of its own; its defects (late records, backdated changes) already come from the versions.
- **Write:** `JsonLinesWriter` (task 8).

The rules this delivers come out of the data the versions already carry:

- A new merchant's onboarding row has its onboarding day as `extract_date`, so it arrives the next morning, after the merchant's first payments (SRC-9.7).
- A backdated change has an `extract_date` 1 to 3 days after its `updated_at`, so it arrives in a later file (SRC-9.8).
- The initial extract's rows have `extract_date` = the day before `payments_start`, so they arrive in one file on `payments_start` at 05:00 UTC (SRC-9.9).

## Worked example

Five versions on the spec run, and the files they land in:

| merchant_id | change | updated_at | extract_date | File |
| --- | --- | --- | --- | --- |
| mer_00104 | initial_extract | 2022-07-16T15:07:45Z | 2024-07-03 | `merchants/arrival_date=2024-07-04/merchants_20240704T05.json` |
| mer_00104 | tier_review | 2024-07-15T19:37:47Z | 2024-07-15 | `merchants/arrival_date=2024-07-16/merchants_20240716T05.json` |
| mer_00104 | suspension | 2025-01-02T22:34:00Z | 2025-01-02 | `merchants/arrival_date=2025-01-03/merchants_20250103T05.json` |
| mer_00104 | closure | 2025-02-17T22:34:08Z | 2025-02-17 | `merchants/arrival_date=2025-02-18/merchants_20250218T05.json` |
| a change on `end_date` | any | 2026-10-31T… | 2026-10-31 | none: it would arrive on 2026-11-01, after the window (SRC-C.1) |

One line of `merchants_20250103T05.json`:

```json
{"merchant_id":"mer_00104","legal_name":"…","mcc":"5814","segment":"restaurants","risk_tier":"medium","reserve_rate":"0.0500","status":"suspended","account_manager_id":"acm_…","contact_email":"owner_00104@example.com","onboarding_date":"2022-07-16","updated_at":"2025-01-02T22:34:00Z"}
```

`reserve_rate` is written as a string, as the writer does for every decimal (SRC-C.7). `extract_date` and `change_kind` are not written.

On the spec run: 2,352 versions, 2 of them on `end_date` and dropped, so 2,350 rows in 747 daily files. SRC-V.1 asks for about 2,400 (±10%: 2,160 to 2,640).

## What will be built

### `sources/merchants.py`: `MerchantsSource(SourceGenerator)`

```python
factory = SourceGeneratorFactory(scenario, calendar)
merchants_source = factory.create("merchants")
source_table = merchants_source.build_source_table({"merchant_versions": versions})
written = merchants_source.write_files(
    source_table, output_folder, date(2026, 8, 1), date(2026, 8, 31)
)
merchants_source.summarize_source_table(source_table, versions).write_to_log(logger)
```

What the subclass gives:

| Member | Value |
| --- | --- |
| `source_name` | `merchants` (the inbox folder; also the file prefix) |
| `columns` | The SRC-9.2 columns in the spec's order: `merchant_id` STRING, `legal_name` STRING, `mcc` STRING, `segment` STRING, `risk_tier` STRING, `reserve_rate` DECIMAL(5,4), `status` STRING, `account_manager_id` STRING, `contact_email` STRING, `onboarding_date` DATE, `updated_at` TIMESTAMP |
| `order_columns` | `("merchant_id", "updated_at")` (decision C) |
| `input_entities` | `("merchant_versions",)` (decision A) |
| `_select_source_table` | Selects `columns` and `extract_date` from the versions |

`summarize_source_table(source_table, versions)` (decision B) returns a `CountReport` titled "merchants source report":

- an exact check, "rows": the rows of the source table, against the versions the arrival policy keeps (those whose file arrives by `end_date`), so the window rule lives in the policy alone (review finding 3). A gap means rows were lost or added between the versions and the files;
- an information line, "rows over the history: 2,350 (SRC-V.1 about 2,400 on the spec's window)". It is not a check, since it only holds on the spec's 24-month window, as with the drift's targets (task 13c, R1).

**Input:** the versions from `MerchantVersionBuilder.build_versions` (`VERSION_COLUMNS`).
**Output:** the source table: the 11 columns, then `arrival_ts`. `write_files` writes it as `merchants/arrival_date=<date>/merchants_<YYYYMMDD>T05.json`.

### `sources/factory.py`: the first builder

- `build_merchants_source(scenario, calendar) -> MerchantsSource`: `NextDayFiles(scenario, calendar, "merchants", "extract_date", MERCHANTS_ARRIVAL_HOUR)`, no traps, `JsonLinesWriter()`.
- `MERCHANTS_ARRIVAL_HOUR = 5`, in `sources/merchants.py` next to the source.
- `SOURCE_BUILDERS` gets its first entry: `{"merchants": build_merchants_source}`, as task 11's decision D1 planned.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| No `merchant_versions` table given | `KeyError: merchants needs the tables ['merchant_versions'], missing ['merchant_versions']; got [...]` | `SourceGenerator._check_input_tables` |
| The versions lack a SRC-9.2 column, or have another type | `KeyError: the table has no status column; ...` / `TypeError` | `SourceGenerator._check_column_types` |
| The versions lack `extract_date` | `KeyError: the table has no extract_date column; ...` | `check_column_type`, in `_select_source_table` |
| Two rows of one file with the same `merchant_id` and `updated_at` | The job stops, naming the file and the values | The writer's unique order check (task 8) |
| Rows lost or added between the versions and the source table | `ValueError: the source table's rows: 2349, expected 2350; rows were lost or added between the versions and the files` | New `check_count_matches` in `core/count_report.py` (decision E) |

No new value checks: the version builder already stops the job on values it can't use (task 13b, decision 6), and the tests check nulls and allowed values on the spec run.

**Reuses:** `SourceGenerator` and `SOURCE_BUILDERS` (task 11), `NextDayFiles` and `keep_arrivals_in_window` (task 9), `JsonLinesWriter` (task 8), `check_column_type`, `CountReport`, `build_exact_count_check` (tasks 13b and 13c), `VERSION_COLUMNS` (task 13b).

**Not in this task:** the gateway side of SRC-T.5 (payments before their merchant exists), in task 17; SRC-V.1 for all sources, in task 30's acceptance tests; saving the versions as `landing.generator_merchant_versions`, in task 29.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-9.1 Grain | One row per version, in the file of its extract day; a merchant changed twice in a day appears twice | — |
| SRC-9.2 Columns | The 11 columns, in order, with their types; no nulls and only allowed values on the spec run | — |
| SRC-9.7 Late-arriving dimension | Each onboarding row arrives the morning after its onboarding date | Task 17: its payments arrive before it (SRC-T.5) |
| SRC-9.8 Backdated changes | A backdated version arrives 1 to 3 days after its `updated_at` | — |
| SRC-9.9 Initial extract | One file on `payments_start` at 05:00 UTC, one row per merchant live then; later files hold only that day's changes | — |
| SRC-F.1 Delivery schedule | Source 9's row: `merchants` folder, JSON Lines, a file per day at 05:00 UTC the next day, weekends included; no file for a day without changes | Each source's own task |
| SRC-C.1 History window | No file arrives after `end_date` | Each source's own task |
| SRC-V.1 Volume tolerance | Source 9 on the spec run: 2,160 to 2,640 rows (decision D) | Task 30: all sources |

## Tests

### `tests/generator/sources/test_merchants.py`

`TestMerchantsSource`. Hand-made versions for the small cases. The spec run (1%, seed 42, timeline, drift and versions) is built once per module, for the counts.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_source_table_spec_columns_in_order` | The 11 SRC-9.2 columns in the spec's order with their types, then `arrival_ts`; `extract_date` and `change_kind` are gone | SRC-9.2 |
| `test_build_source_table_arrives_next_day_at_five` | A version with `extract_date` 2025-03-02 arrives on 2025-03-03 at 05:00 UTC, whatever its `updated_at` time | SRC-F.1, SRC-9.1 |
| `test_build_source_table_onboarding_arrives_next_morning` | On the spec run, every onboarding row arrives the day after its `onboarding_date` | SRC-9.7 |
| `test_build_source_table_backdated_arrives_later` | On the spec run, every row whose `extract_date` differs from its Eastern `updated_at` date arrives 1 to 3 days after it, and there are some | SRC-9.8 |
| `test_build_source_table_initial_extract_one_file` | On the spec run, the initial extract's 300 rows all arrive on 2024-07-04 at 05:00 UTC, one per merchant; no other row arrives then | SRC-9.9 |
| `test_build_source_table_two_changes_same_day_two_rows` | Two versions of one merchant on one day give two rows in the same file | SRC-9.1 |
| `test_write_files_day_without_changes_writes_no_file` | Hand-made versions extracted on Saturday 2025-03-01 and Monday 2025-03-03, none on Sunday: files arrive on Sunday 2025-03-02 and Tuesday 2025-03-04, and no `arrival_date=2025-03-03` folder is written | SRC-F.1 |
| `test_build_source_table_end_date_changes_dropped` | A version on `end_date` gets no row; one the day before arrives on `end_date` at 05:00 | SRC-C.1 |
| `test_build_source_table_no_nulls_allowed_values` | On the spec run: no nulls; `segment`, `risk_tier`, `status` in their allowed sets; `reserve_rate` follows the tier | SRC-9.2 |
| `test_build_source_table_spec_run_volume_in_tolerance` | On the spec run: 2,160 to 2,640 rows | SRC-V.1 |
| `test_build_source_table_missing_extract_date_raises_error` | Versions without `extract_date` | — |
| `test_build_source_table_extract_date_wrong_type_raises_error` | `extract_date` as text raises `TypeError` naming both types | — |
| `test_write_files_writes_daily_json_files` | Hand-made versions over two days are written to `merchants/arrival_date=…/merchants_<YYYYMMDD>T05.json`; read back, they hold the spec's columns with `reserve_rate` as a string and `updated_at` with `Z` | SRC-F.1, SRC-9.2 |
| `test_summarize_source_table_counts_rows` | The spec run's report: rows 2,350, matching; the SRC-V.1 info line | SRC-V.1 |
| `test_summarize_source_table_lost_rows_raises_error` | A source table missing one row raises `ValueError` with both counts | — |
| `test_summarize_source_table_missing_extract_date_raises_error` | Versions without `extract_date` raise `KeyError` naming the column | — |

### Changes to `tests/generator/sources/test_factory.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `test_default_registry_is_empty` → `test_default_registry_has_merchants` | `SOURCE_BUILDERS` holds only `merchants`; the factory creates a `MerchantsSource` with `NextDayFiles`, no traps and `JsonLinesWriter` | SRC-F.1 |

## Decisions A to D (approved: A1, B1, C1, D1)

**A. The name of the input table.** The source reads the versions, which task 29 will save as a `landing.generator_<entity>` table.

- **A1 (chosen):** `merchant_versions` (`landing.generator_merchant_versions`). It is what the table holds, and it leaves `merchants` free for task 12's population, which payments (task 15) also read for the size weight.
- A2: `merchants`. Shorter, but the population and the versions would then compete for the name.

**B. A count report for the source.** Each generator step so far logs its counts next to what it expects.

- **B1 (chosen):** a small "merchants source report": an exact check of the rows against the versions arriving by `end_date`, and the SRC-V.1 count as an information line. It catches rows lost in the select or the arrival step, which no other report sees.
- B2: no report. The version builder's report already counts the versions; the source only filters them.

**C. The order of the rows inside a file.** The writer needs columns that identify each row of a file (task 11).

- **C1 (chosen):** `merchant_id`, `updated_at`. Two versions of one merchant at the same second would stop the job at the writer, with a clear error. The spec run has none: each merchant has few changes, and their times are drawn to the second.
- C2: add every other column to the order, so even such a pair gets a fixed order. It hides a collision that is likely a bug.

**D. Test SRC-V.1 for Source 9 here.**

- **D1 (chosen):** yes, on the spec run (2,160 to 2,640 rows). The merchants are generated once for the whole window, so the test is cheap, and it shows now if the merchant rules miss the volume. Task 30 still checks every source.
- D2: leave SRC-V.1 to task 30 only.

## Decisions made

- **Empty days (2026-12-13):** a day with no merchant changes has no file. Any calendar day with changes gets a file, weekends included. Added to SRC-F.1 in this PR. About 100 of the ~850 days from `payments_start` to `end_date` have no file on the spec run (747 files).
- **E. The rows check (2026-12-13).** `check_exact_count` only raises when a count is short, with the message "too few merchants qualify": right for the planners that pick up to N merchants (tasks 13 and 13c), wrong for the source, where a gap either way is a bug. So:
  - it is renamed `check_count_not_below_expected`, which says what it checks; its callers in the timeline and the drift are unchanged otherwise;
  - a new `check_count_matches(count_check, table_name, reason)` in `core/count_report.py` raises on a difference in either direction, with the reason in the message. The merchants source uses it; later sources can too. Tests: short, too many, equal.
- **F. The source's scenario (2026-12-13), withdrawn.** `MerchantsSource` first took the scenario, for `end_date` in the report. Review finding 3 made the report count through the arrival policy, so the scenario is no longer needed and the source keeps `SourceGenerator`'s constructor.
- **G. Test file names (2026-12-13).** `tests/generator/sources/test_merchants.py` and `tests/generator/business_rules/test_merchants.py` share a name, which pytest's default import mode can't collect. pytest now runs with `--import-mode=importlib` (`pyproject.toml`), so tests keep mirroring the code's folders; no test imports another test module.
- **H. `/code-review` findings (2026-12-13).**
  1. Two versions of one merchant at the same second would stop the writer: kept, as decision C1 chose (a tie is likely a bug). The spec run has none.
  2. Two input checks had no test: added `test_build_source_table_extract_date_wrong_type_raises_error` and `test_summarize_source_table_missing_extract_date_raises_error`.
  3. The report rebuilt the arrival window by hand: it now counts the versions the arrival policy keeps (decision F withdrawn).
  4. The message read "has 1 rows": reworded as "the source table's rows: 1, expected 2; …", numbers formatted as in the report lines.

## Result

- **The spec run (seed 42, 1%):** 2,350 rows over the history, within SRC-V.1's 2,160 to 2,640; the report's rows check matches exactly. The 2 versions extracted on `end_date` are dropped (SRC-C.1).
  - The initial extract is 300 rows, one per merchant, in one file on 2024-07-04 at 05:00 UTC (SRC-9.9).
  - Every onboarding record arrives the morning after its onboarding date (SRC-9.7); every backdated change arrives 1 to 3 days later than on time (SRC-9.8).
- **Shared code:** `check_exact_count` is now `check_count_not_below_expected`; the new `check_count_matches` checks a count in both directions. pytest runs with `--import-mode=importlib`.
- **Spec:** SRC-F.1 says a day without merchant changes has no file.
- **Tests:** 525 pass locally and in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage. Every rule this task names is referenced by a test.
- **`/code-review`:** findings 2 to 4 fixed; finding 1 kept as decision C1 (decision H).
