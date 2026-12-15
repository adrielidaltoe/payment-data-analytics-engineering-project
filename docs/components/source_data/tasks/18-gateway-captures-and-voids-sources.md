# Task 18: Gateway captures and voids sources (Sources 2 and 3)

**Status:** done · **PR:** [#50](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/50) · [Plan](../plan.md)

## Why this task is needed

Task 16 decided each approved payment's path, with its capture and void columns. Task 17 wrote the authorizations. Captures and voids are still not written, so silver can't tell which payments were collected and which were cancelled before settling. This task writes them the same way the gateway sends them: a JSON Lines file every hour, arriving 5 minutes after the hour it covers (SRC-F.1, Sources 2 and 3).

The delivery is the same as for authorizations:

- **Arrival:** `HourlyFiles` keyed on the event's time. 0.5% of each source's hourly files arrive 1 to 48 hours late (SRC-B.5).
- **Traps:** `DuplicateResend`. 0.1% of the events are sent again 1 to 24 hours later, with the same ID (SRC-T.1).
- **Write:** `JsonLinesWriter`.
- **Shares:** both come from `gateway_delivery_shares.py` (task 17).

Two things are new:

1. **Rows and column names.** Only some payments have a capture or a void, and the payments table names some columns differently from the files. The file's `event_ts` is the payments table's `capture_ts` or `void_ts`, and a void's `reason` is `void_reason`.
2. **The report is the same for every gateway source.** Task 17's report counts the original rows, the resent copies and the late files. Captures and voids need the same counts. CLAUDE.md says shared code goes in a shared module rather than being copied (decision A).

## Worked example

Four payments of `mer_00412` and `mer_00413` from the payments table (task 16), and what each source writes:

| payment_id | Segment | Path | Capture (`capture_ts`) | Void (`void_ts`) |
| --- | --- | --- | --- | --- |
| pay_3DDAMRTXA9 | restaurants | captured | 2026-08-14 19:48:12, $61.20 with tip, full | — |
| pay_7KQ2M4XW8B | ecommerce | captured | 2026-08-16 14:02:51, $31.00 of $80.00, partial | — |
| pay_2H7R5N4M8T | ecommerce | voided before capture | — | 2026-08-14 22:22:31, $65.00, `order_cancelled` |
| pay_9TL5C3VD2R | retail | voided after capture | 2026-08-14 17:10:04, $24.99, full | 2026-08-14 18:41:30, $24.99, `wrong_amount` |

**Captures source:** three rows, one per captured payment. `pay_9TL5C3VD2R`'s capture is written too, though it was voided later: the capture happened, and its void names it.

| capture_id | payment_id | event_ts | captured_amount | capture_type | batch_id | File |
| --- | --- | --- | --- | --- | --- | --- |
| cap_P3X8N1HV6C | pay_3DDAMRTXA9 | 2026-08-14T19:48:12Z | 61.20 | full | bat_20260814_00412 | `gateway_captures_20260814T20.json` |
| cap_Z9KD4Q2WRT | pay_7KQ2M4XW8B | 2026-08-16T14:02:51Z | 31.00 | partial | bat_20260816_00412 | `gateway_captures_20260816T15.json` |
| cap_6N2F7Y1D9R | pay_9TL5C3VD2R | 2026-08-14T17:10:04Z | 24.99 | full | bat_20260814_00413 | `gateway_captures_20260814T18.json` |

**Voids source:** two rows. The void before capture has a null `capture_id`.

| void_id | payment_id | capture_id | event_ts | void_amount | reason | File |
| --- | --- | --- | --- | --- | --- | --- |
| void_5C1W8P3K7N | pay_2H7R5N4M8T | null | 2026-08-14T22:22:31Z | 65.00 | order_cancelled | `gateway_voids_20260814T23.json` |
| void_8R3J6B1Q4M | pay_9TL5C3VD2R | cap_6N2F7Y1D9R | 2026-08-14T18:41:30Z | 24.99 | wrong_amount | `gateway_voids_20260814T19.json` |

One line of `gateway_voids_20260814T23.json`:

```json
{"void_id":"void_5C1W8P3K7N","payment_id":"pay_2H7R5N4M8T","authorization_id":"auth_4V9K3T2B6Q","capture_id":null,"event_ts":"2026-08-14T22:22:31Z","void_amount":"65.00","reason":"order_cancelled"}
```

Both sources keep their own late files and resent copies. Each draw includes the source's name, so a late captures hour doesn't make the voids hour late too.

## What will be built

### `sources/gateway_source.py`: `GatewaySource(SourceGenerator)` (decision A)

A middle class between `SourceGenerator` and the four gateway sources. It holds what they share, so each source only lists its columns and rows. It does two things:

**1. Selects a source's rows and renames its columns.** Each subclass gives:

| Member | What it says | Example (captures) |
| --- | --- | --- |
| `payment_columns` | Each file column, with the payments table's column it comes from, in the spec's order | `{"capture_id": "capture_id", …, "event_ts": "capture_ts", …}` |
| `id_column` | The event's ID, which a resent copy keeps | `capture_id` |
| `spec_run_volume_rows` | SRC-V.1's 24-month volume | `3_300_000` |

From `payment_columns`, the class builds `columns` (the file types come from `PAYMENT_PATH_COLUMN_TYPES`) and `order_columns` (`(id_column,)`). `_select_source_table` checks that the payments have each source column with its type, then keeps the rows whose `id_column` is not null, renamed. Authorizations name every column the same, so their mapping is the identity.

**2. The report.** `summarize_source_table(source_table, payments)` is task 17's report, moved here unchanged. The title is `"<source name with spaces> source report"`, for example "gateway captures source report":

```
gateway captures source report
rows over the history: 14,247 (SRC-V.1 about 3,300,000 on the spec's window)
rows: 14232 (expected 14232) ok
resent duplicates: 15 (expected 14, range 0 to 29) ok
late files: 1 (expected 4, range 0 to 12) ok
```

(The hand-made month's report.)

### The three gateway sources

| Module | Class | `id_column` | Rows | Renamed columns | SRC-V.1 |
| --- | --- | --- | --- | --- | --- |
| `gateway_authorizations.py` (changed) | `GatewayAuthorizationsSource` | `authorization_id` | every payment | none | 3,650,000 |
| `gateway_captures.py` | `GatewayCapturesSource` | `capture_id` | the captured payments, voided after capture included | `capture_ts` → `event_ts` | 3,300,000 |
| `gateway_voids.py` | `GatewayVoidsSource` | `void_id` | the voided payments, before or after capture | `void_ts` → `event_ts`, `void_reason` → `reason` | 26,000 |

Files and their columns, in the spec's order:

- **`gateway_captures/…/gateway_captures_<YYYYMMDD>T<HH>.json`** (SRC-2.1): `capture_id`, `payment_id`, `authorization_id`, `event_ts`, `captured_amount`, `capture_type`, `batch_id`.
- **`gateway_voids/…/gateway_voids_<YYYYMMDD>T<HH>.json`** (SRC-3.1): `void_id`, `payment_id`, `authorization_id`, `capture_id` (null before capture), `event_ts`, `void_amount`, `reason`.

`GatewayAuthorizationsSource` loses its own report and selection code, and its files stay byte for byte the same. Its tests from task 17 stay as they are and must still pass.

```python
factory = SourceGeneratorFactory(scenario, calendar)
for source_name in ("gateway_authorizations", "gateway_captures", "gateway_voids"):
    source = factory.create(source_name)
    source_table = source.build_source_table({"payments": payments})
    source.summarize_source_table(source_table, payments).write_to_log(logger)
```

### `sources/factory.py`: one builder for the gateway sources

Captures and voids are wired with the same three parts as authorizations:

- `HourlyFiles(scenario, calendar, <source name>, "event_ts", GATEWAY_LATE_FILE_SHARE)`
- `DuplicateResend(scenario, <source name>, <ID column>, GATEWAY_RESEND_SHARE, policy)`
- `JsonLinesWriter()`

Three builders would differ only in the class and its names, so one function, `build_gateway_source(source_class, scenario, calendar)`, builds all three (decision B). The policy and the trap need the source name and ID column before the source exists, so each gateway class holds them as class constants, `SOURCE_NAME` and `ID_COLUMN`, which its `source_name` and `id_column` return. `SOURCE_BUILDERS` gets one entry per source.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| The payments lack `capture_ts` (or another source column), or it has another type | `KeyError: the table has no capture_ts column` / `TypeError`, naming the column | `check_column_types` (core) |
| A subclass maps a file column to a column the payments table doesn't have | `KeyError: gateway_voids maps reason to void_motive, which is not a payments column` when the source is created | new, in `GatewaySource.__init__` |
| A subclass's `ID_COLUMN` is not one of its file columns | `KeyError: gateway_test_events's ID column capture_id is not one of its columns ['event_ts']` when the source is created | new, in `GatewaySource.__init__` (added while coding) |
| A subclass maps no `event_ts`, which the factory's hourly files read | `KeyError: gateway_test_events has no event_ts column, which sets its hourly file; its columns are ['capture_id']` when the source is created | new, in `GatewaySource.__init__` (`/code-review` finding 1) |
| A subclass doesn't set `SOURCE_NAME` or `ID_COLUMN` | `TypeError: GatewayRefundsSource doesn't set the class constant ID_COLUMN, which every gateway source needs` when the source is created | new, in `GatewaySource.__init__` (`/code-review` finding 2) |
| A payment with an event has a null event time | The job stops: `event_ts is null for a row of gateway_captures` | The arrival policy (task 9); see decision D |
| Two rows of one file with the same ID | The job stops, naming the file | The writer (task 8) |
| Rows lost or added between the payments and the source table | `ValueError: the source table's rows: 102, expected 103; rows were lost or added between the payments and the files` | `check_count_matches` |
| A summary of a source table without `arrival_ts` | `KeyError: the table has no arrival_ts column` | task 17's check, moved |

**Reuses:** `SourceGenerator`, `HourlyFiles`, `DuplicateResend`, `JsonLinesWriter`, `GATEWAY_LATE_FILE_SHARE` and `GATEWAY_RESEND_SHARE`, `PAYMENT_PATH_COLUMN_TYPES` (task 16), `check_column_type` and `check_column_types`, `CountReport` and the check builders, and task 17's report code, which moves rather than being copied.

**Not in this task:**
- The refunds source (Source 4), in task 21. It will be another `GatewaySource` that reads the refunds table, so `GatewaySource` takes its input table's name from the subclass (`input_entities`) and doesn't assume `payments`.
- SRC-2.2 across the whole history and SRC-V.1, in task 30's acceptance tests.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-2.1 Columns (captures) | The 7 columns, in order, with their types | — |
| SRC-2.2 One capture per payment | No payment has two original capture rows | Task 30 |
| SRC-3.1 Columns (voids) | The 7 columns, in order, with their types; `capture_id` null before capture | — |
| SRC-F.1 Delivery schedule | Sources 2 and 3: hourly JSON Lines, 5 minutes after the hour | Task 21 |
| SRC-F.2 File names | `gateway_captures_…` and `gateway_voids_…` | Task 21 |
| SRC-B.5 Late arrivals | Each source's own 0.5% of late files | Task 21 |
| SRC-T.1 Duplicate events | 0.1% of captures and voids resent | Tasks 21, 26 |
| SRC-C.1 History window | A capture whose file arrives after `end_date` is dropped | Each source's task |
| SRC-C.10 JSON files | A void's null `capture_id` written as `null` | — |

## Tests

The hand-made month (task 17, `tests/generator/conftest.py`) has about 14,200 captures and 100 voids. Hand-made payments cover the exact cases.

### `tests/generator/sources/test_gateway_source.py`

What every gateway source shares, tested once, with a small test subclass:

| Test | Cases | Rules |
| --- | --- | --- |
| `TestGatewaySource.test_build_source_table_renames_columns` | A mapping `event_ts ← capture_ts`: the source table has `event_ts` with the capture's time, and no `capture_ts` | — |
| `test_build_source_table_keeps_rows_with_id` | Payments with and without a `capture_id`: only those with one get a row | — |
| `test_build_source_table_rows_without_id_or_time_dropped` | Payments without a `capture_id` or a `capture_ts`, cached in one batch with a captured one: only the capture gets a row, and the job doesn't stop (decision D) | — |
| `test_build_source_table_event_without_time_raises_error` | A payment with a `capture_id` but no `capture_ts` stops the job: `event_ts is null for a row of gateway_test_events` (decision D) | — |
| `test_init_unknown_payment_column_raises_error` | A mapping to `void_motive` raises `KeyError` naming both columns | — |
| `test_init_id_column_not_mapped_raises_error` | An `ID_COLUMN` missing from the mapping raises `KeyError` naming it and the columns (added while coding) | — |
| `test_init_event_time_not_mapped_raises_error` | A mapping without `event_ts` raises `KeyError` naming it and the columns (`/code-review` finding 1) | — |
| `test_init_class_constant_missing_raises_error` | Without `SOURCE_NAME`, then without `ID_COLUMN`: `TypeError` naming the class and the constant (`/code-review` finding 2) | — |
| `test_build_source_table_missing_payments_column_raises_error` | Payments without `capture_ts` raise `KeyError` naming it (added while coding) | — |
| `test_summarize_source_table_title_from_source_name` | The title is "gateway captures source report" for `gateway_captures` | — |

Task 17's report tests (counts, lost rows, missing `arrival_ts`) stay in `test_gateway_authorizations.py`, where they run on the real authorizations.

### `tests/generator/sources/test_gateway_captures.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestGatewayCapturesSource.test_build_source_table_spec_columns_in_order` | The 7 SRC-2.1 columns in order with their types, then `arrival_ts` | SRC-2.1 |
| `test_build_source_table_one_row_per_capture` | On the hand-made month: every payment with a capture, voided after capture included, has one original row; no declined, expired or voided-before-capture payment has one; no payment has two | SRC-2.1, SRC-2.2 |
| `test_build_source_table_arrives_in_capture_hour_file` | A capture at 19:48:12 arrives at 20:05, by the capture's time, not the authorization's | SRC-F.1 |
| `test_build_source_table_end_date_rows_dropped` | A capture at 23:40 on `end_date` gets no row | SRC-C.1 |
| `test_build_source_table_late_files_and_duplicates` | On the hand-made month: late files are 1 to 48 whole hours late, all rows together; copies have their original's values; their count is in the report's range | SRC-B.5, SRC-T.1 |
| `test_write_files_writes_hourly_json_files` | Hand-made captures are written to `gateway_captures/arrival_date=…/gateway_captures_<YYYYMMDD>T<HH>.json`; read back, `captured_amount` is a string and `batch_id` is there | SRC-F.1, SRC-F.2 |
| `test_summarize_source_table_counts` | The report's lines on the hand-made month | — |

### `tests/generator/sources/test_gateway_voids.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestGatewayVoidsSource.test_build_source_table_spec_columns_in_order` | The 7 SRC-3.1 columns in order with their types, then `arrival_ts` | SRC-3.1 |
| `test_build_source_table_one_row_per_void` | On the hand-made month: every voided payment has one original row; `capture_id` is null exactly for the voids before capture; `reason` holds the payments' `void_reason` | SRC-3.1 |
| `test_build_source_table_arrives_in_void_hour_file` | A void at 22:22:31 arrives at 23:05 | SRC-F.1 |
| `test_write_files_writes_hourly_json_files` | A void before capture and one after, written and read back: `capture_id` is `null` for the first, `void_amount` a string | SRC-F.1, SRC-F.2, SRC-C.10 |
| `test_summarize_source_table_counts` | The report's lines on the hand-made month | — |

### `tests/generator/sources/test_factory.py` (changed)

| Test | Cases | Rules |
| --- | --- | --- |
| `test_default_registry_has_merchants_and_authorizations` → `test_default_registry_has_every_source_built` | `SOURCE_BUILDERS` holds the three gateway sources and `merchants`, each built as its class | SRC-F.1 |
| `test_create_gateway_source_has_late_files_and_resends` (new, one case per gateway source) | `HourlyFiles` on `event_ts` with the late share and the source's name, one `DuplicateResend` on its ID column with the resend share and the same policy, and `JsonLinesWriter` | SRC-F.1, SRC-B.5, SRC-T.1 |

The spec planned one test for both; while coding it was split in two, so a gateway source's wiring fails on its own case.

`test_gateway_authorizations.py` builds its source with `build_gateway_source(GatewayAuthorizationsSource, …)`, which replaces task 17's builder. Its tests are otherwise unchanged and pass.

## Decisions to make

**A. How the gateway sources share the report.** Task 17's report (originals, copies, late files) and its column checks are the same for every gateway source.

- **A1 (recommended):** a middle class `GatewaySource` in `sources/gateway_source.py`, as above. Each gateway source only lists its columns, ID and volume, and authorizations move onto it in this PR. Refunds (task 21) get the same class for free.
- A2: a function `summarize_gateway_source(source, source_table, payments)` in a shared module, which each source's `summarize_source_table` calls. Selection and renaming stay in each class, so the three classes repeat the same `_select_source_table` with different names.

**B. One builder for the gateway sources.**

- **B1 (recommended):** `build_gateway_source(source_class, scenario, calendar)`, used by the three entries of `SOURCE_BUILDERS`. The source name and ID column come from the class, so they can't disagree with the factory (`/code-review` nit 3 of task 17).
- B2: one builder function per source, as for authorizations. Three functions with the same body.

**C. Which captures go in the captures source.**

- **C1 (recommended):** every capture, including the payments voided after capture. The capture happened, the batch held it until the void, and the void's `capture_id` points to it (SRC-3.1). Silver needs it to match the void.
- C2: only the captures that settle. Then a void after capture would point to a capture no file holds.

## Decisions made

Approved on 2026-12-15, all with the recommended option:

- **A1.** A middle class `GatewaySource` in `sources/gateway_source.py`. Each gateway source keeps its own class and module, and only lists its columns, ID and volume.
- **B1.** One `build_gateway_source(source_class, scenario, calendar)`, in `factory.py`, beside the other builders: the factory decides how each source is delivered, and the source modules import no delivery part.
- **C1.** Every capture goes in the captures source, including those voided after capture.

Found while coding, approved on 2026-12-15:

- **D. The event time of payments without an event.** On the hand-made month, the captures source stopped with `event_ts is null for a row of gateway_captures`, though every payment with a `capture_id` has a `capture_ts`. Spark merged the source's filter on the ID with the arrival policy's window filter, and evaluated the window filter (and its null-time check) first, on payments without a capture. This happens when a cached batch holds rows with and without an ID, as the cached payment paths do; Spark skips a batch whose IDs are all null.
  - **Chosen:** `GatewaySource` gives the rows without an ID a fixed placeholder event time (1970-01-01 UTC) instead of null. Those rows are filtered out, so no placeholder reaches a file. A row with an ID keeps its own time, so a null time still stops the job. The arrival policy (task 9) doesn't change.
  - Not chosen: a separate null check in the arrival policy, run before its filter (changes task 9, adds a Spark job per source, and the late-file draw has the same kind of null check); caching the selected rows so Spark can't merge the filters (memory on the whole history, and it only makes the reordering less likely).
  - Two tests in `test_gateway_source.py`: `test_build_source_table_rows_without_id_or_time_dropped` (cached in one batch; it fails without the guard) and `test_build_source_table_event_without_time_raises_error`.

## Review

`/code-review` on the branch's diff found three nits. Approved on 2026-12-15: fix the first two.

| # | Finding | Done |
| --- | --- | --- |
| 1 | A gateway subclass that maps no `event_ts` is accepted when it's created, and fails later inside the arrival policy, far from the cause | Fixed: `GatewaySource.__init__` checks it, with a test |
| 2 | A subclass without `SOURCE_NAME` or `ID_COLUMN` fails with a bare `AttributeError` from a property, which the docstring doesn't list | Fixed: `GatewaySource.__init__` checks both first and raises a `TypeError` naming the class and the constant, with a test |
| 3 | The three new test modules have no module docstring | Not changed: no test module has one, and `pyproject.toml` turns off the docstring rules for `tests/**` on purpose |

## Result

- **Code:** `GatewaySource` in `sources/gateway_source.py` (decision A1); `GatewayCapturesSource` in `gateway_captures.py` and `GatewayVoidsSource` in `gateway_voids.py`; `GatewayAuthorizationsSource` moved onto `GatewaySource`; one `build_gateway_source` in the factory for the three sources (decision B1). Every capture is written, including those voided after capture (decision C1).
- **Found while coding:** payments without an event get a placeholder event time, so Spark's merged filters don't stop the job on them (decision D).
- **Authorizations unchanged:** on the hand-made month, the 733 authorization files written on this branch are byte for byte the same as on `main`, and the report is the same.
- **Plan:** `gateway_source.py` added to the code layout. **Spec:** unchanged.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - Captures:
    - rows over the history: 14,247 (SRC-V.1 about 3,300,000 on the spec's window)
    - rows: 14232 (expected 14232) ok
    - resent duplicates: 15 (expected 14, range 0 to 29) ok
    - late files: 1 (expected 4, range 0 to 12) ok
  - Voids:
    - rows over the history: 103 (SRC-V.1 about 26,000 on the spec's window)
    - rows: 103 (expected 103) ok
    - resent duplicates: 0 (expected 0, range 0 to 1) ok
    - late files: 0 (expected 0, range 0 to 3) ok
- **Tests:** 663 pass in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff, mypy and sqlfluff are clean. The rule coverage command finds tests for SRC-2.1, SRC-2.2, SRC-3.1, SRC-F.1, SRC-F.2, SRC-B.5, SRC-T.1, SRC-C.1 and SRC-C.10, and no unknown IDs.
- **`/code-review`:** three nits; two fixed, one not changed (see Review).
- **Not yet:** the refunds and early alerts sources (task 21), the settlement source (task 22), SRC-2.2 and SRC-V.1 on the whole window (task 30).
