# Task 17: Gateway authorizations source (Source 1)

**Status:** done · **PR:** [#49](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/49) · [Plan](../plan.md)

## Why this task is needed

Tasks 15 and 16 decided every payment and its whole path. That result is the payments table: one wide row per payment, with hidden columns that no file shows. Nothing has been written yet. This task delivers the authorizations the way the payment gateway does: a JSON Lines file every hour, arriving 5 minutes after the hour it covers, with one line per authorization attempt, approved or declined (SRC-F.1, Source 1).

It is the second real source and the first gateway source. Every delivery part already exists:

- **Select:** keep the 19 SRC-1.1 columns of every payment. Declined payments are authorizations too. The hidden `segment`, `sequence_number` and the path columns are dropped.
- **Arrival:** `HourlyFiles` (task 9), keyed on `event_ts`. 0.5% of the hourly files arrive 1 to 48 hours late (SRC-B.5).
- **Traps:** `DuplicateResend` (task 10). 0.1% of the authorizations are sent again 1 to 24 hours later, in a later file, with the same `authorization_id` (SRC-T.1).
- **Write:** `JsonLinesWriter` (task 8).

Most traps are added on purpose by a trap class, like `DuplicateResend` above. **Payments before their merchant exists (SRC-T.5)** needs no class: it follows from two approved rules. A merchant sells from its onboarding time (task 15, decision P), but its onboarding row reaches the merchants files only the next morning at 05:00 UTC (task 14). So most of a new merchant's first-day authorizations arrive before its record. This task only checks that timing. Handling those authorizations belongs to the gold layer's `dim_merchant`, which will give them its unknown-merchant row until the record arrives; nothing in the generator or ingestion has to act on it.

## Worked example

Four authorizations on the spec run, and the files they land in:

| authorization_id | event_ts | What happens | File |
| --- | --- | --- | --- |
| auth_K82HZ5W0PN | 2026-08-14T15:32:07Z | on time | `gateway_authorizations/arrival_date=2026-08-14/gateway_authorizations_20260814T16.json` |
| auth_2YVR8N3CKD | 2026-08-14T15:59:59Z | on time, the same file: the 15:00 hour arrives at 16:05 | the same file |
| auth_M4QW9T6SL1 | 2026-08-14T09:10:00Z | its 10:05 file is one of the late 0.5%, 7 hours late | `…/arrival_date=2026-08-14/gateway_authorizations_20260814T17.json` |
| auth_9GT4B1XQ7M | 2026-10-31T23:40:00Z | its file would arrive on 2026-11-01 at 00:05, after the window | none (SRC-C.1) |

`auth_K82HZ5W0PN` is also one of the 0.1% sent twice. Its copy is resent 3 hours after the original arrived (16:05 + 3 h = 19:05). Like any event sent at 19:05, it goes in the file covering 19:00 to 20:00, which arrives at 20:05: the `20260814T20` file, with the same ID and values.

One line of `gateway_authorizations_20260814T16.json`:

```json
{"authorization_id":"auth_K82HZ5W0PN","payment_id":"pay_3DDAMRTXA9","merchant_id":"mer_00412","event_ts":"2026-08-14T15:32:07Z","amount":"52.40","currency":"USD","channel":"card_present","card_brand":"visa","card_type":"credit","card_bin":"423757","card_last4":"4821","issuer_country":"US","mcc":"5812","risk_score":"0.0412","status":"approved","response_code":"00","decline_type":null,"decline_source":null,"auth_code":"834201"}
```

`amount` and `risk_score` are written as strings, as the writer does for every decimal (SRC-C.7), and nulls are written as `null` (SRC-C.10). The writer adds no `arrival_ts` to the file: it is in the file's name and folder.

**SRC-T.5 on a new merchant's first day.** `mer_00413` is onboarded on Saturday 2025-11-22 at 10:00 Eastern, and its first payment comes at 10:15. That authorization arrives in the file of 2025-11-22 at 16:05 UTC. The merchant's onboarding row arrives in the merchants file of 2025-11-23 at 05:00 UTC, 13 hours later.

## What will be built

### `sources/gateway_authorizations.py`: `GatewayAuthorizationsSource(SourceGenerator)` (decision A)

```python
factory = SourceGeneratorFactory(scenario, calendar)
authorizations_source = factory.create("gateway_authorizations")
source_table = authorizations_source.build_source_table({"payments": payments})
written = authorizations_source.write_files(
    source_table, output_folder, date(2026, 8, 1), date(2026, 8, 31)
)
authorizations_source.summarize_source_table(source_table, payments).write_to_log(logger)
```

What the subclass gives:

| Member | Value |
| --- | --- |
| `source_name` | `gateway_authorizations` (the inbox folder; also the file prefix, SRC-F.2) |
| `columns` | The 19 SRC-1.1 columns in the spec's order, with their types: built from `PAYMENT_COLUMN_TYPES` (task 15), which holds them first and in this order, rather than written out again |
| `order_columns` | `("authorization_id",)`: unique within a file, since a resent copy always lands in a later file than its original |
| `input_entities` | `("payments",)`: the table `build_payment_paths` returns, which task 29 saves as `landing.generator_payments` (decision B) |
| `_select_source_table` | Selects `columns` from the payments, every row |

`summarize_source_table(source_table, payments)` (decision C) returns a `CountReport` titled "gateway authorizations source report":

- **rows (exact):** the source table's original rows, against the payments whose file arrives by `end_date`. The originals are the rows less the resent copies. The expected rows come from the arrival policy, so the window rule lives in the policy alone, as in task 14.
- **resent duplicates (share):** the copies, against 0.1% of the originals (SRC-T.1).
- **late files (share):** the hourly files that arrived later than their on-time hour, against 0.5% of the files (SRC-B.5).
- **an information line:** "rows over the history: N (SRC-V.1 about 3,650,000 on the spec's window)". It is not a check, since it only holds on the spec's 24-month window.

**Input:** the payments from `build_payment_paths` (`PAYMENT_PATH_COLUMN_TYPES`).

**Output:** the source table: the 19 columns, then `arrival_ts`. `write_files` writes it as `gateway_authorizations/arrival_date=<date>/gateway_authorizations_<YYYYMMDD>T<HH>.json`.

#### Output table

**`build_source_table` → the source table**, before writing (the worked example's rows; most columns left out):

| authorization_id | event_ts | status | … | arrival_ts |
| --- | --- | --- | --- | --- |
| auth_K82HZ5W0PN | 2026-08-14 15:32:07 | approved | … | 2026-08-14 16:05:00 |
| auth_K82HZ5W0PN | 2026-08-14 15:32:07 | approved | … | 2026-08-14 20:05:00 (the resent copy) |
| auth_2YVR8N3CKD | 2026-08-14 15:59:59 | declined | … | 2026-08-14 16:05:00 |
| auth_M4QW9T6SL1 | 2026-08-14 09:10:00 | approved | … | 2026-08-14 17:05:00 (late file) |

**`summarize_source_table` → the report** (on the hand-made month; the first line counts every row, copies included):

```
gateway authorizations source report
rows over the history: 15,627 (SRC-V.1 about 3,650,000 on the spec's window)
rows: 15615 (expected 15615) ok
resent duplicates: 12 (expected 16, range 0 to 31) ok
late files: 3 (expected 4, range 0 to 11) ok
```

### `sources/factory.py`: the second builder

- `build_gateway_authorizations_source(scenario, calendar) -> GatewayAuthorizationsSource`. It wires:
  - `HourlyFiles(scenario, calendar, "gateway_authorizations", "event_ts", GATEWAY_LATE_FILE_SHARE)`;
  - `[DuplicateResend(scenario, "gateway_authorizations", "authorization_id", GATEWAY_RESEND_SHARE, policy)]`;
  - `JsonLinesWriter()`.
- `SOURCE_BUILDERS` gets `"gateway_authorizations"`.

### `sources/gateway_delivery_shares.py`: the two shares of the gateway sources (decision A)

- `GATEWAY_LATE_FILE_SHARE = 0.005` (SRC-B.5): the share of each gateway source's hourly files that arrive 1 to 48 hours late.
- `GATEWAY_RESEND_SHARE = 0.001` (SRC-T.1): the share of each gateway source's events sent again in a later file.

The factory imports them here for authorizations, and tasks 18 and 21 for captures, voids and refunds.

### `docs/components/source_data/plan.md` (changed, decision A)

The code layout's `gateway.py` line becomes one line per gateway source: `gateway_authorizations.py`, `gateway_captures.py`, `gateway_voids.py` and `gateway_refunds.py`, plus a line for `gateway_delivery_shares.py`. Task 17's line links to this file.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| No `payments` table given | `KeyError: gateway_authorizations needs the tables ['payments'], missing ['payments']; got [...]` | `SourceGenerator._check_input_tables` |
| The payments lack an SRC-1.1 column, or have another type | `KeyError` / `TypeError`, naming the column | `SourceGenerator._check_column_types` |
| A payment with a null `event_ts` | The job stops, naming the column and the source | `ArrivalPolicy.assign_arrival` |
| Two rows of one file with the same `authorization_id` | The job stops, naming the file and the values | The writer's unique order check (task 8) |
| Rows lost or added between the payments and the source table | `ValueError: the source table's rows: 15614, expected 15615; rows were lost or added between the payments and the files` | `check_count_matches` |

**Reuses:** `SourceGenerator` and `SOURCE_BUILDERS` (task 11), `HourlyFiles` and `keep_arrivals_in_window` (task 9), `DuplicateResend` (task 10), `JsonLinesWriter` (task 8), `PAYMENT_COLUMN_TYPES` (task 15), `CountReport`, `build_exact_count_check`, `build_share_count_check` and `check_count_matches`. No new delivery part is needed.

**Not in this task:**
- The capture and void sources (Sources 2 and 3), in task 18; refunds (Source 4), in task 21.
- SRC-V.1 on the spec's whole window, in task 30's acceptance tests.
- Saving the payments as `landing.generator_payments`, in task 29.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-1.1 Columns | The 19 columns, in order, with their types, as written to the files | — |
| SRC-F.1 Delivery schedule | Source 1's row: `gateway_authorizations` folder, JSON Lines, one file per hour, 5 minutes after the hour it covers | Each source's own task |
| SRC-F.2 File names | `gateway_authorizations_<YYYYMMDD>T<HH>.json` | Each source's own task |
| SRC-B.5 Late arrivals | 0.5% of the hourly files arrive 1 to 48 hours late | Tasks 18 and 21: the other gateway sources |
| SRC-T.1 Duplicate events | 0.1% of the authorizations resent 1 to 24 hours later, with the same ID | Tasks 18, 21, 26 |
| SRC-T.5 Payments before their merchant exists | A new merchant's first-day authorizations arrive before its onboarding row (decision D) | — |
| SRC-C.1 History window | No file arrives after `end_date` | Each source's own task |
| SRC-C.10 JSON files | Nulls written as `null`, decimals as strings | — |

## Tests

The hand-made month from `tests/generator/business_rules/conftest.py` (40 merchants, March 2026, about 15,600 payments) is not visible from `tests/generator/sources/`. So it moves to `tests/generator/conftest.py`, where both folders see it (decision E). Hand-made payments cover the exact cases.

### `tests/generator/sources/test_gateway_authorizations.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestGatewayAuthorizationsSource.test_build_source_table_spec_columns_in_order` | The 19 SRC-1.1 columns in the spec's order with their types, then `arrival_ts`; `segment`, `sequence_number` and the path columns are gone | SRC-1.1 |
| `test_build_source_table_every_attempt_once` | On the hand-made month, every payment, approved or declined, has one original row | SRC-1.1 |
| `test_build_source_table_arrives_five_minutes_after_the_hour` | `event_ts` 15:32:07 and 15:59:59 arrive at 16:05; 16:00:00 at 17:05, with late files and duplicates turned off | SRC-F.1 |
| `test_build_source_table_late_files_one_to_48_hours` | On the hand-made month: every original row arrives on time or a whole 1 to 48 hours late; a late file's rows are all late together | SRC-B.5 |
| `test_build_source_table_duplicates_resent_later` | On the hand-made month: each copy has the same values as its original and arrives 2 to 25 hours after it, at 5 minutes past an hour (resent 1 to 24 hours after, in the next file); about 0.1% are copied | SRC-T.1 |
| `test_build_source_table_end_date_rows_dropped` | A payment at 23:40 on `end_date` gets no row; one at 22:30 arrives at 23:05 | SRC-C.1 |
| `test_build_source_table_first_day_before_merchant_record` | A hand-made merchant onboarded at 10:00 Eastern, with payments that day: each authorization's file arrives before the merchants source's file with its onboarding row | SRC-T.5 |
| `test_write_files_writes_hourly_json_files` | Hand-made payments over two hours are written to `gateway_authorizations/arrival_date=…/gateway_authorizations_<YYYYMMDD>T<HH>.json`; read back, `amount` and `risk_score` are strings, `event_ts` ends with `Z` and nulls are `null` | SRC-F.1, SRC-F.2, SRC-C.10 |
| `test_summarize_source_table_counts` | The report's lines on the hand-made month | — |
| `test_summarize_source_table_lost_rows_raises_error` | A source table missing one original row raises `ValueError` with both counts | — |
| `test_build_source_table_missing_column_raises_error` | Payments without `auth_code` raise `KeyError` naming the column | — |

### `tests/generator/sources/test_factory.py` (changed)

| Test | Cases | Rules |
| --- | --- | --- |
| `test_default_registry_has_merchants` → `test_default_registry_has_merchants_and_authorizations` | `SOURCE_BUILDERS` holds `gateway_authorizations` and `merchants`. The factory creates a `GatewayAuthorizationsSource` with `HourlyFiles` (late share 0.005), one `DuplicateResend` (share 0.001) and `JsonLinesWriter` | SRC-F.1, SRC-B.5, SRC-T.1 |

## Decisions to make

**A. Where the code goes.** The plan's layout has one `sources/gateway.py` for the four gateway sources: authorizations, captures, voids and refunds. The four are four classes with different columns and rows. But all four use the same two shares when they set up their delivery parts:

| Constant | Value | Rule | Used by |
| --- | --- | --- | --- |
| `GATEWAY_LATE_FILE_SHARE` | 0.005 | SRC-B.5: 0.5% of the hourly files arrive 1 to 48 hours late | `HourlyFiles` |
| `GATEWAY_RESEND_SHARE` | 0.001 | SRC-T.1: 0.1% of the events are sent again in a later file | `DuplicateResend` |

Each share must be written once, so a change to the spec's rate changes one line.

- **A1 (recommended):** one module per source: `sources/gateway_authorizations.py` here, then `gateway_captures.py`, `gateway_voids.py` and `gateway_refunds.py` in tasks 18 and 21, which follows task 16's rule of one file per class. The two shares go in their own small module, `sources/gateway_delivery_shares.py`, which all four sources import. No gateway source imports another, and the shares don't belong to any one of them. The plan's layout changes in this PR.
- A2: one module per source as in A1, with the two shares in `gateway_authorizations.py`, the first one built; the later three modules import them from there. One file fewer, but captures, voids and refunds then depend on the authorizations module only to read two numbers that aren't about authorizations.
- A3: one `sources/gateway.py` holding all four classes and the shares, as the plan says. One file grows with each of tasks 17, 18 and 21.

**B. The name of the input table.**

- **B1 (recommended):** `payments`, saved by task 29 as `landing.generator_payments`. It holds every payment with its whole path, which every gateway source and the settlement source read.
- B2: `payment_paths`, to tell it apart from task 15's table without paths. But task 15's table is never saved on its own.

**C. The report.**

- **C1 (recommended):** as above: the rows (exact), the resent duplicates and the late files (shares), and SRC-V.1 as an information line.
- C2: the rows only, as in task 14.

**D. How SRC-T.5 is checked.** In winter, a payment from 23:00 to 23:59 Eastern is in the hourly file arriving at 05:05 UTC the next day, 5 minutes after the merchants file of 05:00. And a late gateway file can arrive after the merchant's record. So "every first-day payment arrives before the merchant" is not true of every row.

- **D1 (recommended):** test that the hand-made merchant's first-day authorizations, before 23:00 Eastern and with no late file, all arrive before its onboarding row. Also record in the spec that most first-day payments arrive first, not all.
- D2: make it true of every row: delay the merchants file, or move those payments. That changes approved rules for a corner the unknown-merchant row handles anyway.

**E. Where the hand-made month lives.** Task 16 put it in `tests/generator/business_rules/conftest.py`, which the `sources/` tests can't see.

- **E1 (recommended):** move it to `tests/generator/conftest.py`, beside the Spark session fixture, so both folders share one build per session.
- E2: build it again in a `tests/generator/sources/conftest.py`. That copies the fixture and builds the month twice per run.

## Decisions made

Approved on 2026-12-15, all with the recommended option:

- **A1.** One module per gateway source; the two shares in `sources/gateway_delivery_shares.py`, imported by all four (named `gateway_delivery_shares` rather than `gateway_delivery`, which said too little, or `gateway_delivery_trap_shares`, since late files are SRC-B.5, not a trap).
- **B1.** The input table is `payments`.
- **C1.** The report has the rows (exact), the resent duplicates and the late files (shares), and SRC-V.1 as an information line.
- **D1.** SRC-T.5 is tested on a hand-made merchant's first-day payments before 23:00 Eastern with no late file; the spec says most first-day payments arrive before the record, not all.
- **E1.** The hand-made month moves to `tests/generator/conftest.py`.

Found while writing the tests:

- **The worked example's resent copy.** The example put `auth_K82HZ5W0PN`'s copy in the `T19` file (19:05). A copy resent at 19:05 goes in the next file, covering 19:00 to 20:00, which arrives at 20:05 (task 10: copies arrive 2 to 25 hours after the original). The code already does this; the example and the SRC-T.1 test's description were corrected to `T20` and 2 to 25 hours.
- **The SRC-T.5 test uses the source with no late file and no duplicate,** as D1 asks, so a late hour drawn for the hand-made times can't change the result.
- **`/code-review` nits (2026-12-15), all five fixed as recommended:**
  1. `summarize_source_table` now checks the source table's columns and `arrival_ts` before counting, so a missing column raises `KeyError` naming it, not a Spark error; new test `test_summarize_source_table_missing_arrival_raises_error`.
  2. A late file of the window's last 48 hours whose arrival falls after `end_date` is counted neither as late nor as a file; the docstring says so. Kept, since counting it exactly would cost a third Spark job.
  3. The ID column is the public `AUTHORIZATION_ID_COLUMN`, which the factory imports instead of repeating `"authorization_id"`.
  4. The factory test compares the shares to `GATEWAY_LATE_FILE_SHARE` and `GATEWAY_RESEND_SHARE` instead of the literals.
  5. `test_payments.py`'s fixture docstring points to `tests/generator/conftest.py`.

## Result

- **Code:** `GatewayAuthorizationsSource` in `sources/gateway_authorizations.py`; the two gateway shares in `sources/gateway_delivery_shares.py` (decision A1); `build_gateway_authorizations_source` in the factory's `SOURCE_BUILDERS`.
- **Spec:** the SRC-T.5 row says most first-day payments arrive before the merchant's record, not all (decision D1). **Plan:** one line per gateway source in the code layout.
- **The hand-made month (40 merchants, March 2026, scale 0.001):** the report reads
  - rows over the history: 15,627 (SRC-V.1 about 3,650,000 on the spec's window)
  - rows: 15615 (expected 15615) ok
  - resent duplicates: 12 (expected 16, range 0 to 31) ok
  - late files: 3 (expected 4, range 0 to 11) ok
- **Tests:** 637 pass locally and in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff, mypy and sqlfluff are clean. The rule coverage command finds tests for SRC-1.1, SRC-F.1, SRC-F.2, SRC-B.5, SRC-T.1, SRC-T.5, SRC-C.1 and SRC-C.10, and no unknown IDs.
- **`/code-review`:** five nits, all fixed as recommended (see Decisions made).
- **Not yet:** the capture and void sources (task 18), refunds (task 21), saving the payments (task 29), SRC-V.1 on the whole window (task 30).
