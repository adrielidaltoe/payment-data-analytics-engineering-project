# Task 21: Gateway refunds and early alerts sources (Sources 4 and 7)

**Status:** done · **PR:** [#53](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/53) · [Plan](../plan.md)

## Why this task is needed

Tasks 19 and 20 decided the refunds and the early alerts, but nothing writes them yet. Without the files:

- silver can't tell which settled payments gave money back, or why;
- question 14 and M16 (the early resolution rate) can't be computed, because the alerts and their outcomes are not in the inbox.

This task writes both sources the way their systems send them (SRC-F.1):

| # | Source | One file per | Arrives | Late files | Traps |
| --- | --- | --- | --- | --- | --- |
| 4 | `gateway_refunds` | Hour | 5 minutes after the hour it covers | 0.5% of files, 1 to 48 hours late (SRC-B.5) | 0.1% resent (SRC-T.1) |
| 7 | `early_alerts` | Network batch, 02:00, 08:00, 14:00 and 20:00 UTC, every day | At the batch time | None: batches are never late | None |

The refunds source is the fourth gateway source. It is built like the other three (task 18), with `GatewaySource`. The early alerts source is new in two ways:

1. **One row per event, not per alert.** The alerts table has one row per alert (task 20, decision G1). The file has one row per event (SRC-7.1): `alert_received`, then `alert_refunded` or `alert_expired`. This task splits each alert into its two events and gives each an `ale_` ID.
2. **Network batches.** Its arrival policy is `NetworkBatchFiles` (task 9), with the batch hours task 20 put in `ALERT_BATCH_HOURS`. Every event time is already a batch time (task 20, decision D1), so each event arrives at its own `alert_ts`.

## The rules, from the spec

- **SRC-4.1:** each refund has the columns `refund_id`, `payment_id`, `event_ts`, `refund_amount`, `reason`, in that order.
- **SRC-4.5:** refunds triggered by an early alert use `reason = dispute_alert`.
- **SRC-7.1:** each alert event has the columns `alert_event_id` (`ale_`), `alert_id` (`alr_`), `acquirer_reference`, `network`, `alert_type` (`alert_received`, `alert_refunded` or `alert_expired`), `amount`, `alert_ts` (the batch time), in that order.
- **SRC-7.3:** a refunded alert gets a refund with `reason = dispute_alert` from the gateway, and an `alert_refunded` event from the network.
- **SRC-7.4:** an expired alert gets `alert_expired` 72 hours after the alert.
- **SRC-F.1, SRC-F.2:** the schedules above; files named `gateway_refunds_<YYYYMMDD>T<HH>.json` and `early_alerts_<YYYYMMDD>T<HH>.json`.
- **SRC-B.5, SRC-T.1:** the refunds' late files and resent copies, as for every gateway source.
- **SRC-C.1:** nothing arrives after `end_date`.
- **SRC-V.1:** about 100,000 refunds and 6,000 alert events over the spec's 24 months.

## Worked example

Task 20's two alerts on `mer_00412`'s sales, and one ordinary refund:

| alert_id | payment_id | network | amount | received_ts | outcome | refund_ts | refunded_ts | expired_ts |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alr_3T6W1K9H2P | pay_7KQ2M4XW8B | visa | 100.00 | 2026-03-22T14:00:00Z | refunded | 2026-03-24T07:12:30Z | 2026-03-24T08:00:00Z | — |
| alr_8M2Q4C7N1D | pay_2H7R5N4M8T | mastercard | 65.00 | 2026-03-10T20:00:00Z | expired | — | — | 2026-03-13T20:00:00Z |

**Refunds source:** one row per refund of the refunds table, ordinary and alert refunds alike (decision A). `event_ts` is the table's `refund_ts`. The table's `merchant_id`, `batch_id` and `settlement_date` are not written: the gateway doesn't send them, and the settlement file (task 22) carries the settlement.

| refund_id | payment_id | event_ts | refund_amount | reason | File |
| --- | --- | --- | --- | --- | --- |
| ref_5V8N2K4T7Q | pay_7KQ2M4XW8B | 2026-03-24T07:12:30Z | 100.00 | dispute_alert | `gateway_refunds_20260324T08.json` |
| ref_2D9K6R1W3H | pay_3DDAMRTXA9 | 2026-03-18T16:40:02Z | 25.00 | customer_return | `gateway_refunds_20260318T17.json` |

**Early alerts source:** four rows, two per alert. The event IDs come from the alert's sequence number (decision B).

| alert_event_id | alert_id | acquirer_reference | network | alert_type | amount | alert_ts | File |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ale_7C2N5R8V4J | alr_3T6W1K9H2P | 24692166064000012345671 | visa | alert_received | 100.00 | 2026-03-22T14:00:00Z | `early_alerts_20260322T14.json` |
| ale_4H1W9D3M6T | alr_3T6W1K9H2P | 24692166064000012345671 | visa | alert_refunded | 100.00 | 2026-03-24T08:00:00Z | `early_alerts_20260324T08.json` |
| ale_9Q5B2X7K1F | alr_8M2Q4C7N1D | 24692166054000009876543 | mastercard | alert_received | 65.00 | 2026-03-10T20:00:00Z | `early_alerts_20260310T20.json` |
| ale_3L8R6N2C5Z | alr_8M2Q4C7N1D | 24692166054000009876543 | mastercard | alert_expired | 65.00 | 2026-03-13T20:00:00Z | `early_alerts_20260313T20.json` |

The refund (07:12:30) comes before the network's `alert_refunded` (08:00), as SRC-7.3 describes: the merchant refunds, then the network reports it in its next batch.

One line of `early_alerts_20260324T08.json`:

```json
{"alert_event_id":"ale_4H1W9D3M6T","alert_id":"alr_3T6W1K9H2P","acquirer_reference":"24692166064000012345671","network":"visa","alert_type":"alert_refunded","amount":"100.00","alert_ts":"2026-03-24T08:00:00Z"}
```

**At the end of the window.** An alert received on 30 October 2026 that expires on 2 November has only its `alert_received` event in the files: the expiry comes after `end_date`, so the arrival policy drops it (SRC-C.1). Its refund, if it is refunded after `end_date`, is dropped the same way. This is what a real inbox looks like on the simulated "today".

## What will be built

### `sources/gateway_source.py` (changed): the input table comes from the subclass (decision C)

Today `GatewaySource` reads the payments: `input_entities` is `("payments",)` and `input_column_types` is `PAYMENT_PATH_COLUMN_TYPES`. Refunds read the refunds table instead. Both are already properties, so the refunds class overrides them. The mapping property `payment_columns` is renamed `input_columns`, since its values are no longer always payments columns. Nothing else changes, and the files of the three existing gateway sources stay the same.

### `sources/gateway_refunds.py`: `GatewayRefundsSource(GatewaySource)`

| Member | Value |
| --- | --- |
| `SOURCE_NAME` | `gateway_refunds` |
| `ID_COLUMN` | `refund_id` |
| `input_entities` | `("refunds",)` |
| `input_column_types` | `REFUND_COLUMN_TYPES` (task 19) |
| `input_columns` | `refund_id`, `payment_id`, `event_ts` ← `refund_ts`, `refund_amount`, `reason` (SRC-4.1's order) |
| `spec_run_volume_rows` | 100,000 |

The report is `GatewaySource`'s, titled "gateway refunds source report": rows (exact), resent copies and late files.

```python
refunds_source = factory.create("gateway_refunds")
source_table = refunds_source.build_source_table({"refunds": refunds})
refunds_source.summarize_source_table(source_table, refunds).write_to_log(logger)
```

`refunds` holds the ordinary and the alert refunds together (decision A). Task 29 builds it; the tests union `build_refunds` and `build_alert_refunds`.

### `sources/early_alerts.py`: `EarlyAlertsSource(SourceGenerator)`

**Constants:**

- `EARLY_ALERTS_COLUMNS`: the SRC-7.1 columns, in order, with their types (`alert_event_id` string, `alert_id` string, `acquirer_reference` string, `network` string, `alert_type` string, `amount` decimal(18,2), `alert_ts` timestamp).
- `ALERT_RECEIVED`, `ALERT_REFUNDED`, `ALERT_EXPIRED`: the three `alert_type` values.
- `RECEIVED_EVENT_SLOT = 0`, `OUTCOME_EVENT_SLOT = 1`, `ALERT_EVENT_SLOT_COUNT = 2` (decision B).
- `ALERT_TIME_COLUMN = "alert_ts"`, which the factory gives the arrival policy.
- `SPEC_RUN_VOLUME_ROWS = 6000`.

**The class:**

| Member | What it does |
| --- | --- |
| `source_name` | `early_alerts` |
| `columns` | `EARLY_ALERTS_COLUMNS` |
| `order_columns` | `("alert_event_id",)` |
| `input_entities` | `("alerts",)` |
| `_select_source_table(generator_tables)` | Checks the alerts have the columns it reads, with `ALERT_COLUMN_TYPES`' types (`alert_id`, `acquirer_reference`, `network`, `amount`, `received_ts`, `outcome`, `refunded_ts`, `expired_ts`, `sequence_number`). Returns the union of two selects: every alert's `alert_received` event at `received_ts`, and its outcome event, `alert_refunded` at `refunded_ts` or `alert_expired` at `expired_ts`. No row is filtered, so the Spark filter ordering of task 18's decision D doesn't arise. |
| `summarize_source_table(source_table, alerts)` | The "early alerts source report", below. |

**A function:** `build_alert_event_id(id_factory, alert_sequence_number, event_slot)`: the `ale_` ID of sequence number `alert_sequence_number × ALERT_EVENT_SLOT_COUNT + event_slot` (decision B). It mirrors task 19's `build_refund_id`.

**The report** on the saved source table and alerts:

```
early alerts source report
rows over the history: 30 (SRC-V.1 about 6,000 on the spec's window)
events: 15 alert_received, 8 alert_refunded, 7 alert_expired
rows: 30 (expected 30) ok
```

(The hand-made month's numbers from task 20: 15 alerts, 8 refunded.) The expected rows are the events the arrival policy keeps, as in the other reports, so the window rule lives in the policy alone. There are no resent copies or late files to count.

```python
alerts_source = factory.create("early_alerts")
source_table = alerts_source.build_source_table({"alerts": alerts})
alerts_source.summarize_source_table(source_table, alerts).write_to_log(logger)
```

### `sources/factory.py` (changed)

- `"gateway_refunds": partial(build_gateway_source, GatewayRefundsSource)`.
- `"early_alerts": build_early_alerts_source`, a new builder: `NetworkBatchFiles(scenario, calendar, "early_alerts", ALERT_TIME_COLUMN, ALERT_BATCH_HOURS, is_business_days_only=False)`, no traps, `JsonLinesWriter()`.

### `core/identifiers.py`: no change

`CodedPrefix.ALERT_EVENT` (`ale`) is already there (task 6).

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| The refunds lack `refund_ts` (or another column the source reads), or it has another type | `KeyError` / `TypeError`, naming the column | `check_column_types` (core), through `GatewaySource` |
| The alerts lack `refunded_ts` (or another column the source reads), or it has another type | `KeyError: the table has no refunded_ts column` / `TypeError` | `check_column_types` (core) |
| An alert's outcome is neither `refunded` nor `expired` | The job stops: `alert alr_… has outcome 'disputed', not refunded or expired` | new, in `_select_source_table` |
| A refunded alert has a null `refunded_ts`, or an expired one a null `expired_ts` | The job stops: `alert_ts is null for a row of early_alerts` | The arrival policy (task 9) |
| Two events with the same ID in one file | The job stops, naming the file | The writer (task 8) |
| Rows lost or added between the alerts and the source table | `ValueError: the source table's rows: 29, expected 30; rows were lost or added between the alerts and the files` | `check_count_matches` |
| A summary of a source table without `arrival_ts` | `KeyError: the table has no arrival_ts column` | `check_column_type` (core) |

**Reuses:** `GatewaySource` and `build_gateway_source` (task 18); `SourceGenerator`, `NetworkBatchFiles`, `JsonLinesWriter`; `REFUND_COLUMN_TYPES` (task 19); `ALERT_COLUMN_TYPES`, `ALERT_BATCH_HOURS`, `REFUNDED_OUTCOME` and `EXPIRED_OUTCOME` (task 20); `IdFactory.build_coded_id` and `CodedPrefix.ALERT_EVENT`; `check_column_type`, `check_column_types`, `CountReport`, `build_exact_count_check` and `check_count_matches`. The tests move `month_refunds` and `month_alerts` from `test_alerts.py` to `conftest.py`, so the business rule tests and the source tests share them, and add `month_all_refunds` (ordinary and alert refunds together).

**Not in this task:**

- Saving the alerts and joining the alert refunds into the refunds table: task 29.
- The refund lines of the settlement files: task 22.
- The chargebacks after expired alerts: task 23.
- SRC-V.1 and SRC-7.2 on the whole window: task 30.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-4.1 Columns (refunds) | The 5 file columns, in order, with their types (task 19 covered the table) | — |
| SRC-4.5 Alert refunds | The alert refunds are in the refunds source, with `reason = dispute_alert` | — |
| SRC-7.1 Columns (alerts) | The 7 columns, in order, with their types; `ale_` and `alr_` IDs | — |
| SRC-7.3 Refunded alerts | Each refunded alert's `alert_refunded` event, after its `dispute_alert` refund in the refunds source | — |
| SRC-7.4 Expired alerts | Each expired alert's `alert_expired` event, 72 hours after its `alert_received` | Task 23 (the chargebacks) |
| SRC-F.1 Delivery schedule | Source 4 hourly, Source 7 in its four daily batches | Tasks 22, 26, 27, 28 |
| SRC-F.2 File names | `gateway_refunds_…` and `early_alerts_…` | Same |
| SRC-B.5 Late arrivals | The refunds' 0.5% of late files | Tasks 22, 27 |
| SRC-T.1 Duplicate events | 0.1% of refunds resent | Task 26 |
| SRC-C.1 History window | An event arriving after `end_date` is dropped, in both sources | Each source's task |
| SRC-C.10 JSON files | Amounts written as strings | — |
| SRC-C.12 IDs | `ale_` event IDs, unique, two per alert | — |

## Tests

The hand-made month (`tests/generator/conftest.py`) has about 410 ordinary refunds, 8 alert refunds and 15 alerts (30 events). Hand-made rows cover the exact cases.

### `tests/generator/sources/test_gateway_refunds.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestGatewayRefundsSource.test_build_source_table_spec_columns_in_order` | The 5 SRC-4.1 columns in order with their types, then `arrival_ts` | SRC-4.1 |
| `test_build_source_table_one_row_per_refund` | On the hand-made month's ordinary and alert refunds: each refund has one original row, with the table's `refund_ts` as `event_ts`; the alert refunds have `reason = dispute_alert` | SRC-4.1, SRC-4.5 |
| `test_build_source_table_arrives_in_refund_hour_file` | A refund at 16:40:02 arrives at 17:05 | SRC-F.1 |
| `test_build_source_table_end_date_rows_dropped` | A refund at 23:40 on `end_date` gets no row | SRC-C.1 |
| `test_build_source_table_late_files_whole_hours` (split while coding, decision D) | One hand-made refund an hour for 183 days, through the factory's source: late files exist, their count is in the 0.5% range, each is 1 to 48 whole hours late with its rows together | SRC-B.5 |
| `test_build_source_table_duplicates_keep_values` (split while coding, decision D) | On the hand-made month: copies exist, their count is in the 0.1% range, and each has its original's values | SRC-T.1 |
| `test_write_files_writes_hourly_json_files` | Hand-made refunds written to `gateway_refunds/arrival_date=…/gateway_refunds_<YYYYMMDD>T<HH>.json`; read back, `refund_amount` is a string | SRC-F.1, SRC-F.2, SRC-C.10 |
| `test_summarize_source_table_counts` | The report's lines on the hand-made month | — |
| `test_build_source_table_missing_refunds_column_raises_error` | Refunds without `refund_ts` raise `KeyError` naming it | — |

### `tests/generator/sources/test_early_alerts.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestEarlyAlertsSource.test_build_source_table_spec_columns_in_order` | The 7 SRC-7.1 columns in order with their types, then `arrival_ts` | SRC-7.1 |
| `test_build_source_table_two_events_per_alert` | On the hand-made month: each alert has one `alert_received` at `received_ts` and one outcome event; `alert_id`, `acquirer_reference`, `network` and `amount` are the alert's | SRC-7.1, SRC-7.3, SRC-7.4 |
| `test_build_source_table_refunded_alert_follows_refund` | On the hand-made month: each `alert_refunded` event's payment has a `dispute_alert` row in the refunds source with an earlier `event_ts` | SRC-7.3, SRC-4.5 |
| `test_build_source_table_expired_72_hours_after_received` | On the hand-made month: each `alert_expired` is 72 hours after its `alert_received` | SRC-7.4 |
| `test_build_source_table_event_ids_unique` | On the hand-made month: every `alert_event_id` starts with `ale_`, has a 10-character code, and none repeats | SRC-C.12 |
| `test_build_source_table_arrives_at_alert_time` | Every row's `arrival_ts` is its `alert_ts`, at 02, 08, 14 or 20 UTC | SRC-F.1, SRC-7.1 |
| `test_build_source_table_end_date_rows_dropped` | A hand-made alert received on 30 October 2026 and expiring on 2 November: only `alert_received` gets a row | SRC-C.1 |
| `test_build_source_table_unknown_outcome_raises_error` | An alert with outcome `disputed` stops the job, naming the alert and the outcome | — |
| `test_build_source_table_missing_alerts_column_raises_error` | Alerts without `refunded_ts` raise `KeyError` naming it | — |
| `test_write_files_writes_batch_json_files` | Hand-made events written to `early_alerts/arrival_date=…/early_alerts_<YYYYMMDD>T<HH>.json`; read back, `amount` is a string | SRC-F.1, SRC-F.2, SRC-C.10 |
| `test_summarize_source_table_counts` | The report's lines on the hand-made month | — |
| `test_summarize_source_table_lost_rows_raises_error` | A source table missing one event raises `ValueError` with both counts | — |
| `test_summarize_source_table_missing_arrival_raises_error` | A source table without `arrival_ts` raises `KeyError` naming it | — |

### `tests/generator/sources/test_early_alerts.py`: `TestBuildAlertEventId`

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_alert_event_id_slots_give_distinct_ids` | Sequence numbers 1 and 2, slots 0 and 1: four different `ale_` IDs; the same inputs give the same ID | SRC-C.12 |

### `tests/generator/sources/test_factory.py` (changed)

| Test | Cases | Rules |
| --- | --- | --- |
| `test_default_registry_has_every_source_built` | Adds `gateway_refunds` and `early_alerts` | SRC-F.1 |
| `test_create_gateway_source_has_late_files_and_resends` | Adds a `gateway_refunds` case | SRC-F.1, SRC-B.5, SRC-T.1 |
| `test_create_early_alerts_has_network_batches` (new) | `NetworkBatchFiles` on `alert_ts` with `ALERT_BATCH_HOURS`, every day; no traps; `JsonLinesWriter` | SRC-F.1 |

### Existing tests (changed)

- `test_gateway_source.py`: the test subclass's `payment_columns` becomes `input_columns`. The other gateway tests pass unchanged.
- `test_alerts.py`: reads `month_refunds` and `month_alerts` from `conftest.py`.

## Decisions to make

**A. Where the alert refunds join the refunds source's input.** The refunds source must write the ordinary refunds (task 19) and the alert refunds (task 20).

- **A1 (recommended):** the source reads one `refunds` table holding both. Task 29 unions `build_refunds` and `build_alert_refunds` before saving `generator_refunds`, as task 20 planned, and the tests union them here. The source stays a projection of one table, like the other gateway sources.
- A2: the source reads `refunds` and `alerts`, and calls `build_alert_refunds` itself. Delivery would then run a business rule, and the refunds table saved in task 29 would lack the alert refunds that the settlement source (task 22) needs.

**B. The alert event IDs.** Each alert has two events, each needing an `ale_` ID that is the same on every run.

- **B1 (recommended):** the event's sequence number is its alert's `sequence_number` × 2 + its slot (0 received, 1 refunded or expired), built by `build_alert_event_id`, as task 19 builds refund IDs from their slots. Unique by construction, and no sort or extra Spark job.
- B2: number the events afresh with `IdFactory.add_sequence_numbers`. It needs a sale month per event and a sort over the alerts, for the same result.

**C. How `GatewaySource` reads a table other than the payments.**

- **C1 (recommended):** `GatewayRefundsSource` overrides `input_entities` and `input_column_types`, and `payment_columns` is renamed `input_columns` in `GatewaySource` and its three subclasses. The rename changes no file; the name says what the mapping holds.
- C2: keep the name `payment_columns`, and the refunds class maps refunds columns under it. No change to the existing classes, but the name would be wrong for one source in four.

## Decisions made

Approved on 2026-12-17, all with the recommended option:

- **A1:** the refunds source reads one `refunds` table holding the ordinary and the alert refunds. Task 29 builds it as the union of `build_refunds` and `build_alert_refunds` (they can't be built in one step: the alerts need the ordinary refunds, and the alert refunds need the alerts); the tests union them here.
- **B1:** an alert event's sequence number is its alert's `sequence_number` × 2 + its slot (0 received, 1 refunded or expired), built by `build_alert_event_id`.
- **C1:** `GatewayRefundsSource` overrides `input_entities` and `input_column_types`; `payment_columns` is renamed `input_columns`.

### Found while coding (approved 2026-12-17)

- **D. Late refund files on the hand-made month.** The month has 418 refunds, so about 2 late files are expected, and none came out: the planned `test_build_source_table_late_files_and_duplicates` would have checked no late file. **Chosen:** split it in two. `test_build_source_table_late_files_whole_hours` builds one hand-made refund an hour for 183 days (about 22 late files expected) through the factory's refunds source; `test_build_source_table_duplicates_keep_values` keeps the duplicate checks on the month, which has 1 resent copy. Not chosen: leave SRC-B.5 to the factory's wiring test and the `HourlyFiles` tests of task 9.
- **E. The test Spark session's memory.** With the new tests, the full pytest run failed twice, the same way, on an unchanged test (`test_data_traps.py::TestDuplicateResend::test_apply_copy_of_friday_last_batch_lands_on_monday`) with `java.lang.OutOfMemoryError: Java heap space`; that test file passes alone, and the full run passes (719 tests) with a 2 GB driver heap. The session had Spark's default 1 GB, whatever the machine, so CI would fail too. **Chosen:** the `spark` fixture in `tests/generator/conftest.py` sets `spark.driver.memory` to `2g`. Not chosen: searching for what holds the memory (several 11-minute runs, and the suite would stay near the limit as tasks 22 to 31 add tests); making the refund and alert fixtures module-scoped again (an unconfirmed guess that brings back duplicated fixtures).

### Code review

`/code-review` on the branch's changes found no important findings, so nothing was changed.

## Result

- **Code:** `GatewayRefundsSource` in `sources/gateway_refunds.py`, reading one refunds table with the ordinary and alert refunds (decision A1); `EarlyAlertsSource` and `build_alert_event_id` in `sources/early_alerts.py`, two events per alert with `ale_` IDs from the alert's sequence number and the event's slot (decision B1), delivered in the network's four daily batches; `GatewaySource` reads its input table from the subclass, with `payment_columns` renamed `input_columns` (decision C1); both sources in the factory.
- **Found while coding:** late refund files tested on hand-made hourly refunds (decision D); the test Spark session's driver heap set to 2 GB (decision E).
- **Spec:** unchanged. **Plan:** task 21 ticked.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - Refunds:
    - rows over the history: 419 (SRC-V.1 about 100,000 on the spec's window)
    - rows: 418 (expected 418) ok
    - resent duplicates: 1 (expected 0, range 0 to 3) ok
    - late files: 0 (expected 2, range 0 to 7) ok
  - Early alerts:
    - rows over the history: 30 (SRC-V.1 about 6,000 on the spec's window)
    - events: 15 alert_received, 8 alert_refunded, 7 alert_expired
    - rows: 30 (expected 30) ok
- **Tests:** 719 pass in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff and mypy are clean. The rule coverage command finds tests for SRC-4.1, SRC-4.5, SRC-7.1, SRC-7.3, SRC-7.4, SRC-F.1, SRC-F.2, SRC-B.5, SRC-T.1, SRC-C.1, SRC-C.10 and SRC-C.12, and no unknown IDs.
- **`/code-review`:** no important findings.
- **Not yet:** the refund lines of the settlement files (task 22), the chargebacks after expired alerts (task 23), building the refunds table and saving the alerts (task 29), SRC-V.1 and SRC-7.2 on the whole window (task 30).
