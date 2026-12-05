# Task 10: Duplicate trap

**Status:** done · **PR:** [#39](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/39) · [Plan](../plan.md)

## Why this task is needed

Real source systems sometimes send the same event twice: a gateway retries a delivery it thinks failed, a network resends a batch. The copy has the **same ID** and the same values, and it arrives in a **later file**. If the pipeline doesn't deduplicate on each source's ID, every count and amount that includes that event is counted twice.

The spec puts this defect in the data on purpose (SRC-T.1), so silver's deduplication has something to catch:

| Source | Share of events sent twice |
| --- | --- |
| Gateway authorizations, captures, voids, refunds (1–4) | 0.1% |
| Dispute notifications (6) | 0.5% |

The plan's pipeline for each source is: select columns → assign arrival (task 9) → **apply traps** → write (task 8). This task builds the trap step: the `DataQualityTrap` interface and its first trap, `DuplicateResend`. Other traps are added with their source (task 22 for settlement adjustments).

## Worked example

Gateway authorizations, after task 9 gave each row its `arrival_ts`. `resend_share = 0.001`:

| authorization_id | event_ts | arrival_ts | Sent twice? |
| --- | --- | --- | --- |
| auth_A | 2026-08-14 15:32:07 | 2026-08-14 16:05 | no |
| auth_B | 2026-08-14 15:40:00 | 2026-08-14 16:05 | yes, resent 7 hours after it arrived |

The trap adds one row: an exact copy of auth_B, every column unchanged (`event_ts` stays 15:40:00), except `arrival_ts`.

When does the copy arrive? The source resends it 7 hours after the original arrived, at 23:05. The resend then travels like any event the source sends at 23:05. The gateway puts it in the hourly file covering 23:00–24:00, which arrives at 00:05 the next day. The arrival policy of task 9 already knows this, so the trap asks it:

| authorization_id | event_ts | arrival_ts |
| --- | --- | --- |
| auth_A | 2026-08-14 15:32:07 | 2026-08-14 16:05 |
| auth_B | 2026-08-14 15:40:00 | 2026-08-14 16:05 |
| auth_B | 2026-08-14 15:40:00 | **2026-08-15 00:05** |

For dispute notifications it works the same way. A notice that arrived in Friday's 20:00 batch and is resent 3 hours later (23:00) goes into the next batch, Monday 14:00. Its `received_ts` still says Friday 20:00, the time of the first delivery.

Which events are sent twice, and how many hours later, are drawn with `RandomValueGenerator` (task 5), keyed on the event's ID. The same events are copied on every run, and each source copies its own events.

## What will be built

`src/corvella/generator/data_traps.py`:

- **`DataQualityTrap`**: the interface (Strategy, as the plan says). One method, `apply(table)`, takes a source's rows with their `arrival_ts` and returns them with the defect added. Task 11's `SourceGenerator` runs the source's traps in order.
- **`DuplicateResend`**: adds a later copy of a share of the events.

```python
policy = HourlyFiles(scenario, calendar, "gateway_authorizations", "event_ts", 0.005)
duplicates = DuplicateResend(
    scenario,
    source_name="gateway_authorizations",
    id_column="authorization_id",
    resend_share=0.001,
    arrival_policy=policy,
)
with_arrival = policy.assign_arrival(authorizations)
with_duplicates = duplicates.apply(with_arrival)  # 0.1% of rows twice
```

**`DuplicateResend.apply(table)`** returns every row of `table`, plus one copy of `resend_share` of them. A copy is identical to its event except `arrival_ts`, which is the arrival of the file the source would use for an event sent 1 to 24 whole hours after the original arrived. A copy that would arrive after `end_date` is dropped, as every arrival is (SRC-C.1).

### Changes to task 9's code

The trap reuses the arrival policy's schedule rather than repeating it:

- **`ArrivalPolicy.get_file_time(timestamp)`**, new and public: the arrival time of the file that holds an event at that time, on time. It is the existing `_get_on_time_arrival` step, made public. For `NetworkBatchFiles` it gives the same result as `get_batch_time`.
- **`ArrivalPolicy.time_column_type`** becomes public (it was `_time_column_type`), so the trap can check that the policy reads a timestamp. The settlement and merchant policies read a date, and SRC-T.1 doesn't apply to them.
- **`keep_arrivals_in_window(table, scenario)`**, a module function: drops rows arriving after `end_date`. It's the last step of `assign_arrival`, moved out so the trap uses it too.
- The `late_share` check becomes `check_share(value, setting_name)` in `core/checks.py`, used by `LateFilePolicy` and `DuplicateResend`. The messages stay the same.

### Checks

Mistakes in the call raise an error before Spark reads any data:

| Mistake | Error |
| --- | --- |
| `resend_share` is not a number from 0 to 1. | `TypeError: resend_share must be a number, got '0.5'` / `ValueError: resend_share must be from 0 to 1, got 1.5` |
| `source_name` is not lowercase letters, digits and `_`. | `ValueError: source_name must be lowercase letters, digits and _, got 'Gateway Auth'` |
| The arrival policy reads a date, such as `BusinessDayFiles`. | `TypeError: DuplicateResend needs an arrival policy that reads a timestamp, got BusinessDayFiles` |
| The arrival policy is `WorkingHourFiles`: it stops the job for a time outside working hours, and a resend often falls there. | `TypeError: DuplicateResend can't use WorkingHourFiles: a resend outside working hours has no file` |
| The table has no ID column or no `arrival_ts`, or they have the wrong type (IDs are strings). | `KeyError: the table has no authorization_id column; its columns are [...]` / `TypeError: arrival_ts must be a timestamp, got date` |

A row with a null ID stops the job: the random draws already refuse a null key (`key column authorization_id is null for salt 'gateway_authorizations_duplicate'`). So does a copied event with a null `arrival_ts` (`arrival_ts is null for a row of gateway_authorizations`), which would otherwise be dropped without a word. A Spark session not in UTC raises `ValueError`, as in the arrival policies.

## How it will be built

- The draws: `draw_uniform(id_column, f"{source_name}_duplicate") < resend_share` picks the events; `draw_integer(id_column, f"{source_name}_duplicate_hours", 1, 24)` picks the hours.
- The copies are the picked rows with a new `arrival_ts`; `unionByName` adds them to the table.
- A copy always lands in a **later file** than its original. The resend time is at least an hour after the original's arrival, and every file holding an event arrives after the event. So the original and its copy are never in the same file, and the writer's check that the order columns identify each row of a file still holds.

**Reuses:**

- `RandomValueGenerator` (task 5): `draw_uniform`, `draw_integer`.
- `ArrivalPolicy` (task 9): `get_file_time`, `time_column_type` and `keep_arrivals_in_window`, as above.
- `ARRIVAL_COLUMN` from `writers.py`.
- `core/checks.py`: `check_column_type`, `check_lowercase_name`, and the new `check_share`.

**Not in this task:**

- Which sources use the trap, with which ID column and share: tasks 17, 18, 21 and 26.
- Running the traps in order inside `SourceGenerator`: task 11.
- Silver's deduplication: the silver models' component.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-T.1 Duplicate events | A copy with the same ID and values, in a later file, at the share given | The shares each source passes: tasks 17, 18, 21, 26; caught by silver |
| SRC-C.1 History window | Copies arriving after `end_date` are dropped | — |
| SRC-C.4 Reproducibility | The same rows give the same copies, however the table is partitioned | — |

## Tests

`tests/generator/test_data_traps.py`, with `TestDuplicateResend`. Tables of events are built with exact times, given their arrival by a real policy, then passed to the trap.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_apply_share_of_copies_is_close_to_resend_share` | 100,000 gateway events, `resend_share = 0.001`: between 70 and 130 copies; 20,000 notifications at `0.005`: between 70 and 130 | SRC-T.1 |
| `test_apply_copy_is_identical_except_arrival` | `resend_share = 1`: each copy has the same values in every column but `arrival_ts` | SRC-T.1 |
| `test_apply_copy_lands_in_later_hourly_file` | `resend_share = 1`: each copy arrives 2 to 25 hours after its original, at 5 minutes past an hour | SRC-T.1 |
| `test_apply_copy_lands_in_later_batch` | Notifications, `resend_share = 1`: each copy arrives later, at a batch hour on a business day | SRC-T.1, SRC-F.1 |
| `test_apply_copy_of_friday_last_batch_lands_on_monday` | Notifications in Friday's 20:00 batch: resent 1 to 24 hours later, every copy arrives Monday 14:00 | SRC-T.1, SRC-F.1 |
| `test_apply_keeps_every_original_row` | The originals are all still there, unchanged | SRC-T.1 |
| `test_apply_zero_share_adds_no_copy` | `resend_share = 0` | SRC-T.1 |
| `test_apply_drops_copies_arriving_after_end_date` | An event arriving 23:05 on `end_date`: its copy is dropped, the original kept | SRC-C.1 |
| `test_apply_same_rows_same_copies_whatever_the_partitioning` | 10,000 events in 1 and 8 partitions | SRC-C.4 |
| `test_apply_sources_copy_different_events` | The same events with two source names | SRC-T.1 |
| `test_init_invalid_settings_raise_error` | `resend_share` of -0.1, 1.5, NaN, `"0.5"`, `True`; `source_name` `"Gateway Auth"`; a `BusinessDayFiles` policy | — |
| `test_apply_invalid_table_raises_error` | No ID column; no `arrival_ts`; an ID that is not a string; an `arrival_ts` that is a date | — |
| `test_apply_null_id_stops_the_job` | A null `authorization_id` | — |
| `test_apply_null_arrival_of_a_copied_event_stops_the_job` | A null `arrival_ts` with `resend_share = 1` | — |
| `test_apply_session_time_zone_not_utc_raises_error` | Session in `America/Sao_Paulo` | — |

`tests/generator/test_arrival_policy.py` gets a test of `get_file_time` for an hourly and a batch policy. `tests/generator/core/test_checks.py` gets `TestCheckShare`, with the cases that `late_share` had (moved from the arrival policy tests; one `late_share` case stays there, to show the policy runs the check).

## Decisions to make

**A. When the copy arrives.** The spec only says "in a later file".

- **A1 (recommended):** the source resends it 1 to 24 whole hours after the original arrived, and the copy travels on the source's own schedule (`get_file_time`). It's realistic (a retry within a day), the same rule works for hourly files and network batches, and it's always a later file. The spec's SRC-T.1 gets these words: "resent 1 to 24 hours after the original arrived, in the source's next file after that".
- A2: always the very next file (the next hour, the next batch). Simpler, but every copy sits right next to its original.

**B. The copy keeps every column, including its time columns** (`event_ts`, `received_ts`) (recommended). It's the same event sent again, so only the file differs. For notifications, that means a copy's `received_ts` is not its own batch time. That's the defect silver must handle: it keeps the first delivery.

**C. Copies arriving after `end_date` are dropped** (recommended), like any arrival (task 9's decision 3).

## Decisions made

1. **A1:** a copy is resent 1 to 24 whole hours after the original arrived, and goes into the file the source's arrival policy gives that time. SRC-T.1 in the spec now says so.
2. **B:** the copy keeps every column, its time columns included; only `arrival_ts` differs.
3. **C:** copies arriving after `end_date` are dropped.
4. The module is named `data_traps.py` (not `traps.py`), and its tests `test_data_traps.py`. The plan's code layout and task line say so.
5. Two checks added while coding, both reusing what exists: the session must be in UTC (`check_utc_session`), and a copied event's null `arrival_ts` stops the job.
6. From the code review: the trap refuses `WorkingHourFiles`; `keep_arrivals_in_window` checks that `arrival_ts` is a timestamp column; the docstring of `apply` says only copied events are checked for a null `arrival_ts` (the writer checks every row).

## Result

- 26 pytest tests in `test_data_traps.py` pass locally and in CI (356 in the suite), with 100% line coverage of `data_traps.py`, `arrival_policy.py`, `core/checks.py` and `src/`. They name SRC-T.1, SRC-F.1, SRC-C.1 and SRC-C.4; the rule coverage command lists no unknown ID.
- The rate test checks the spec's shares: 0.1% of gateway events and 0.5% of notifications are sent twice (100 copies expected, 70 to 130 accepted). Other tests check that a copy keeps every column but `arrival_ts`, lands in a later file 1 to 24 hours after its original, and is dropped after `end_date`.
- `arrival_policy.py` exposes `get_file_time` and `time_column_type`, and shares `keep_arrivals_in_window` with the trap. `core/checks.py` gained `check_share` (moved from the arrival policy), with its tests.
- Ruff, ruff format and mypy pass. No dbt changes, so CI only validated the bundle.
