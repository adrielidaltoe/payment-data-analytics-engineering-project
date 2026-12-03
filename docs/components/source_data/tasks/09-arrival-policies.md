# Task 9: Arrival policies

**Status:** done · **PR:** [#38](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/38) · [Plan](../plan.md)

## Why this task is needed

The file writers (task 8) put each row in the file named after its `arrival_ts` column, but nothing sets that column yet. Each source system sends its files on its own schedule (SRC-F.1):

| Schedule | Sources | When a file arrives |
| --- | --- | --- |
| Hourly | Gateway authorizations, captures, voids, refunds (1–4) | 5 minutes after the hour it covers |
| Hourly, in working hours | Case actions (8) | 5 minutes after the hour it covers, for hours 8:00–20:00 US Eastern |
| Business day | Settlement files (5) | 10:00 UTC on the settlement date |
| Network batches | Dispute notifications (6): 14, 16, 18, 20 UTC on business days. Early alerts (7): 02, 08, 14, 20 UTC every day | At the batch time |
| Next day | Merchants (9) at 05:00 UTC, merchant balances (10) at 06:00 UTC | The morning after the day it covers |

Some files are also **late** (SRC-B.5, SRC-T.4), so the pipeline has late data to handle:

- 0.5% of the hourly files of each gateway source arrive 1 to 48 hours late.
- 2% of settlement files arrive one business day late.
- 1% of case action files arrive the next morning.

And nothing arrives after `end_date`, the simulated "today" (SRC-C.1).

This task builds one class per schedule. Each source (tasks 14 to 28) picks one, so the source only says which column holds its event time and how many files are late.

## Worked example

Gateway authorizations, with `late_share = 0.005`. Each row's file is set by its `event_ts`:

| authorization_id | event_ts | Covering hour | On time, arrives | Late? | arrival_ts |
| --- | --- | --- | --- | --- | --- |
| auth_A | 2026-08-14 15:32:07 | 15:00–16:00 | 16:05 | no | 2026-08-14 16:05:00 |
| auth_B | 2026-08-14 15:59:59 | 15:00–16:00 | 16:05 | no | 2026-08-14 16:05:00 |
| auth_C | 2026-08-14 09:10:00 | 09:00–10:00 | 10:05 | yes, 30 hours | 2026-08-15 16:05:00 |

**Lateness is decided once per file, not for each row.** The generator draws whether the 09:00–10:00 file is late; if it is, every row in it arrives 30 hours late, and if it isn't, none do. The transaction itself keeps its real time: auth_C's `event_ts` stays 09:10; only its delivery is late. The draw uses the same hashing as task 5 (`RandomValueGenerator`), keyed on the on-time arrival (`2026-08-14 10:05`) with a salt naming the source (`gateway_authorizations_late_file`). So the same hour is late on every run, and each source has its own late hours.

auth_C arrives at 16:05 on Aug 15, so the writer puts it in `arrival_date=2026-08-15/gateway_authorizations_20260815T16.json`, together with the on-time rows of 15:00–16:00 on Aug 15 (see decision A below).

Settlement, with a late file: the file of Friday 2026-08-14 should arrive at 10:00 UTC that day. If it is drawn as late, it arrives at 10:00 UTC on the next business day, Monday 2026-08-17.

## What will be built

`src/corvella/generator/arrival_policy.py`:

- **`ArrivalPolicy`**: the abstract base, with the shared steps (Template Method). Its one public method is `assign_arrival`.
- **`LateFilePolicy`**: an abstract base between them for the three schedules with late files. It holds `late_share` and draws which files are late; each subclass only says when a late file arrives.
- One subclass per schedule (Strategy: a source is given one of them, as the plan says):

| Class | Reads | On-time arrival | Late files |
| --- | --- | --- | --- |
| `HourlyFiles` | A timestamp, such as `event_ts` | The start of its hour + 1 h 05 min | `late_share` of the files, 1 to 48 hours late (whole hours, each equally likely) |
| `WorkingHourFiles` | A timestamp, such as `action_ts` | The same, for hours that start from 8:00 to 19:00 US Eastern on business days | `late_share` of the files arrive with the next business day's first file: 9:05 US Eastern |
| `BusinessDayFiles` | A date, such as `settlement_date` | That date at `arrival_hour` UTC (10 for settlement) | `late_share` of the files arrive one business day later, at the same hour |
| `NetworkBatchFiles` | A timestamp, such as `received_ts` | The first batch time at or after it (`batch_hours`, and whether batches run only on business days) | None |
| `NextDayFiles` | A date, such as `balance_date` | The next day at `arrival_hour` UTC (5 for merchants, 6 for balances) | None |

The delays of late files (1–48 hours, one business day, next morning) are the spec's values, kept as constants in the module; the share of late files is passed in by each source, because it differs between sources.

Every policy is given the run's `scenario` (its seed and `end_date`), a `BusinessCalendar` (task 7) for the US Eastern days and hours, the source's name and its time column:

```python
policy = HourlyFiles(
    scenario,
    calendar,
    source_name="gateway_authorizations",
    time_column="event_ts",
    late_share=0.005,
)
with_arrival = policy.assign_arrival(authorizations)  # adds arrival_ts
writer.write(with_arrival, source_folder=..., file_prefix=..., order_columns=[...])
```

**What it reads.** A Spark table of the source's rows, such as the authorizations from the `generator_` tables; no files exist yet. The policy runs before the writer: it gives each row its `arrival_ts`, and the writer then groups the rows into files by that time. It doesn't need to see a whole day of files to pick the late ones: whether a file is late is computed from its on-time arrival time alone (with the seed and the source's salt), so each row works it out independently, and every row of the same hour gets the same answer. The rows can be given a month or the whole history at a time; the result is the same.

**`assign_arrival(table)`** returns the table with an `arrival_ts` column (UTC timestamp, whole seconds) and without the rows that would arrive after `end_date` (after `end_date` 23:59:59 UTC). Those events happened, but their files have not arrived by the simulated "today"; the replay never releases them. An empty table returns an empty table.

**`NetworkBatchFiles.get_batch_time(timestamp)`** is also public: the business rules of tasks 20 and 23 use it to set `alert_ts` and `received_ts` to the batch time (SRC-6, SRC-7 say these columns hold the batch time). The source then reads that column, so each row's file is its own batch.

### Checks

Mistakes in the call raise an error before Spark reads any data:

| Mistake | Error |
| --- | --- |
| The Spark session's time zone is not UTC. | `ValueError: the Spark session time zone must be UTC, got 'America/Sao_Paulo'` |
| The time column is not in the table, or has the wrong type. | `KeyError: the table has no event_ts column; its columns are [...]` / `TypeError: event_ts must be a timestamp, got date` |
| The table already has an `arrival_ts` column, or the policy's temporary `arrival_policy_on_time_ts` column. | `ValueError: the table already has an arrival_ts column` |
| `late_share` is not a number from 0 to 1. | `TypeError: late_share must be a number, got '0.5'` / `ValueError: late_share must be from 0 to 1, got 1.5` |
| `arrival_hour` is not a whole number from 0 to 23. | `TypeError: arrival_hour must hold whole numbers, got 1.5` / `ValueError: arrival_hour must be from 0 to 23, got 24` |
| `batch_hours` is empty, has an hour outside 0–23, or repeats an hour. | `ValueError: batch_hours must be distinct hours from 0 to 23, got [14, 14]` / `ValueError: batch_hours must be from 0 to 23, got 24` |
| Business-day batches at an hour before 05:00 UTC, whose US Eastern date is the day before. | `ValueError: with is_business_days_only, batch_hours must be from 5 to 23, so each batch is on its US Eastern date, got [2, 14]` |
| `source_name` is empty or not lowercase letters, digits and `_`. | `ValueError: source_name must be lowercase letters, digits and _, got 'Gateway Auth'` |

Some mistakes can only be seen in the rows. The job then stops, naming the value:

| Mistake | Message |
| --- | --- |
| A null time or date: the row has no file. | `event_ts is null for a row of gateway_authorizations` |
| `WorkingHourFiles`: an action outside 8:00–20:00 US Eastern on a business day. No file covers it. | `action_ts 2026-08-15 16:00:00 is outside working hours (8:00 to 20:00 US Eastern on business days) for case_actions` |
| `BusinessDayFiles`: a date on a weekend. | `settlement_date 2026-08-15 is not a business day for settlement_files` |

## How it will be built

- **Template Method:** `assign_arrival` runs the steps in a fixed order: check the inputs → compute the on-time arrival (each subclass) → delay late files (a step that does nothing unless the subclass has late files) → drop rows arriving after `end_date`.
- **`WorkingHourFiles` extends `HourlyFiles`:** the on-time arrival is the same, with the working-hours check added; only the late arrival differs.
- **Late files are drawn per file:** the key of the draw is the on-time arrival time, so all rows of one file get the same answer. `draw_uniform(...) < late_share` picks the late files; `draw_integer(..., 1, 48)` picks the hours of delay.
- **US Eastern times** (working hours, 9:05 next morning, business days) use `BusinessCalendar` (task 7), so daylight saving is handled there.

**Reuses:**

- `BusinessCalendar` (task 7): `is_business_day`, `add_business_days`, `roll_to_business_day`, `is_in_working_hours`, `get_eastern_date`, `build_utc_timestamp`.
- `check_utc_session` (`core/checks.py`), run at each `assign_arrival`, as the writers do.
- `RandomValueGenerator` (task 5): `draw_uniform` and `draw_integer`.
- `ARRIVAL_COLUMN` from `writers.py`, so both use the same column name.
- The check "this column is in the table and has this type" exists inside the writers (`_check_columns`, for `arrival_ts`). It moves to `core/checks.py` as `check_column_type(table, column_name, expected_type)`, used by both; the writers' messages stay the same.
- The `source_name` check uses the same pattern as the writers' `file_prefix` check; that check moves to `core/checks.py` too.

**Not in this task:**

- Which column and which share each source uses: tasks 14 to 28.
- Setting `received_ts` and `alert_ts` to the batch time: tasks 20 and 23 (with `get_batch_time`).
- Backdated merchant changes (SRC-9.8): the merchant timeline, task 13, which sets the extract date that `NextDayFiles` reads.
- Duplicate resends (SRC-T.1): task 10.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-F.1 Delivery schedule | The arrival time of each of the five schedules | Each source's schedule and column: tasks 14 to 28 |
| SRC-B.5 Late arrivals | Late hourly gateway files (1–48 hours), late settlement files (one business day), case action files the next morning, at the share given | The shares each source passes: tasks 17, 18, 21, 22, 27; disputes and backdated changes: tasks 13, 23 |
| SRC-T.4 Late settlement file | The one-business-day delay of a share of the files | 2% of the settlement files: task 22 |
| SRC-C.1 History window | Nothing arrives after `end_date` | Acceptance check: task 30 |
| SRC-C.6 Business days | Settlement and notification files only on business days; late case files move to the next business day | — |
| SRC-C.4 Reproducibility | The same rows get the same arrival times, however the table is partitioned | Two full runs: task 30 |

## Tests

`tests/generator/test_arrival_policy.py`, one class per policy plus `TestArrivalPolicy` (the shared steps, run with each policy). Tests build small tables with exact times and check the `arrival_ts` of each row.

| Test | Cases | Rules |
| --- | --- | --- |
| `TestHourlyFiles.test_assign_arrival_on_time_is_five_minutes_after_the_hour` | 15:32:07 and 15:59:59 → 16:05; 16:00:00 → 17:05; 23:30 → 00:05 the next day | SRC-F.1 |
| `TestHourlyFiles.test_assign_arrival_late_share_of_files_is_close_to_late_share` | 20,000 hours with one row each, `late_share = 0.005`: between 0.3% and 0.7% late, each delay from 1 to 48 hours | SRC-B.5 |
| `TestHourlyFiles.test_assign_arrival_rows_of_one_file_are_late_together` | Many rows per hour, `late_share = 0.5`: each hour's rows share one arrival time | SRC-B.5 |
| `TestHourlyFiles.test_assign_arrival_sources_have_different_late_files` | The same hours with two source names: different late hours | SRC-B.5 |
| `TestHourlyFiles.test_assign_arrival_zero_late_share_gives_no_late_file` | `late_share = 0` | SRC-B.5 |
| `TestWorkingHourFiles.test_assign_arrival_in_working_hours` | 8:00, 13:40 and 19:59:59 US Eastern, in summer and winter time | SRC-F.1 |
| `TestWorkingHourFiles.test_assign_arrival_late_file_arrives_next_business_morning` | `late_share = 1`: Tuesday → Wednesday 9:05 Eastern; Friday → Monday 9:05 Eastern | SRC-B.5, SRC-C.6 |
| `TestWorkingHourFiles.test_assign_arrival_late_share_of_files_is_close_to_late_share` | 3,000 working hours, `late_share = 0.01`: between 0.5% and 1.5% late | SRC-B.5 |
| `TestWorkingHourFiles.test_assign_arrival_outside_working_hours_stops_the_job` | 7:59:59 and 20:00 Eastern on a weekday; noon on a Saturday | — |
| `TestBusinessDayFiles.test_assign_arrival_on_time_at_arrival_hour` | A Monday and a Friday → 10:00 UTC that day | SRC-F.1 |
| `TestBusinessDayFiles.test_assign_arrival_late_file_arrives_next_business_day` | `late_share = 1`: Thursday → Friday; Friday → Monday | SRC-T.4, SRC-B.5, SRC-C.6 |
| `TestBusinessDayFiles.test_assign_arrival_late_share_of_files_is_close_to_late_share` | 5,000 business days, `late_share = 0.02`: between 1.4% and 2.6% late | SRC-T.4, SRC-B.5 |
| `TestBusinessDayFiles.test_assign_arrival_weekend_date_stops_the_job` | A Saturday | — |
| `TestNetworkBatchFiles.test_get_batch_time_is_next_batch_at_or_after` | Notifications: 13:59 → 14:00; 14:00 → 14:00; 20:01 Thursday → Friday 14:00; Friday 21:00 → Monday 14:00. Alerts: 20:01 Saturday → Sunday 02:00 | SRC-F.1, SRC-C.6 |
| `TestNetworkBatchFiles.test_get_batch_time_null_gives_null` | A null time, with and without business days | — |
| `TestNetworkBatchFiles.test_get_batch_time_date_after_2038_does_not_overflow` | 2040-01-03 13:00 → 14:00 | SRC-F.1 |
| `TestNetworkBatchFiles.test_get_batch_time_batch_hours_in_any_order` | Alert hours given as `[20, 2, 14, 8]`: 03:00 → 08:00 | SRC-F.1 |
| `TestNetworkBatchFiles.test_assign_arrival_batch_time_column_keeps_its_time` | `received_ts` already at 16:00 → arrives 16:00 | SRC-F.1 |
| `TestNextDayFiles.test_assign_arrival_next_day_at_arrival_hour` | 2026-08-14 → 2026-08-15 05:00; 2026-10-31 → dropped (after `end_date`) | SRC-F.1, SRC-C.1 |
| `TestArrivalPolicy.test_assign_arrival_drops_rows_arriving_after_end_date` | With each policy: a row arriving 23:05 on `end_date` kept, one arriving 00:05 the next day dropped; a late file pushed past `end_date` dropped | SRC-C.1 |
| `TestArrivalPolicy.test_assign_arrival_same_rows_same_arrival_whatever_the_partitioning` | 1,000 rows in 1 and 8 partitions | SRC-C.4 |
| `TestArrivalPolicy.test_assign_arrival_empty_table_returns_empty_table` | No rows | — |
| `TestArrivalPolicy.test_assign_arrival_invalid_table_raises_error` | Missing time column; a date where a timestamp is expected and the reverse; an existing `arrival_ts` or temporary on-time column | — |
| `TestArrivalPolicy.test_assign_arrival_null_time_stops_the_job` | A null `event_ts`; a null `settlement_date` | — |
| `TestArrivalPolicy.test_assign_arrival_session_time_zone_not_utc_raises_error` | `America/Sao_Paulo` (set back to UTC after the test) | — |
| `TestArrivalPolicy.test_init_invalid_settings_raise_error` | `late_share` of -0.1, 1.5, NaN, `"0.5"` and `True`; `arrival_hour` of 24, -1 and 1.5; `batch_hours` of `[]`, `[24]`, `[14, 14]`, `"14"`, `{14}`, `[14.5]`, and `[2, 14]` on business days; `source_name` of `""` and `"Gateway Auth"` | — |

`tests/generator/core/test_checks.py` gets `TestCheckColumnType` (a valid call, a missing column, a wrong type, a type with parameters such as `ArrayType`) and `TestCheckLowercaseName` (valid names; `None`, `""`, capitals and spaces, a hyphen).

Each error test checks the exception type and that the message names the wrong value.

## Decisions made

1. **A late file is merged into the file of the hour it arrives in.** File names only carry the arrival hour (SRC-F.2), so a file covering 09:00–10:00 that arrives 30 hours late has the same name as the on-time file of 15:00–16:00 the next day; their rows go into one file. For the pipeline it looks the same as a separate late file: rows whose event time is well before their arrival. A separate `_late` file name was rejected: SRC-F.2 and the replay would need a second name form. The same applies to settlement (a late Friday file arrives with Monday's; the rows keep the acquirer's own `file_name`, task 22) and case actions (with the next morning's first file).
2. **`BusinessDayFiles` builds the late settlement file** (SRC-T.4, the same as SRC-B.5's 2% late settlement files). Task 22 only passes `late_share = 0.02`; the plan's line for task 22 says so.
3. **Rows arriving after `end_date` are dropped in `assign_arrival`,** the last step of every policy, so no source can forget it, rather than in the orchestrator.
4. **A case action outside working hours stops the job,** rather than being moved to the next 9:05 file. `system` actions follow a notification (which arrives by 20:00 UTC, so by 16:00 US Eastern) within an hour (SRC-8.3), and the other actions are in working hours (SRC-8.10), so an action outside them is a bug in the business rules. SRC-8.10 said "`system` actions happen at any time", so after the code review its wording changed (approved): `system` actions follow the chargeback notice within an hour, so they also fall within working hours.
5. **The module is `arrival_policy.py`** and its tests `test_arrival_policy.py`, named after the `ArrivalPolicy` classes.
6. **Changes after the code review:** `get_batch_time` returns null for a null time also with business days (the calendar stopped the job before); business-day batches must be at 05:00 UTC or later, so the UTC date is the US Eastern business day; `assign_arrival` refuses a table that already has its temporary on-time column; `check_column_type` names types such as `ArrayType` without building one; seconds since 1970 are computed as 64-bit numbers, here and in the calendar's `build_utc_timestamp`, so dates from 2038 don't overflow; tests for the checks that had none (`late_share=True`, `batch_hours` as text, a set or a fraction); docstrings now say the draws are keyed on the temporary on-time column.

## Result

- 61 pytest tests in `test_arrival_policy.py` pass locally and in CI (319 in the suite), with 100% line coverage of `arrival_policy.py` and of `src/`. They name SRC-F.1, SRC-B.5, SRC-T.4, SRC-C.1, SRC-C.4 and SRC-C.6; the rule coverage command lists no unknown ID.
- The late-file share tests check the spec's rates on thousands of files: 0.5% of hourly files, 1% of case action files and 2% of settlement files, each within a band around the target.
- `core/checks.py` gained `check_column_type` and `check_lowercase_name`, with their tests; the writers use them, with unchanged messages.
- Ruff, ruff format and mypy pass. No dbt changes, so CI only validated the bundle.
