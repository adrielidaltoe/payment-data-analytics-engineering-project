# Task 27: Case actions source (Source 8)

**Status:** done · [Plan](../plan.md) · [PR #60](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/60)

## Why this task is needed

The network's notices (task 26) say when a dispute opens and whether it was won or lost. Everything in between happens in Corvella's own case system: the case opening, the merchant's notification, the evidence arriving and being submitted, or the dispute being accepted. Tasks 24 and 25 already decided when each of these steps happens, but they sit in the hidden `dispute_rounds` table, one timestamp column per step. Without a file:

- accepted and expired disputes can't be told apart in silver. The network sends no notice for them, so the case actions are their only source (SRC-6.2);
- the questions on missed deadlines and slow steps have no data: where expired disputes stall (SRC-8.9, question 3), the expiry rate M6 (SRC-B.4), and the time each step takes;
- the last untested rule of Source 8, SRC-8.2 (the columns), stays untested.

This task writes the `case_actions` files: one row for each step that happened, in hourly files during working hours.

## The rules, from the spec

- **SRC-8.1 Grain:** one row per action. Each dispute has one case, and every round's actions belong to it.
- **SRC-8.2 Columns:** `action_id`, `dispute_id`, `stage`, `action_type`, `action_ts`, `actor`, none of them null. The actor is an analyst (`ops_001` to `ops_012`), `merchant` or `system`.
- **SRC-8.3 to SRC-8.9, SRC-8.11:** the steps and their timing. Tasks 24 and 25 drew these times; this task writes each one as an action with its actor. Their earlier task files list SRC-8.3, SRC-8.8 and SRC-8.11 as "Task 27 (in the files)".
- **SRC-8.10 Working hours:** analyst and merchant actions happen 8:00 to 20:00 US Eastern on business days; `system` actions follow the notice within an hour, so they fall in working hours too.
- **SRC-6.2:** a dispute is accepted when it has a `merchant_accepted` or `auto_accepted` action, and expired when `respond_by` passes without an `evidence_submitted` for that round.
- **SRC-F.1:** one file per working hour (8:00 to 20:00 US Eastern), arriving 5 minutes after the hour it covers; **SRC-F.2** file names `case_actions_<YYYYMMDD>T<HH>.json` (UTC hour).
- **SRC-B.5:** 1% of the case action files arrive the next morning.
- **SRC-C.12:** action IDs are `act_` plus a 10-character code.
- No data trap uses the case actions (SRC-T.1 lists only the gateway and the notifications).

## Worked example

Task 24's three disputes (times in US Eastern for reading, stored in UTC):

| dispute_id | stage | action_type | action_ts | actor |
| --- | --- | --- | --- | --- |
| dsp_K82J1A6T3W | first_chargeback | case_opened | Apr 9 12:41 | system |
| dsp_K82J1A6T3W | first_chargeback | merchant_notified | Apr 10 09:15 | ops_004 |
| dsp_K82J1A6T3W | first_chargeback | evidence_received | Apr 24 15:02 | merchant |
| dsp_K82J1A6T3W | first_chargeback | evidence_submitted | Apr 28 11:30 | ops_004 |
| dsp_5R9C2W7M4Q | first_chargeback | case_opened | Mar 27 10:22 | system |
| dsp_5R9C2W7M4Q | first_chargeback | merchant_notified | Mar 30 14:05 | ops_011 |
| dsp_7T2N8K4P6H | first_chargeback | case_opened | Apr 14 14:37 | system |
| dsp_7T2N8K4P6H | first_chargeback | auto_accepted | Apr 14 14:37 | system |

- The first was fought: four actions. Its ruling comes from the network (task 26), not from the case.
- The second expired with no evidence: notified, then nothing. Silver sees `respond_by` pass without a submission (SRC-6.2).
- The third was under $25: opened and accepted by the system at the same time.
- A pre-arbitration adds `merchant_notified`, then `merchant_accepted` or `evidence_received` and `evidence_submitted`, all with `stage = pre_arbitration` and the same analyst; it has no `case_opened`, since the case is the same (SRC-8.1). An arbitration adds a single `evidence_submitted` (SRC-8.8).

The action at 12:41 is in the 12:00 file, which arrives at 13:05 (`case_actions_20260409T17.json`, as 13:05 EDT is 17:05 UTC).

## What will be built

### `sources/case_actions.py` (new): `CaseActionsSource`

A `SourceGenerator`, like `DisputeNotificationsSource`.

- **`source_name`:** `case_actions`. **`columns`:** the SRC-8.2 columns, in order, with their types (`CASE_ACTIONS_COLUMNS`). **`order_columns`:** `("action_id",)`. **`input_entities`:** `("disputes", "dispute_rounds")`: the disputes give each round's sequence number, for the IDs.
- **`_select_source_table`:** joins each round to its dispute (decision C), then turns each step column that is not null into one action:

  | Step column of `dispute_rounds` | `action_type` | `actor` | Slot (decision A) |
  | --- | --- | --- | --- |
  | `case_opened_ts` | `case_opened` | `system` | 0 |
  | `auto_accepted_ts` | `auto_accepted` | `system` | 1 |
  | `merchant_notified_ts` | `merchant_notified` | the round's `analyst_id` | 2 |
  | `evidence_received_ts` | `evidence_received` | `merchant` | 3 |
  | `evidence_submitted_ts` | `evidence_submitted` | the round's `analyst_id` | 4 |
  | `merchant_accepted_ts` | `merchant_accepted` | `merchant` | 5 |

  `stage` is the round's stage. A step that didn't happen is null in the rounds, so it gives no action: an expired dispute's actions stop where it stalled, and an arbitration has only its submission.
- **Checks:** the input columns and types (`check_column_types`). The Spark job stops, naming the dispute, on a round without its dispute or with an unknown stage (decision C), or an analyst action whose round has no `analyst_id`. An action outside working hours stops the job too: `WorkingHourFiles` has no file for it (SRC-8.10).
- **`summarize_source_table(source_table, disputes, dispute_rounds) -> CountReport`:** the "case actions source report" (decision E):

  ```
  case actions source report
  rows over the history: 41,280 (SRC-V.1 about 40,000 on the spec's window)
  actions: 12,500 case_opened, 1,900 auto_accepted, 10,400 merchant_notified, ...
  rows: 41,280 (expected 41,280) ok
  late files: 62 (expected 63, range 41 to 85) ok
  ```

  (illustrative numbers). The rows check is exact: the rows against the actions the arrival policy keeps, so a lost or added action stops the run. The late files are checked against 1% of the files.

Constants: `CASE_ACTION_LATE_FILE_SHARE = 0.01` (SRC-B.5), `SPEC_RUN_VOLUME_ROWS = 40000` (SRC-V.1), the six action types, the two non-analyst actors, the slots for each stage and step (decision A).

Usage:

```python
actions_source = factory.create("case_actions")
source_table = actions_source.build_source_table(
    {"disputes": disputes, "dispute_rounds": dispute_rounds}
)
actions_source.summarize_source_table(
    source_table, disputes, dispute_rounds
).write_to_log(logger)
```

### Action IDs (decision A and B)

`IdFactory.build_slotted_id` (task 26) with 11 slots per dispute: the first round's six steps take slots 0 to 5, the pre-arbitration's four (notified, evidence received, submitted, accepted) 6 to 9, and the arbitration's submission 10. The parent is the dispute's sequence number counted from January 2000, as for the notices (task 26, decision E1): 11 slots of a 2026 sequence number would pass the 2⁵⁰ codes otherwise.

### `sources/factory.py` (changed): `build_case_actions_source`

`WorkingHourFiles` with `CASE_ACTION_LATE_FILE_SHARE`, no traps, `JsonLinesWriter`; registered in `SOURCE_BUILDERS`.

### Checks

| Check | How |
| --- | --- |
| Input columns and types | `check_column_types` on both tables (KeyError, TypeError) |
| Round without its dispute, unknown stage | the Spark job stops, naming the dispute (and the value) |
| Analyst action without an analyst | the Spark job stops, naming the dispute and the action |
| Action outside working hours | the Spark job stops (`WorkingHourFiles`, SRC-8.10) |
| Every action kept | the report's exact rows check (ValueError) |
| Actions after `end_date` | dropped by the arrival policy (SRC-C.1) |

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-8.1 Grain | All of it | — |
| SRC-8.2 Columns | All of it | — |
| SRC-8.3 Case opened | `case_opened` and `auto_accepted` by `system`, nothing else after `auto_accepted` | — |
| SRC-8.4 to SRC-8.7, SRC-8.9 | Their actions, with their actors (timing tested in task 24) | — |
| SRC-8.8 Arbitration | A single `evidence_submitted` by the analyst | — |
| SRC-8.10 Working hours | The file stops on an action outside them | — |
| SRC-8.11 Pre-arbitration case | Its actions, with the first round's analyst | — |
| SRC-6.2 Accepted and expired disputes | Their actions | — |
| SRC-F.1, SRC-F.2 Delivery and file names | Source 8 | — |
| SRC-B.5 Late arrivals | 1% of case action files the next morning | — |
| SRC-C.12 IDs | `act_` | — |
| SRC-C.4 Reproducibility | Same tables, same actions | — |

After this task, the rule coverage command should list only SRC-6.3 (silver), SRC-10.x and SRC-B.3 (task 28).

## Tests

### `tests/generator/sources/test_case_actions.py` (new)

On hand-made disputes and rounds (every stage and outcome, with real-size sequence numbers as in task 26), and on the month's disputes and first rounds for the IDs and working hours.

| Test | Rules | Checks |
| --- | --- | --- |
| `test_build_source_table_spec_columns_in_order` | SRC-8.2 | the columns, their order and types; no nulls |
| `test_build_source_table_first_round_actions` | SRC-8.1, SRC-8.3 to SRC-8.7, SRC-6.2 | won and lost: four actions; merchant accepted: opened, notified, accepted; auto-accepted: opened and `auto_accepted` at the same time, nothing else |
| `test_build_source_table_expired_actions_stop_at_stall` | SRC-8.9, SRC-6.2 | never notified: only `case_opened`; no evidence: + notified; late evidence: + evidence received, no submission |
| `test_build_source_table_later_round_actions` | SRC-8.8, SRC-8.11, SRC-8.1 | pre-arbitration: no `case_opened`, the stage set, the first round's analyst; arbitration: one `evidence_submitted` |
| `test_build_source_table_actors` | SRC-8.2 | `system`, `merchant` or the round's analyst, by action type |
| `test_build_source_table_action_ids_unique` | SRC-C.12 | `act_` IDs, distinct over the month |
| `test_build_source_table_working_hour_files` | SRC-8.10, SRC-F.1 | on the month: each action in working hours, arriving 5 minutes after its hour, or the next morning when late |
| `test_build_source_table_action_outside_working_hours_raises_error` | SRC-8.10 | the job stops, naming the time |
| `test_build_source_table_end_date_rows_dropped` | SRC-C.1 | an action after `end_date` is not in the table |
| `test_build_source_table_late_files_share` | SRC-B.5 | about 1% of many files late, arriving 9:05 Eastern the next business day |
| `test_build_source_table_same_inputs_same_table` | SRC-C.4 | two builds give the same rows |
| `test_build_source_table_round_without_dispute_raises_error` | SRC-8.1 | the job stops, naming the dispute |
| `test_build_source_table_unknown_stage_raises_error` | SRC-8.2 | the job stops, naming the value |
| `test_build_source_table_step_not_in_stage_raises_error` | SRC-8.1 | a step its stage never has (a pre-arbitration `case_opened`) stops the job, naming it (added while coding) |
| `test_build_source_table_analyst_action_without_analyst_raises_error` | SRC-8.2 | the job stops, naming the dispute and the action |
| `test_build_source_table_missing_column_raises_error` | SRC-8.2 | KeyError naming the column |
| `test_write_files_writes_working_hour_json_files` | SRC-F.2, SRC-C.10 | file names at the UTC hours |
| `test_summarize_source_table_counts` | SRC-8.1, SRC-B.5 | the report's exact lines on the hand-made table |
| `test_summarize_source_table_lost_rows_raises_error` | SRC-8.1 | a dropped action stops the run, with the counts |

### Changed test files

- `tests/generator/sources/test_factory.py`: `test_create_case_actions_has_working_hour_files`: `WorkingHourFiles` with a 1% late share, no traps, JSON Lines. `test_default_registry_has_every_source_built` covers the new entry.
- With decision C1: the notifications tests pass unchanged, which shows the moved round check works the same. New `tests/generator/sources/test_dispute_round_input.py`, `TestJoinRoundsToDisputes`: the columns (round, then dispute), an unknown outcome kept when not checked and stopping the job when checked, and a KeyError when a column the join or check needs is not kept (added while coding).
- With D1: the gateway tests pass unchanged, which shows the same late-file counts. `tests/generator/test_arrival_policy.py`, `TestLateFilePolicy`: `test_count_files_counts_copies_and_late_files` (SRC-B.5), `test_count_files_empty_table_counts_zero`, `test_count_files_invalid_table_raises_error` (a missing column, a wrong ID type).
- `tests/generator/core/test_columns.py`, `TestMapValues.test_map_values_unknown_and_null_keys_give_null`: `map_values` moved from the notifications module, as the case actions use it too (added while coding).

## Reuses

- `SourceGenerator`, `WorkingHourFiles` (built for this source), `JsonLinesWriter`.
- `IdFactory.build_slotted_id` and the January 2000 start (task 26).
- The stage constants of `dispute_rounds.py` and `later_rounds.py`, `DISPUTE_COLUMN_TYPES` and `DISPUTE_ROUND_COLUMN_TYPES` for the input checks.
- The notifications source's round join and check (decision C), its `map_values` helper (moved to `core/columns.py`), and the gateway's late-file count (decision D).
- `CountReport`, `build_exact_count_check`, `build_share_count_check`, `check_count_matches`.
- The notifications tests as the model for the new test file.

## Decisions to make

**A. How action IDs are numbered.**

- **A1:** a fixed slot for each stage and step: 11 slots per dispute (the table above, then 6 to 10 for the later rounds). An action's ID depends only on its own step.
- **A2:** number a dispute's actions 0, 1, 2… by time. Fewer slots (at most 8), but an action's ID depends on the other actions of the case.

Recommended: A1. It works like the notices' slots, and the IDs don't shift if a step is added or removed.

**B. Where the January 2000 start lives.** Task 26 put it in the notifications module (`NOTIFICATION_START_SEQUENCE_NUMBER`); now two sources need it.

- **B1:** move it to `core/identifiers.py` as `CHILD_ID_START_SEQUENCE_NUMBER`, imported by both sources. Same notice IDs.
- **B2:** give `build_slotted_id` a `counted_from` parameter (default 0), and pass the start from both sources.

Recommended: B1. The smallest change, and refunds and alert events keep calling `build_slotted_id` as they do.

January 2000 is not special: any fixed month works if it is no later than the earliest sale (the scenario doesn't limit how early `start_date` is) and leaves room for the slots (about 10,200 months with 11 slots). A fixed month, not the run's own start, keeps a dispute's child IDs the same across runs with different windows, as payment IDs are; moving it would change task 26's notice IDs for nothing.

**C. The round join and check.** Both sources join the rounds to their disputes and stop on a round without its dispute or with an unknown stage; the notifications also check the outcome.

- **C1:** move the join and the check from `dispute_notifications.py` to a shared module, `sources/dispute_round_input.py`, used by both. The outcome check stays an option the notifications turn on. Same notices.
- **C2:** a second copy in the case actions module.

Recommended: C1, as CLAUDE.md asks for a check needed in two modules.

**D. Counting late files for the report.** The gateway sources count them in `GatewaySource._count_source_table`: an ID's file is late when it arrived at another time than its on-time file.

- **D1:** move that count to `LateFilePolicy.count_files(table, id_column)`, used by the gateway sources and the case actions. The policy knows when its files are on time. Same gateway report numbers.
- **D2:** a second copy in the case actions module.

Recommended: D1.

**E. What the report checks.**

- **E1:** the rows, exact; the late files, against 1%; information lines for SRC-V.1's volume and the actions by type.
- **E2:** E1, plus the expired disputes by stall step (SRC-8.9).

Recommended: E1. Task 24's rounds report already checks the stall shares, and the exact rows check catches a lost action.

## Spec changes (with the code, if approved)

None expected.

## Decisions made

Approved 2026-12-23:

- **A1:** a fixed slot for each stage and step, 11 per dispute.
- **B1:** the January 2000 start moves to `core/identifiers.py` as `CHILD_ID_START_SEQUENCE_NUMBER`, used by both sources; the notice IDs stay the same.
- **C1:** the round join and check move to `sources/dispute_round_input.py`, shared by both sources, with the outcome check as an option.
- **D1:** the late-file count moves to `LateFilePolicy.count_files(table, id_column)`, shared by the gateway sources and the case actions.
- **E1:** the report checks the rows exactly and the late files against 1%, with information lines for the volume and the actions by type.

## Code review

`/code-review` on the branch's diff (2026-12-23): no important findings. Nothing changed.

## Result

- **Code:**
  - `CaseActionsSource` in `sources/case_actions.py`: one action for each step that happened, with its actor. Hourly files during working hours, 1% of them late; the job stops on an action outside working hours, a step a stage never has, or an analyst action without an analyst. Its report (decision E1). Registered in the factory.
  - Action IDs with a fixed slot for each stage and step, 11 per dispute (decision A1), counted from `CHILD_ID_START_SEQUENCE_NUMBER` in `core/identifiers.py`, shared with the notices, whose IDs are unchanged (decision B1).
  - `sources/dispute_round_input.py` (the rounds joined to their disputes) and `core/columns.py`'s `map_values`, shared with the notifications (decision C1).
  - `LateFilePolicy.count_files`, shared with the gateway sources, whose reports are unchanged (decision D1).
- **Spec:** unchanged. **Plan:** `columns.py` and `dispute_round_input.py` in the code layout; task 27 ticked.
- **Report:** the lines on the hand-made disputes are in `test_summarize_source_table_counts` and the PR.
- **Tests:** 902 pass in CI in 8.5 minutes (lint and unit tests, bundle validate and dbt build), with 99% line coverage (the same two lines not covered, in `disputes.py` and `later_rounds.py`). ruff, mypy and sqlfluff are clean; the rule coverage command finds every Source 8 rule tested and no unknown IDs.
- **`/code-review`:** no important findings (see Code review).
- **Not yet:** the balances (task 28); saving each stage (task 29); linking a dispute to its sale (SRC-6.3) in the silver dbt models.
