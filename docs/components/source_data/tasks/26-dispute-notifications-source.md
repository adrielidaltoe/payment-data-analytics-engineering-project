# Task 26: Dispute notifications source (Source 6)

**Status:** done · [Plan](../plan.md) · [PR #59](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/59)

## Why this task is needed

Tasks 23 to 25 decided which sales are disputed and what happens in each round, but all of it sits in two hidden tables: `disputes` and `dispute_rounds`. The card networks' notices are how Corvella learns about a dispute, and they are the pipeline's main dispute source. Without them:

- bronze and silver have no dispute events to ingest, so there is no dispute rate (M1), no win rate (M10) and no status history;
- the rounds of tasks 24 and 25 never reach a file: no `dispute_won` or `dispute_lost`, no `pre_arbitration_opened`, no `arbitration_opened` (SRC-6.11, SRC-6.12);
- the two traps on disputes, resent notices (SRC-T.1) and references that match no sale (SRC-T.2), have nothing to show up in.

This task writes the `dispute_notifications` files: one row per notice, from the rounds and their disputes.

## The rules, from the spec

- **SRC-6.1 Columns:** `notification_id`, `dispute_id`, `acquirer_reference`, `network`, `notification_type`, `reason_code` (on `*_opened` only), `amount`, `respond_by` (on `*_opened` only), `received_ts`, `cardholder_name` and `cardholder_email` (on `chargeback_opened` only). The `amount` is the round's amount on `*_opened`, the amount the merchant holds after a won round on `dispute_won`, and 0 on `dispute_lost`.
- **SRC-6.2:** no notice when a dispute is accepted or expires.
- **SRC-6.5:** notices only arrive on business days.
- **SRC-F.1:** one file per network batch, at 14:00, 16:00, 18:00 and 20:00 UTC on business days; **SRC-F.2** file names `dispute_notifications_<YYYYMMDD>T<HH>.json`.
- **SRC-T.1:** 0.5% of notices are resent 1 to 24 hours later, in a later file, with the same ID.
- **SRC-T.2:** 0.3% of disputes carry an `acquirer_reference` that matches no settlement line. Task 23 already put that reference in the disputes table, so every notice of such a dispute carries it.
- **SRC-C.9:** names and emails are obviously fake (`Cardholder 004812`, `cardholder_004812@example.com`).
- **SRC-C.12:** notification IDs are `ntf_` plus a 10-character code.

## Worked example

One $640 dispute that goes through all three rounds (the dispute of task 25's example):

| Round (`dispute_rounds`) | Its notices | `amount` | `respond_by` | `received_ts` |
| --- | --- | --- | --- | --- |
| First chargeback, won | `chargeback_opened` | 640.00 | 2026-04-09 | 2026-03-10 16:00 |
| | `dispute_won` | 640.00 (returned) | null | 2026-04-27 18:00 |
| Pre-arbitration, lost | `pre_arbitration_opened` | 640.00 (for information) | 2026-06-14 | 2026-05-15 14:00 |
| | `dispute_lost` | 0.00 | null | 2026-07-10 16:00 |
| Arbitration, won | `arbitration_opened` | 640.00 (for information) | 2026-08-19 | 2026-07-20 20:00 |
| | `dispute_won` | 640.00 (returned) | null | 2026-09-15 14:00 |

All six share the `dispute_id`, `acquirer_reference` and `network`. The three `*_opened` notices carry the reason code; only `chargeback_opened` carries the cardholder's name and email. A dispute the merchant accepted, or that expired, has only its `chargeback_opened`.

## What will be built

### `sources/dispute_notifications.py` (new): `DisputeNotificationsSource`

A `SourceGenerator`, like `EarlyAlertsSource`.

- **`source_name`:** `dispute_notifications`. **`columns`:** the SRC-6.1 columns, in order, with their types (`DISPUTE_NOTIFICATIONS_COLUMNS`). **`order_columns`:** `("notification_id",)`: a resent copy is always in a later file than its notice. **`input_entities`:** `("disputes", "dispute_rounds")`.
- **`_select_source_table`:** joins each round to its dispute, then builds up to two notices per round:

  | Notice | Which rounds | `notification_type` | `received_ts` | `amount` |
  | --- | --- | --- | --- | --- |
  | Opened | every round | `chargeback_opened`, `pre_arbitration_opened` or `arbitration_opened`, from `stage` | `opened_ts` | `round_amount` |
  | Ruling | outcome `won` or `lost` | `dispute_won` or `dispute_lost` | `ruling_ts` | `returned_amount` (the amount when won, 0 when lost) |

  `reason_code` and `respond_by` are set on the opened notices only; `cardholder_name` and `cardholder_email` on `chargeback_opened` only (decision A). Every `opened_ts` and `ruling_ts` is already a batch time (tasks 23 to 25), so each notice arrives at its own `received_ts`.
- **Checks:** the input columns and types (`check_column_types`). The Spark job stops, naming the dispute, if a round has no dispute in `disputes`, or a round's stage or outcome is not a known one, rather than dropping the row.
- **`summarize_source_table(source_table, disputes, dispute_rounds) -> CountReport`:** the "dispute notifications source report" (decision C):

  ```
  dispute notifications source report
  rows over the history: 19,012 (SRC-V.1 about 19,000 on the spec's window)
  notices: 12,480 chargeback_opened, 1,050 pre_arbitration_opened, 25 arbitration_opened, 3,210 dispute_won, 2,150 dispute_lost
  disputes whose reference matches no sale: 37
  rows: 18,915 (expected 18,915) ok
  resent duplicates: 97 (expected 95, range 66 to 124) ok
  ```

  (illustrative numbers). The rows check is exact: the original rows against the notices the arrival policy keeps, so a lost or added notice stops the run. The resent copies are checked against 0.5% of the originals.

Constants: `NOTIFICATION_RESEND_SHARE = 0.005` (SRC-T.1), `SPEC_RUN_VOLUME_ROWS = 19000` (SRC-V.1), the five notification types, and the notice slots (decision B).

Usage:

```python
notifications_source = factory.create("dispute_notifications")
source_table = notifications_source.build_source_table(
    {"disputes": disputes, "dispute_rounds": dispute_rounds}
)
notifications_source.summarize_source_table(
    source_table, disputes, dispute_rounds
).write_to_log(logger)
```

`dispute_rounds` holds every stage's rounds; task 29 saves them as one table.

### `core/identifiers.py` (changed): `IdFactory.build_slotted_id` (decision B)

```python
def build_slotted_id(
    self, prefix: CodedPrefix, parent_sequence_number: Column, slot: Column, slot_count: int
) -> Column:
```

The child's sequence number is its parent's × `slot_count` + its slot, so two children never share an ID. Refund IDs (`build_refund_id`) and alert event IDs (`build_alert_event_id`) already do this, each in its own copy; both call the new method, and give the same IDs. A notice's slot is its round's position × 2, plus 1 for the ruling: `chargeback_opened` 0, its ruling 1, `pre_arbitration_opened` 2, its ruling 3, `arbitration_opened` 4, its ruling 5. The parent is the dispute's sequence number (the payment's), counted from January 2000 (decision E1).

### `sources/factory.py` (changed): `build_dispute_notifications_source`

`NetworkBatchFiles` with `DISPUTE_BATCH_HOURS` (14, 16, 18, 20) on business days only, a `DuplicateResend` of 0.5% keyed on `notification_id`, and `JsonLinesWriter`; registered in `SOURCE_BUILDERS`.

### Checks

| Check | How |
| --- | --- |
| Input columns and types | `check_column_types` on both tables (KeyError, TypeError) |
| Round without its dispute | the Spark job stops, naming the dispute |
| Unknown stage or outcome | the Spark job stops, naming the dispute and the value |
| Every notice kept | the report's exact rows check (ValueError) |
| Notices after `end_date` | dropped by the arrival policy (SRC-C.1) |

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-6.1 Columns | All of it | — |
| SRC-6.2 Accepted and expired disputes | No notice for them | Task 27 (their case actions) |
| SRC-6.5 When | Notices on business days, in the batches | — |
| SRC-6.11, SRC-6.12 Later rounds | Their notices | — |
| SRC-F.1, SRC-F.2 Delivery and file names | Source 6 | — |
| SRC-T.1 Duplicate events | 0.5% of notices | — |
| SRC-T.2 Unmatched references | In the files, on every notice of the dispute | — |
| SRC-C.9 Personal data | The cardholder's name and email | — |
| SRC-C.12 IDs | `ntf_` | — |
| SRC-C.4 Reproducibility | Same tables, same notices | — |

SRC-6.3 (linking a dispute to its sale) is tested by the silver dbt models.

## Tests

### `tests/generator/sources/test_dispute_notifications.py` (new)

On small hand-made disputes and rounds (all stages and outcomes), and on the month's disputes and first rounds for the counts.

| Test | Rules | Checks |
| --- | --- | --- |
| `test_build_source_table_spec_columns_in_order` | SRC-6.1 | the columns, their order and types |
| `test_build_source_table_first_round_notices` | SRC-6.1, SRC-6.2 | won: opened + `dispute_won` with the amount; lost: + `dispute_lost` with 0; merchant accepted, auto-accepted and expired: only `chargeback_opened` |
| `test_build_source_table_later_round_notices` | SRC-6.11, SRC-6.12, SRC-6.1 | the opened types by stage, with the round's amount and `respond_by`; won pre-arbitration amount kept, won arbitration amount returned |
| `test_build_source_table_opened_only_columns` | SRC-6.1 | `reason_code` and `respond_by` only on opened notices |
| `test_build_source_table_cardholder_on_chargeback_opened` | SRC-6.1, SRC-C.9 | name and email on `chargeback_opened` only, in the fake format, the same number in both |
| `test_build_source_table_notification_ids_unique` | SRC-C.12 | `ntf_` IDs, distinct over the month |
| `test_build_source_table_arrives_at_received_time` | SRC-6.5, SRC-F.1 | `arrival_ts` equals `received_ts`, a batch hour on a business day |
| `test_build_source_table_end_date_rows_dropped` | SRC-C.1 | a ruling after `end_date` is not in the table |
| `test_build_source_table_resends_share` | SRC-T.1 | about 0.5% of many notices resent, same ID and values, in a later batch |
| `test_build_source_table_unmatched_reference_on_every_notice` | SRC-T.2 | an unmatched dispute's notices all carry its reported reference |
| `test_build_source_table_same_inputs_same_table` | SRC-C.4 | two builds give the same rows |
| `test_build_source_table_round_without_dispute_raises_error` | SRC-6.1 | the job stops, naming the dispute |
| `test_build_source_table_dispute_before_start_month_raises_error` | SRC-C.12 | a dispute numbered before January 2000 stops the job (added while coding, decision E1) |
| `test_build_source_table_unknown_outcome_raises_error` | SRC-6.1 | the job stops, naming the value |
| `test_build_source_table_unknown_stage_raises_error` | SRC-6.1 | the job stops, naming the value (added while coding) |
| `test_build_source_table_missing_column_raises_error` | SRC-6.1 | KeyError naming the column |
| `test_write_files_writes_batch_json_files` | SRC-F.2, SRC-C.10 | file names at the batch hours; nulls written as `null` |
| `test_write_files_ruling_nulls_written` | SRC-6.1, SRC-C.10 | a ruling's `reason_code`, `respond_by` and cardholder fields written as `null` (added while coding) |
| `test_summarize_source_table_counts` | SRC-6.1, SRC-T.1 | the report's exact lines on a small table |
| `test_summarize_source_table_lost_rows_raises_error` | SRC-6.1 | a dropped notice stops the run, with the counts |

### Changed test files

- `tests/generator/sources/test_factory.py`: `test_create_dispute_notifications_has_network_batches_and_resends`: business-day batches at the four hours, a 0.5% resend keyed on `notification_id`, JSON Lines. `test_default_registry_has_every_source_built` covers the new entry.
- `tests/generator/core/test_identifiers.py`: `TestIdFactory.test_build_slotted_id_slots_give_distinct_ids` (SRC-C.12). The refund and alert event ID tests pass unchanged, which shows the same IDs. Added while coding, for the helper's own checks: `test_build_slotted_id_invalid_slot_count_raises_error` (0 gives a ValueError, 2.0 and `True` a TypeError) and `test_build_slotted_id_slot_out_of_range_stops_job` (6, -1 and null).
- `tests/generator/core/test_columns.py` (new, decision D1): `TestEvaluateOnce.test_evaluate_once_values_match_formula` (same values as the formula, a null included) and `test_evaluate_once_input_written_once_in_plan` (a filter on the formula copies its input once, not once per read). The arrival policy tests pass unchanged, which shows the same batch times.

## Reuses

- `SourceGenerator`, `NetworkBatchFiles`, `DuplicateResend`, `JsonLinesWriter`, as the early alerts and gateway sources use them.
- `DISPUTE_BATCH_HOURS` (task 23), the stage and outcome constants of `dispute_rounds.py` and `later_rounds.py`, `DISPUTE_COLUMN_TYPES` and `DISPUTE_ROUND_COLUMN_TYPES` for the input checks.
- `CountReport`, `build_exact_count_check`, `build_share_count_check`, `check_count_matches`.
- `RandomValueGenerator.draw_integer` for the cardholder's number (decision A1).
- The early alerts source's tests as the model for the new test file.

## Decisions to make

**A. Where the cardholder's number comes from.** The name and email need a number (`Cardholder 004812`), and no table has a cardholder.

- **A1:** a number from 1 to 999,999, drawn keyed on the `dispute_id` (SRC-C.4). No join; two disputes may get the same number, which is harmless for a column mask.
- **A2:** one number per card, from the payment's `card_bin` and `card_last4`, so the same card always has the same cardholder. The disputes table has no card columns, so the source would also read the payments.
- **A3:** the dispute's sequence number, zero-padded. Distinct per dispute, but it exposes the generator's numbering and grows past six digits.

Recommended: A1. Only column masks read these columns (SRC-C.9), and no metric uses the cardholder.

**B. How notification IDs are built.** Like refunds and alert events: the parent's sequence number × slot count + slot.

- **B1:** a shared `IdFactory.build_slotted_id`, used here and by `build_refund_id` and `build_alert_event_id` (same IDs). It follows CLAUDE.md: a helper needed in several modules goes in a shared one.
- **B2:** a third copy, `build_notification_id`, in the notifications module.

Recommended: B1.

**C. What the report checks.**

- **C1:** the original rows, exact; the resent copies, against 0.5%; information lines for SRC-V.1's volume, the notices by type and the unmatched disputes.
- **C2:** C1, plus exact counts per notice type against the rounds (for example `chargeback_opened` against the disputes arriving by `end_date`).

Recommended: C1. The exact rows check already catches a lost or added notice, since the expected rows come from the same rounds; per-type checks would repeat it.

## Spec changes (with the code, if approved)

None expected.

## Decisions made

Approved 2026-12-22:

- **A1:** the cardholder's number is drawn from 1 to 999,999, keyed on the `dispute_id`.
- **B1:** a shared `IdFactory.build_slotted_id`, used by the notifications, `build_refund_id` and `build_alert_event_id`, with the same IDs.
- **C1:** the report checks the original rows exactly and the resent copies against 0.5%, with information lines for the volume, the notices by type and the unmatched disputes.

### Found while coding

Approved 2026-12-22:

- **D1: the network batch time is written with its input once.** The first test run ran out of the 2 GB driver memory on six hand-made disputes: the query plan grew to 51 million characters. Spark copies a column's whole expression wherever a filter reads it, and the filters on `arrival_ts` (the window and the resend trap's) are pushed down through every step. Two things multiplied the copies:
  - The round check sat inside `received_ts`. It is now a filter on the joined rounds (`_build_round_check`), which Spark keeps even in a count, so an invalid round still stops the job before any notice is built. This cut the plan to 4.4 million characters.
  - The network batch time reads its input many times, and the resend trap applies it to a time built with it, so the plan grew with the square of the reads. This is the first source with both network batches and the resend trap; the hourly files of the gateway sources read their input twice. A new shared helper, `core/columns.py`'s `evaluate_once`, writes the input once (`transform(array(value), v -> formula(v))[0]`), and `NetworkBatchFiles.get_batch_time` uses it. The plan fell to 180,000 characters, and the same batch times come out. Options not chosen: a `localCheckpoint()` in the source (uncertain on serverless compute, where the generator will run, and it stores the rows again), or rewriting the batch time with fewer reads (a bigger change, and the square would remain).

Approved 2026-12-23:

- **E1: notice IDs are numbered from January 2000.** The full suite stopped on the month's tables: `sequence_number for prefix 'ntf' must be from 0 to 1125899906842623, got 1458840000002887`. A sequence number is the sale's month number × 10¹⁰ plus its row, about 2.43 × 10¹⁴ for 2026, and an ID's code holds 2⁵⁰ ≈ 1.13 × 10¹⁵ values, so a parent has room for at most 4 slots, not 6. Refunds (3 slots) and alert events (2) fit. The hand-made disputes had sequence numbers 1, 2, 3…, which is why only the month's tests caught it. The parent is now the dispute's sequence number minus January 2000's (`NOTIFICATION_START_SEQUENCE_NUMBER`), which leaves room past the year 3500; a dispute of a sale before 2000 stops the job through the ID check. The hand-made disputes now take real-size sequence numbers (from March 2026). Options not chosen: a start month in `build_slotted_id` for all three callers (it changes refund and alert event IDs, a refactor of its own), or a smaller `ROWS_PER_MONTH` (it changes every coded ID).

## Code review

`/code-review` on the branch's diff (2026-12-23): no important findings. The input-validation tests have no rule-ID docstring, like those of earlier tasks (`test_identifiers.py`, `test_factory.py`); nothing changed.

## Result

- **Code:**
  - `DisputeNotificationsSource` in `sources/dispute_notifications.py`: an opened notice for every round and a `dispute_won` or `dispute_lost` for each won or lost round, none for accepted or expired disputes; reason code and `respond_by` on opened notices, the cardholder's fake name and email on `chargeback_opened` (decision A1); network batches on business days with 0.5% resent; its report (decision C1). Registered in the factory.
  - `IdFactory.build_slotted_id`, used by the notices, refunds and alert events, with the same refund and alert event IDs (decision B1). Notice IDs count from January 2000 (decision E1).
  - `core/columns.py`'s `evaluate_once`, used by `NetworkBatchFiles.get_batch_time`, and the round check as a filter of its own: the plan of six hand-made disputes fell from 51 million to 180,000 characters (decision D1).
- **Spec:** unchanged. **Plan:** `columns.py` in the code layout; task 26 ticked.
- **Report:** the lines on the hand-made disputes are in `test_summarize_source_table_counts` and the PR.
- **Tests:** 870 pass in CI in 8.5 minutes (lint and unit tests, bundle validate and dbt build), with 99% line coverage (the same two lines not covered, in `disputes.py` and `later_rounds.py`). ruff, mypy and sqlfluff are clean; the rule coverage command finds no untested rule of this task and no unknown IDs.
- **`/code-review`:** no important findings (see Code review).
- **Not yet:** the case actions file (task 27); the balances (task 28); saving each stage (task 29); linking a dispute to its sale (SRC-6.3) in the silver dbt models.
