# Task 25: Pre-arbitration and arbitration

**Status:** done · **PR:** [#57](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/57) · [Plan](../plan.md)

## Why this task is needed

Task 24 decided how each dispute's first round ends. A win doesn't always end it, though: the issuer can challenge the win once more (pre-arbitration), and after a lost pre-arbitration the merchant can ask the network to decide (arbitration). Without these later rounds:

- no dispute reopens, so the notifications (task 26) never send `pre_arbitration_opened` or `arbitration_opened`, and the status history only ever has two steps (SRC-B.6, "a second round can reopen it");
- the silver and gold models have no dispute whose status changes after a win, the case the accumulating snapshot must handle;
- the money metrics (M11 net recovery, M12 losses) count a first-round win as final, even when the merchant later loses the money again.

This task adds, for each dispute whose first round was won, **whether a pre-arbitration follows, how it ends, whether arbitration follows, and when each step happens**. The result is more rows in task 24's hidden `dispute_rounds` table, one per dispute and later round, with the same columns.

## The rules, from the spec

- **SRC-6.8 Deadline:** `respond_by` is the received date + 30 days, for every round.
- **SRC-6.11 Second round (pre-arbitration):** 15% of won disputes get a `pre_arbitration_opened` 10 to 30 days after the win, with a new `respond_by`. The merchant accepts 40% of them and fights the rest, winning half.
- **SRC-6.12 Third round (arbitration):** the merchant escalates 3% of lost pre-arbitrations, mostly the largest amounts. `arbitration_opened` arrives 5 to 15 days after the `dispute_lost`, with a new `respond_by`. Never accepted, never expires. The ruling arrives 30 to 60 days after the evidence is submitted, and the merchant wins half.
- **SRC-6.5 (last sentence):** notices only arrive on business days.
- **SRC-8.1 Grain:** each dispute has one case, and the actions of every round belong to that case.
- **SRC-8.8 Arbitration:** a single `evidence_submitted` with `stage = arbitration`, by the analyst, 1 to 5 business days after `arbitration_opened`, on or before `respond_by`.
- **SRC-8.10 Working hours:** analyst and merchant actions between 8:00 and 20:00 US Eastern on business days.
- **Task 24's decision E1:** one analyst handles every analyst action of a case, in all its rounds.

The spec gives no timing for the steps of a pre-arbitration case: decision A.

## How many

Over the 24-month run (about 12,500 disputes), task 24's shares give about 2,900 first-round wins. Then:

| Round | Share | About |
| --- | --- | --- |
| Pre-arbitrations | 15% of wins | 440 |
| … accepted by the merchant | 40% | 175 |
| … fought, won / lost | 60%, half each | 130 / 130 |
| Arbitrations | 3% of lost pre-arbitrations | 4 |
| … won | half | 2 |

The hand-made test month (51 disputes, 10 wins) expects 1.5 pre-arbitrations and almost no arbitration. So the shares and timings are tested on thousands of hand-made first rounds. About 4 arbitrations over the run is what the spec asks for ("rare"). The 700 or so extra notices keep the Volumes table's 19,000 notices within the ±10% of SRC-V.1, to be confirmed in task 26.

## Worked example

Two disputes whose first round was won (task 24's table, the columns that matter here):

| dispute_id | round_amount | analyst_id | ruling_ts (the win) |
| --- | --- | --- | --- |
| dsp_K82J1A6T3W | 29.99 | ops_004 | 2026-05-26T16:00:00Z (Tuesday) |
| dsp_3M6P9R2T8V | 640.00 | ops_009 | 2026-02-10T14:00:00Z (Tuesday) |

They get these later rounds (times in US Eastern for reading; stored in UTC):

| dispute_id | stage | opened | respond_by | outcome | notified | evidence received | submitted | accepted | ruling | held after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| dsp_K82J1A6T3W | pre_arbitration | Jun 15 14:00 | 2026-07-15 | merchant_accepted | Jun 16 10:20 (ops_004) | | | Jun 22 16:45 | | |
| dsp_3M6P9R2T8V | pre_arbitration | Feb 24 09:00 | 2026-03-26 | lost | Feb 25 09:40 (ops_009) | Mar 9 13:10 | Mar 11 11:05 (ops_009) | | Apr 6 batch | 0.00 |
| dsp_3M6P9R2T8V | arbitration | Apr 16 batch | 2026-05-16 | won | | | Apr 20 15:30 (ops_009) | | Jun 4 batch | 640.00 |

- The first is challenged 20 days after its win; the merchant gives up 6 days after being told, and the $29.99 it had kept since its win is debited again on the day it accepts. The pre-arbitration notice itself moved no money (decision B2).
- The second loses its pre-arbitration. Its amount is one of the largest, so it is likely to be escalated. Arbitration opens 10 days after the loss, the analyst submits the earlier evidence 2 business days later, and the network rules for the merchant 45 days after that. The $640 debited again on the lost pre-arbitration is credited back on the arbitration's win (decision B3).

## What will be built

### `business_rules/later_rounds.py` (new): `PreArbitrationBuilder` and `ArbitrationBuilder` (decision E1)

```python
pre_arbitration_builder = PreArbitrationBuilder(scenario, calendar)
pre_arbitrations = pre_arbitration_builder.build_rounds(first_rounds).cache()
pre_arbitration_builder.summarize_rounds(pre_arbitrations, first_rounds).write_to_log(
    logger
)

arbitration_builder = ArbitrationBuilder(scenario, calendar)
arbitrations = arbitration_builder.build_rounds(pre_arbitrations)
arbitration_builder.summarize_rounds(arbitrations, pre_arbitrations).write_to_log(logger)

rounds = first_rounds.unionByName(pre_arbitrations).unionByName(arbitrations)
```

`first_rounds` is one sale month's table from `DisputeRoundBuilder.build_first_rounds`. It holds everything the later rounds need (the win, its amount, the case's analyst), so the builders read nothing else. The pre-arbitrations are saved or cached before the arbitrations are built from them (decision E1).

Both builders follow the template of an abstract base, `LaterRoundBuilder` (Template Method). Its `build_rounds(previous_rounds)` checks the previous rounds' columns and stage, keeps those with the outcome that lets a dispute go on, then calls the stage's `_pick_rounds`, opens the new round (`_open_round`), calls the stage's `_add_steps`, and rules the round (`_add_ruling`). Its `summarize_rounds(rounds, previous_rounds)` runs the exact checks for both stages, and asks the stage for its own counts, info line and random checks. Each subclass gives its settings as class attributes (stage, previous stage and outcome, opening and ruling days).

**Constants:**

| Constant | Value | Rule |
| --- | --- | --- |
| `PRE_ARBITRATION_STAGE`, `ARBITRATION_STAGE` | `pre_arbitration`, `arbitration` | SRC-8.2 |
| `PRE_ARBITRATION_SHARE` | 0.15 of won first rounds | SRC-6.11 |
| `PRE_ARBITRATION_FIRST_DAY`, `…_LAST_DAY` | 10, 30 days after the win | SRC-6.11 |
| `PRE_ARBITRATION_ACCEPT_SHARE` | 0.40 | SRC-6.11 |
| `LATER_ROUND_WIN_RATE` | 0.50, pre-arbitration and arbitration | SRC-6.11, SRC-6.12 |
| `ARBITRATION_SHARE` | 0.03 of lost pre-arbitrations, weighted by amount (decision C1) | SRC-6.12 |
| `ARBITRATION_FIRST_DAY`, `…_LAST_DAY` | 5, 15 days after the loss | SRC-6.12 |
| `ARBITRATION_RULING_FIRST_DAY`, `…_LAST_DAY` | 30, 60 days after the submission | SRC-6.12 |
| Reused from task 24 | `RESPONSE_DAYS`, the notification, acceptance, evidence and submission delays, `RULING_FIRST_DAY` and `RULING_LAST_DAY`, `DISPUTE_BATCH_HOURS` | SRC-6.8, decision A1 |

**The steps,** each a `DataFrame -> DataFrame` method, keyed on `dispute_id`, with salts of their own (`pre_arbitration_…`, `arbitration_…`) so they never reuse a first-round draw:

| Step | Where | What it does | Rules |
| --- | --- | --- | --- |
| `_open_round` | base | The notice comes the stage's days after the previous ruling, rolled forward to a business day, in one of the four batches. `respond_by` = its date + 30. `round_amount` = the previous round's amount; the analyst stays the case's | SRC-6.5, SRC-6.8, decision E1 (task 24) |
| `_add_ruling` | base | The ruling the stage's days after the submission, on a business-day batch, won with a 50% chance; no submission means the merchant accepted | SRC-6.11, SRC-6.12 |
| `_pick_rounds` | `PreArbitrationBuilder` | 15% of the won first rounds, opened 10 to 30 days after the win | SRC-6.11 |
| `_add_steps` | `PreArbitrationBuilder` | Accepted (40%) or fought. Timing as decision A1: notified, then accepted, or evidence and submission; ruled 20 to 45 days later | SRC-6.11, SRC-8.10, SRC-8.11 |
| `_pick_rounds` | `ArbitrationBuilder` | Each lost pre-arbitration with a chance that grows with its amount (decision C1), opened 5 to 15 days after the loss | SRC-6.12 |
| `_add_steps` | `ArbitrationBuilder` | `evidence_submitted` 1 to 5 business days after the notice, in working hours; ruled 30 to 60 days later | SRC-6.12, SRC-8.8, SRC-8.10 |

A later round has no `case_opened_ts`, `auto_accepted_ts` or `stall_step` (one case per dispute, SRC-8.1; it never expires). On a later round, `returned_amount` is the amount the merchant holds after the round: the round's amount when won, 0 when lost, null when accepted (decision B3). The notice moves no money. A pre-arbitration accepted or lost is debited again at its `merchant_accepted_ts` or `ruling_ts`; a won one moves nothing. An arbitration won is credited back at its `ruling_ts`; a lost one moves nothing. The balances read these. Steps after `end_date` are still decided, as in task 24.

### `business_rules/case_steps.py` (new): `CaseStepScheduler` (decision D1)

The pre-arbitration case uses the same steps as the first round, so their timing moves out of `DisputeRoundBuilder` into a class both builders use:

| Method | From task 24's | Used for |
| --- | --- | --- |
| `add_notified(rounds, is_notified, after_ts_column)` | `_add_notified` | First round (after the case opens), pre-arbitration (after its notice) |
| `add_merchant_accepted(rounds, is_accepted)` | `_add_merchant_accepted` | Both |
| `add_submission(rounds, is_submitted, evidence_date_column)` | the submission half of `_add_evidence` | Both, and the arbitration's submission from its notice date |
| `draw_day_in_range(salt, first_day, last_day)` | `_draw_day_in_range` | All |
| `is_round_out_of_order(calendar)` (module function) | `_is_out_of_order` | Both reports |

It is created with a salt prefix: empty for the first round, so the first rounds draw exactly what they draw today (task 24's tests, including the exact report lines, pass unchanged), and `pre_arbitration_` for the second round. The first round's evidence (with its after-the-limit share and the late evidence of expired disputes) stays in `DisputeRoundBuilder`, since only the first round has it. `_get_eastern_date_or_null` moves to `core/calendar.py` as `BusinessCalendar.get_eastern_date_or_null`, for both reports.

**The reports,** one per builder, each comparing its rounds with the rounds before them. On the hand-made month:

```
pre-arbitration report
pre-arbitrations: 1 (0 merchant accepted, 0 won, 1 lost)
pre-arbitrations follow their round: 1 (expected 1) ok
respond_by 30 days after the notice: 1 (expected 1) ok
pre-arbitrations: 1 (expected 2, range 0 to 6) ok
pre-arbitrations accepted: 0 (expected 0, range 0 to 2) ok
pre-arbitrations won: 0 (expected 0, range 0 to 2) ok

arbitration report
arbitrations: 0 (0 won)
arbitrations follow their round: 0 (expected 0) ok
respond_by 30 days after the notice: 0 (expected 0) ok
arbitrations: 0 (expected 0, range 0 to 1) ok
```

"Follow their round" is exact: a pre-arbitration only on a won first round, 10 to 30 days after it, an arbitration only on a lost pre-arbitration, 5 to 15 days after it, at most one per dispute, each notice on a business-day batch, with the case's analyst and amount. The deadline and the steps' order (not shown when they pass) are exact too. The others are random checks against their shares; the expected arbitrations are the sum of their chances.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| `first_rounds` lacks a column, or has another type | `KeyError` / `TypeError`, naming the column | `check_column_types` (core) |
| The previous rounds hold a row of another stage (`first_rounds` for pre-arbitrations, `pre_arbitrations` for arbitrations) | `ValueError` naming the stages | new |
| In the report: a later round not following its round, two of one stage for a dispute, a notice off a business-day batch, a wrong deadline | `ValueError` naming the counts | `check_count_matches` |
| In the report: a step before the one it follows, outside working hours, or after `respond_by`; an arbitration with any step but the submission | `ValueError` naming the count | `check_count_matches`, `is_round_out_of_order` |

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`); `BusinessCalendar` (`roll_to_business_day`, `add_business_days`, `place_in_working_hours`, `is_in_working_hours`, `get_eastern_date`); `build_dispute_batch_ts` and `DISPUTE_BATCH_HOURS` (task 23); task 24's constants and `DISPUTE_ROUND_COLUMN_TYPES`; `CountReport` and its check builders.

**Not in this task:**

- The notices and case actions files: tasks 26 and 27.
- The balance movements of later rounds: the merchant balances task (Source 10), using decision B3.
- Saving the rounds by sale month: task 29.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-6.8 Deadline | Later rounds | — |
| SRC-6.11 Pre-arbitration | All of it, with its case's timing | Task 26 (the notices) |
| SRC-6.12 Arbitration | All of it | Task 26 (the notices) |
| SRC-8.8 Arbitration's submission | Its timing | Task 27 (in the file) |
| SRC-8.10 Working hours | Later rounds' actions | — |
| SRC-8.11 Pre-arbitration case (new, decision A1) | All of it | Task 27 (in the file) |
| SRC-C.4 Reproducibility | The same first rounds give the same later rounds | — |

## Tests

### `tests/generator/business_rules/test_later_rounds.py` (new)

Hand-made won first rounds, in thousands, as in tasks 23 and 24. The fixtures cache the pre-arbitrations before building the arbitrations (decision E1).

| Test | Cases | Rules |
| --- | --- | --- |
| `TestPreArbitrationBuilder.test_build_rounds_share` | 200,000 won first rounds: 15% get a pre-arbitration; lost, accepted, expired and auto-accepted first rounds never do | SRC-6.11 |
| `test_build_rounds_opened_timing` | 10 to 30 days after the win, on a business day, in one of the four batches; `respond_by` 30 days later | SRC-6.11, SRC-6.8, SRC-6.5 |
| `test_build_rounds_outcome_shares` | 40% accepted; half of the fought won; the amount kept is the round's when won, 0 when lost, null when accepted | SRC-6.11 |
| `test_build_rounds_steps_timing` | Notified 0 to 3 business days after the notice (tail to 10), after the notice when the same day; accepted 2 to 15 days later; evidence 3 days after notification to day 20; submitted 1 to 5 business days later, by `respond_by`; ruling 20 to 45 days later | SRC-8.11 |
| `test_build_rounds_case_kept` | Every pre-arbitration has its first round's analyst and amount; no `case_opened_ts`, `auto_accepted_ts` or `stall_step` | SRC-8.1 |
| `test_build_rounds_actions_in_working_hours` | Every analyst and merchant action between 8:00 and 20:00 Eastern on a business day, in order | SRC-8.10 |
| `test_build_rounds_same_inputs_same_rounds` | Two builds, one repartitioned, are equal | SRC-C.4 |
| `test_build_rounds_other_stage_raises_error` | A `pre_arbitration` row in `first_rounds` | — |
| `test_build_rounds_missing_column_raises_error` | First rounds without `ruling_ts` | — |
| `test_summarize_rounds_counts` | The exact report lines on the hand-made month | SRC-6.11 |
| `test_summarize_rounds_round_without_win_raises_error` | A pre-arbitration whose first round is changed to lost | SRC-6.11 |
| `TestArbitrationBuilder.test_build_rounds_share_by_amount` | Lost pre-arbitrations at $50 and $500: 3% overall, the $500 ones 10 times as often | SRC-6.12 |
| `test_build_rounds_timing` | Opened 5 to 15 days after the loss on a business-day batch; only `evidence_submitted`, 1 to 5 business days after the notice; ruling 30 to 60 days later; half won; `returned_amount` the round's amount when won, 0 when lost (decision B3) | SRC-6.12, SRC-8.8 |
| `test_build_rounds_case_kept` | Every arbitration has its pre-arbitration's analyst and amount, and no first-round steps | SRC-8.1 |
| `test_build_rounds_actions_in_working_hours` | The submission between 8:00 and 20:00 Eastern on a business day, in order | SRC-8.10 |
| `test_build_rounds_same_inputs_same_rounds` | Two builds of the cached pre-arbitrations, one repartitioned, are equal | SRC-C.4 |
| `test_build_rounds_other_stage_raises_error` | First rounds passed as `pre_arbitrations` | — |
| `test_summarize_rounds_counts` | The exact report lines on the hand-made month | SRC-6.12 |
| `test_summarize_rounds_step_out_of_order_raises_error` | An arbitration ruled before its submission | SRC-6.12 |

### `tests/generator/business_rules/test_case_steps.py` (new)

The moved methods keep their task 24 tests, which move with them where they test the step alone. One test is new: `TestCaseStepScheduler.test_add_notified_salt_prefix_changes_draws`, checking that two prefixes give different delays for the same dispute.

### Changed test files

| File | Change |
| --- | --- |
| `test_dispute_rounds.py` | Unchanged results; only imports move |
| `core/test_calendar.py` | `TestBusinessCalendar.test_get_eastern_date_or_null_keeps_nulls`: a null gives null, a time gives its Eastern date (SRC-C.5) |

## Decisions to make

**A. How a pre-arbitration case runs.** SRC-6.11 says the merchant accepts or fights, but Source 8 gives no timing for this round's steps. (Arbitration has its own, SRC-8.8.)

- **A1 (recommended):** the first round's steps and timing, without the expiry and the late evidence. The analyst notifies the merchant 0 to 3 business days after the notice (5% up to 10). The merchant accepts 2 to 15 days later, or sends evidence 3 days after notification up to day 20 after the notice, which the analyst submits 1 to 5 business days later. The ruling comes 20 to 45 days after the submission. M8's time per step then works the same for every round, and the case actions show what each round asked of the team. Spec: a new SRC-8.11, and SRC-6.11 names its ruling's timing. It adds about 1,300 case actions over the run (about 3% of the 40,000).
- A2: a short case, like arbitration: only `merchant_accepted` or `evidence_submitted`, then the ruling. Fewer actions, but the merchant is never told of the second round, and M8 has no data for it.

**B. The money of a later round.** The notices carry the disputed amount on `*_opened` and the returned amount on `dispute_won`. SRC-10.4 debits "each chargeback", without saying whether a later round is one.

- B1: a later round moves money like a chargeback. Its notice takes the round's amount from the merchant, and a win gives it back (`returned_amount` = the round's amount, 0 when lost). The dispute fee is charged only once, on the first chargeback. This matches the notices' amounts, and the merchant balances (SRC-10.4) follow the same rows. Spec: SRC-10.4 says so.
- **B2 (chosen, corrected after review):** as the networks do it, opening a pre-arbitration or arbitration moves no money, and nothing is held back after a win. Accepted or lost, the round's amount is debited again on that date; won, nothing moves and the merchant keeps the money. The dispute fee is charged once, on the first chargeback. On `*_opened` of a later round, `amount` is the amount in dispute, for information; on its `dispute_won`, the amount the merchant keeps. Spec: SRC-6.1's `amount` and SRC-10.4 say so.

**C. "Mostly the largest amounts" for arbitration.**

- **C1 (recommended):** each lost pre-arbitration's chance is 3% × its amount ÷ the mean amount of the month's lost pre-arbitrations, capped at 1. Over the month the chances add up to 3%, and a $500 dispute is 10 times as likely as a $50 one. Like task 23's monthly scale, it needs one sum over the month's lost pre-arbitrations, a handful of rows.
- C2: a fixed chance per dollar (3% × amount ÷ a set reference amount). No sum, but the 3% only holds if the reference matches the real mean, which tasks 24 and 31 can move.

**D. Where the code goes.**

- **D1 (recommended):** a new `later_rounds.py` for `LaterRoundBuilder`, with the shared step timing in a new `case_steps.py` (`CaseStepScheduler`), as above. Each builder has one job, and `dispute_rounds.py` (815 lines) doesn't grow. The cost is moving task 24's merged step methods. Their results stay identical (same salts), and task 24's exact report test proves it.
- D2: add `build_later_rounds` to `DisputeRoundBuilder` and reuse its private methods. Nothing moves, but one class of about 1,300 lines builds every round.

## Spec changes (with the code, if approved)

- SRC-6.11: the ruling 20 to 45 days after the submission; the round never expires (decision A1).
- SRC-6.12: "mostly the largest amounts" made precise: a chance that grows with the amount (decision C1).
- New SRC-8.11 Pre-arbitration case: the steps and timing of decision A1.
- SRC-6.1: `amount` on a later round's `*_opened` is the amount in dispute, with no money moved; on its `dispute_won`, the amount the merchant holds after it: kept on a pre-arbitration, returned on an arbitration (decision B3).
- SRC-10.4: a later round's notice moves no money; an accepted or lost pre-arbitration debits its amount again on that date, with no new fee (decision B3).
- SRC-10.3: a won first chargeback or a won arbitration credits the amount back; a won pre-arbitration moves no money (decision B3).
- Plan: the code layout gains `later_rounds.py` and `case_steps.py`, and task 25's line names them.

## Decisions made

Approved 2026-12-21:

- **A1:** a pre-arbitration case runs the first round's steps and timing, without the expiry and the late evidence; a new SRC-8.11.
- **B2 (corrected):** a later round's notice moves no money. Accepted or lost, the round's amount is debited again on that date; won, the merchant keeps it. The fee is charged only on the first chargeback. B1 was first recommended. On review it didn't match how the networks work: a pre-arbitration is a request, and money moves only when the merchant accepts or loses.

Approved 2026-12-21, after `/code-review`:

- **B3 (corrects B2 for arbitration):** B2 treated both later rounds alike, which left a merchant short after a won arbitration and charged it twice after a lost one. An arbitration only follows a lost pre-arbitration, whose amount is already debited, so it works like the first round: won, the amount is credited back; lost, nothing moves. A pre-arbitration keeps B2: won, nothing moves; accepted or lost, the amount is debited again. On both, `returned_amount` is the amount the merchant holds after the round (the round's amount when won, 0 when lost), so the data is unchanged; only the balance rules that read it differ.
- **C1:** a lost pre-arbitration's chance of arbitration is 3% × its amount ÷ the month's mean, capped at 1.
- **D1:** `LaterRoundBuilder` in a new `later_rounds.py`; the shared step timing moves to `CaseStepScheduler` in a new `case_steps.py`. Refined by E1: `later_rounds.py` holds two builders on a shared base.

## Found while coding

**E. The arbitrations can't be built in the same plan as the pre-arbitrations.** The first version had one `LaterRoundBuilder.build_later_rounds(first_rounds)` that built both stages. Its tests stopped with `OutOfMemoryError: Java heap space` while Spark optimized the plan, before any data was read. An arbitration starts from the pre-arbitration's `ruling_ts`, a nested date calculation (notified, then evidence, then submission, then ruling, each rolled to business days and working hours). Spark's optimizer copies that whole calculation into every expression that uses it, and the arbitration uses it several times, so the plan grows until the JVM runs out of memory. Task 24 never hit this, since nothing is built from a first round's ruling. With the pre-arbitrations cached first, the arbitration plan builds in about a second. So the pre-arbitrations must be saved or cached between the two stages, as each generator step's table already is (task 29 saves each one as a Delta table).

The options were two build methods on one builder; or one method that cuts the plan with `localCheckpoint()` (a hidden Spark job, and possibly not supported on serverless compute); or two builders.

Approved 2026-12-21:

- **E1:** two builders, `PreArbitrationBuilder` and `ArbitrationBuilder`, on a shared abstract base `LaterRoundBuilder` (Template Method). The caller saves or caches the pre-arbitrations between them. The two stages differ in almost everything but their shape:

  | | Pre-arbitration | Arbitration |
  | --- | --- | --- |
  | Input | won first rounds | lost pre-arbitrations |
  | Pick | 15% flat | 3% × amount ÷ mean, capped at 1 |
  | Steps | accept, notify, evidence, submit | submit only |
  | Timing | 10–30 days to open, 20–45 to rule | 5–15 days to open, 30–60 to rule |
  | Report compares it with | first rounds | pre-arbitrations |

  The base holds what both share: checking the previous rounds, opening the new round, the 50% ruling, the column selection, and the report's exact checks. Each subclass gives its pick, its steps and its own report counts. One builder per step matches the rest of the generator, and each report joins only its round and the round before. It is a template method with two variations, so it fits CLAUDE.md's "don't add a pattern for a single variation". The rules, the spec text and the data are the same as with one builder.

**F. The full test suite runs out of memory in one process.** With this task's tests, the whole suite (838 tests, one Spark session with a 2 GB driver) failed now and then with `OutOfMemoryError` or `AGGREGATE_OUT_OF_MEMORY`, each time in a different test, while every file passed alone. A heap histogram after the later-rounds tests showed about 800 MB live, almost all Catalyst expression trees (the lazy fields, bitsets and attribute sets of plan nodes), not cached data or generated code. A Python `gc.collect()` freed none of it, and a smaller codegen cache and fewer retained executions didn't help. The trees are large for the same reason as in E: the nested date and draw expressions, inlined by the optimizer. Raising the driver memory is not an option on the 4 GB development machine.

The options were a larger driver memory (doesn't fit locally); the full suite only in CI, with more memory there (local runs would no longer match CI); two pytest processes; or smaller expressions at the source (the real fix, but it changes task 24's step code).

Approved 2026-12-22:

- **F1:** the tests run in two pytest processes: `tests/generator/business_rules` apart from the rest, the second with `--cov-append`, so one coverage report covers both. Each process starts a fresh JVM, so the trees can't pile up across the whole suite. CI, the README's Checks and `environments_and_cicd.md` use the same two commands. The first turns its report off with an empty `--cov-report=`; for that to work, `--cov-report=term-missing` left pytest's default options in `pyproject.toml` (pytest-cov adds report options together), and `show_missing = true` in `[tool.coverage.report]` keeps the missing lines in every report. Smaller expressions come in task 25b, added to the plan right after this task, which may bring the suite back to one process. If the suite still grows past what 2 GB allows, it can run on another computer with more memory.

## Code review

`/code-review` on the branch's diff, 2026-12-21. The first run saw only the tracked files and found nothing; with the new files added to the diff, it found two:

| Finding | What was done |
| --- | --- |
| After a won arbitration the merchant stayed short, and a lost one was debited twice: decision B2 treated both later rounds alike, but an arbitration follows a lost pre-arbitration whose amount is already debited | Fixed (approved): decision B3. SRC-10.3, SRC-10.4 and SRC-6.1's `amount` say a won arbitration is credited back and a lost one moves nothing; docstrings updated; the arbitration test checks `returned_amount`. The data is unchanged |
| The arbitration pick averaged the amounts as doubles, whose sum depends on the partition order, so a dispute on the threshold could flip between runs (SRC-C.4) | Fixed (approved): the mean is taken on the DECIMAL amounts, which Spark sums exactly, and cast to double after |

A second `/code-review` on 2026-12-22, after decision F (the two test runs, the CI, README and `pyproject.toml` changes), found no important findings.

## Result

- **Code:**
  - `PreArbitrationBuilder` and `ArbitrationBuilder` in `business_rules/later_rounds.py`, on a shared abstract base `LaterRoundBuilder` (template method, decision E1): the `dispute_rounds` table's later rounds. The pre-arbitration picks 15% of the won first rounds, draws the merchant's acceptance and runs the first round's case (decision A1); the arbitration picks lost pre-arbitrations with a chance growing with the amount (decision C1). Both rule 50% won and write their own report. The caller saves or caches the pre-arbitrations between the two (decision E).
  - `CaseStepScheduler` in `business_rules/case_steps.py`: the step timing shared with the first round, with a salt prefix per stage (decision D1); `dispute_rounds.py` uses it and generates the same data.
  - `BusinessCalendar.get_eastern_date_or_null`.
- **Spec:** SRC-6.1's `amount`, SRC-6.11, SRC-6.12, SRC-10.3 and SRC-10.4 updated for the money rules (decisions B2 and B3); new SRC-8.11. **Plan:** `case_steps.py` and `later_rounds.py` in the code layout; task 25b added; task 25 ticked.
- **Tooling (decision F1):** the tests run in two pytest processes, `tests/generator/business_rules` apart from the rest, the second with `--cov-append`. CI, the README's Checks, `environments_and_cicd.md` and `pyproject.toml` (`show_missing` in `[tool.coverage.report]`) changed with it.
- **Reports:** the test month has too few won first rounds for later rounds, so the shares are tested on 200,000 hand-made first rounds; the reports' lines are in "What will be built".
- **Tests:** 838 pass in CI (564 + 274 in the two runs; lint and unit tests, bundle validate and dbt build), with 99% line coverage (two lines not covered). ruff, mypy and sqlfluff are clean. The rule coverage command finds tests for SRC-6.8, SRC-6.11, SRC-6.12, SRC-8.8, SRC-8.10, SRC-8.11 and SRC-C.4, and there are no unknown IDs.
- **`/code-review`:** two important findings, both fixed; a second review after decision F found nothing (see Code review).
- **Not yet:** smaller case step expressions (task 25b); the notifications (task 26); the case actions file (task 27); the balances with the B2/B3 money rules (task 28); saving each stage (task 29).
