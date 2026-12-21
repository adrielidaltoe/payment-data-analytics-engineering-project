# Task 24: First round outcomes and case timing

**Status:** done · **PR:** [#56](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/56) · [Plan](../plan.md)

## Why this task is needed

Task 23 decided which sales are disputed, when the chargeback arrives, for how much and why. Nothing yet says what happens to a dispute after it arrives. Without that:

- there is no expiry rate (M6), the second headline metric, and no answer to question 3 (where expired disputes stall);
- there is no deadline (`respond_by`), so no open queue sorted by deadline (M7, question 1, decision D1);
- there are no win rates by reason code (M10, question 13), no time per step (M8) and no fight rate (M9);
- the dispute notifications (task 26) have no `dispute_won` or `dispute_lost` to send, and the case actions (task 27) have no actions to write;
- pre-arbitration (task 25) has no won disputes to start from.

This task decides, for each dispute, **how its first round ends and when each step of its case happens**. The result is a hidden business rules table, `dispute_rounds`, with one row per dispute and round. This task writes the first round's rows, and task 25 adds the later rounds. The files are tasks 26 and 27.

## The rules, from the spec

- **SRC-6.8 Deadline:** `respond_by` is the received date + 30 days, for every round.
- **SRC-6.9 First round outcomes,** as shares of disputes received: auto-accepted about 12% (every dispute under $25, the day it arrives), accepted by the merchant about 13% (2 to 15 days after being notified), expired about 18% (no evidence submitted by `respond_by`), fought about 57% (`dispute_won` or `dispute_lost` 20 to 45 days after the evidence is submitted).
- **SRC-6.10 Win rate of fought disputes:** about 45% overall; `processing_error` 60%, `merchandise_not_received` 55%, `not_as_described` 40%, `subscription_cancelled` 35%, `fraud` 30%.
- **SRC-8.3 Case opened:** by `system`, within 1 hour of the chargeback notice. Disputes under $25 also get `auto_accepted` at the same time, and nothing else.
- **SRC-8.4 Merchant notified:** by an analyst, 0 to 3 business days after opening (median 1), with a 5% tail of up to 10 days.
- **SRC-8.5 Evidence received:** from the merchant, for disputes it fights, 3 to 25 days after notification, 20% of them after the internal 20-day limit.
- **SRC-8.6 Evidence submitted:** by an analyst, 1 to 5 business days after the evidence arrives, and only if that is on or before `respond_by`.
- **SRC-8.7 Accepted:** `merchant_accepted` by `merchant`, 2 to 15 days after notification.
- **SRC-8.9 Where expired disputes stall:** 55% notified but no evidence arrived, 30% evidence arrived too late to submit, 15% never notified.
- **SRC-8.10 Working hours:** analyst and merchant actions between 8:00 and 20:00 US Eastern on business days.
- **SRC-B.4:** M6 (expired ÷ closed) about 18%.
- **Business rule (CLAUDE.md):** Corvella automatically accepts disputes under $25 (the `auto_accept_limit` threshold).

## Worked example

Three disputes from task 23's table:

| dispute_id | dispute_amount | reason_category | received_ts |
| --- | --- | --- | --- |
| dsp_K82J1A6T3W | 29.99 | subscription_cancelled | 2026-04-09T16:00:00Z (Thursday) |
| dsp_5R9C2W7M4Q | 65.00 | fraud | 2026-03-27T14:00:00Z (Friday) |
| dsp_7T2N8K4P6H | 18.50 | processing_error | 2026-04-14T18:00:00Z (Tuesday) |

Each gets one first-round row (times shown in US Eastern for reading; stored in UTC):

| dispute_id | respond_by | outcome | stall_step | case_opened | notified | evidence_received | evidence_submitted | accepted / auto | decision notice |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| dsp_K82J1A6T3W | 2026-05-09 | won | | Apr 9 12:41 | Apr 10 09:15 (ops_004) | Apr 24 15:02 | Apr 28 11:30 (ops_004) | | May 26 batch |
| dsp_5R9C2W7M4Q | 2026-04-26 | expired | no_evidence | Mar 27 10:22 | Mar 30 14:05 (ops_011) | | | | |
| dsp_7T2N8K4P6H | 2026-05-14 | auto_accepted | | Apr 14 14:37 | | | | Apr 14 14:37 (auto) | |

- The first is fought: its evidence arrives 14 days after the notification (before the 20-day limit), is submitted 2 business days later, and the network's ruling arrives 28 days after that. A `subscription_cancelled` dispute is won with a 35% chance; this one was won, so the full $29.99 comes back.
- The second was notified on the next business day, but the merchant never sent evidence. It closes as expired on `respond_by`.
- The third is under $25, so the system accepts it when the case opens, and nothing else happens.

## What will be built

### `business_rules/dispute_rounds.py` (new): `DisputeRoundBuilder`

```python
auto_accept_limit = seed_reader.get_threshold_value(
    "auto_accept_limit", scenario.start_date
)
round_builder = DisputeRoundBuilder(scenario, calendar, auto_accept_limit)
first_rounds = round_builder.build_first_rounds(disputes)
round_builder.summarize_first_rounds(first_rounds, disputes).write_to_log(logger)
```

`disputes` is one sale month's table from `DisputeBuilder.build_disputes`. The limit is passed in, as task 13c passes the watch line and the network limit to `MerchantDrift`, so the builder reads no files.

**Constants:**

| Constant | Value | Rule |
| --- | --- | --- |
| `RESPONSE_DAYS` | 30 | SRC-6.8 |
| `FIRST_ROUND_OUTCOME_SHARES` | merchant_accepted 13, expired 18, fought 57: the shares of the disputes that are not auto-accepted (decision B1) | SRC-6.9 |
| `STALL_STEP_SHARES` | no_evidence 55, late_evidence 30, never_notified 15 | SRC-8.9 |
| `WIN_RATE_BY_CATEGORY` | processing_error 0.60, merchandise_not_received 0.55, not_as_described 0.40, subscription_cancelled 0.35, fraud 0.30 (decision C1) | SRC-6.10 |
| `NOTIFY_DELAY_SHARES` | 0 business days 20, 1: 40, 2: 25, 3: 15 (median 1) | SRC-8.4 |
| `NOTIFY_TAIL_SHARE`, `NOTIFY_TAIL_DAYS` | 0.05; 4 to 10 business days (decision F1) | SRC-8.4 |
| `EVIDENCE_LIMIT_DAYS` | 20: the internal limit, counted from the chargeback | SRC-8.5 |
| `LATE_FOUGHT_EVIDENCE_SHARE` | 0.20 | SRC-8.5 |
| `ANALYST_COUNT` | 12 (`ops_001` to `ops_012`) | SRC-8.2 |
| Delays | case opened 0 to 3,599 seconds; accepted 2 to 15 days; evidence 3 to 25 days; submission 1 to 5 business days; ruling 20 to 45 days | SRC-8.3 to 8.7, SRC-6.9 |

**The steps,** each a `DataFrame -> DataFrame` method, keyed on `dispute_id`:

| Step | What it does | Rules |
| --- | --- | --- |
| `_add_deadline` | `respond_by` = the notice's date + 30 days (the batches are 14:00 to 20:00 UTC, so the UTC and Eastern dates agree) | SRC-6.8 |
| `_add_outcome` | `auto_accepted` when `dispute_amount` < the limit; otherwise merchant accepted, expired or fought, drawn with `FIRST_ROUND_OUTCOME_SHARES`; an expired dispute then draws its `stall_step` (decision B1) | SRC-6.9, SRC-8.9 |
| `_add_case_opened` | `case_opened_ts` = the notice + 0 to 3,599 seconds; the auto-accepted disputes get `auto_accepted_ts` at the same time | SRC-8.3 |
| `_add_analyst` | One analyst per case, drawn from the 12, for all its analyst actions (decision E1); none for the auto-accepted disputes | SRC-8.4, SRC-8.6 |
| `_add_notified` | For every dispute except the auto-accepted and the never-notified ones: 0 to 3 business days after opening, or 4 to 10 for 5% of them, at a time drawn in working hours, after the case opened when it is the same day | SRC-8.4, SRC-8.10 |
| `_add_merchant_accepted` | 2 to 15 days after notification, no later than 2 days before `respond_by`, so a weekend roll still lands on or before it | SRC-8.7, SRC-8.10 |
| `_add_evidence` | Fought: 80% on a day from 3 days after notification to day 20 after the chargeback, 20% from day 21 to day 25. Then submitted 1 to 5 business days later, never after `respond_by`. Late evidence: a day from 24 days after the chargeback up to 25 days after notification, too close to the deadline for the analyst's 1 to 5 business days, so nothing is submitted | SRC-8.5, SRC-8.6, SRC-8.9, SRC-8.10 |
| `_add_ruling` | Fought: won with its category's rate. The ruling's notice comes 20 to 45 days after the submission, on the next business day if it falls on a weekend, in one of the four batches. `returned_amount` is the disputed amount when won, 0 when lost | SRC-6.9, SRC-6.10 |

Merchant and analyst days are drawn in days and then rolled to a business day. A weekend rolls forward to Monday, or back to Friday when Monday would pass the step's last day, as task 23's decision F1 does for the 120-day window. The times within the day are drawn with `place_in_working_hours`.

**The `dispute_rounds` table, `DISPUTE_ROUND_COLUMN_TYPES`** (decision D1):

| Column | Type | Meaning |
| --- | --- | --- |
| dispute_id | string | The dispute |
| stage | string | `first_chargeback` here; `pre_arbitration` and `arbitration` in task 25 |
| opened_ts | timestamp | The batch time of the round's `*_opened` notice |
| respond_by | date | The round's deadline |
| round_amount | decimal(18,2) | The amount disputed in this round |
| outcome | string | `auto_accepted`, `merchant_accepted`, `expired`, `won` or `lost` |
| stall_step | string | Hidden, expired only: `never_notified`, `no_evidence` or `late_evidence` |
| analyst_id | string | `ops_…`; null when auto-accepted |
| case_opened_ts | timestamp | First round only |
| auto_accepted_ts, merchant_notified_ts, evidence_received_ts, evidence_submitted_ts, merchant_accepted_ts | timestamp | Each case action, null when it doesn't happen |
| ruling_ts | timestamp | The batch time of `dispute_won` or `dispute_lost`; fought only |
| returned_amount | decimal(18,2) | Won: the round's amount; lost: 0; otherwise null |

Steps after `end_date` are still decided. The sources drop what arrives after it, so the disputes open at the end of the window stay open in the files.

**The report** ("first round report") on one sale month:

```
first round report
rounds: 57; respond_by 30 days after the notice: 57
auto-accepted: 7 (expected 7) ok
merchant accepted: 7 (expected 7.5, range …) ok
expired: 9 (expected 10.4, range …) ok: never notified 2, no evidence 5, late evidence 2
fought: 34 (expected 32.9, range …) ok
won: 14 (expected 13.9, range …) ok
fought evidence after the 20-day limit: 7 (expected 6.8, range …) ok
win rate by category: fraud 3/11, merchandise_not_received 4/7, …
```

The numbers are for illustration; the hand-made month's real ones go in the Result. The auto-accepted count is exact (the disputes under the limit); the others are random checks against their shares.

### `business_rules/dispute_probability.py` (changed): the amount (decision A1)

A sale's weight gains a fourth factor: its `captured_amount` ÷ its segment's mean ticket (`payments.MEAN_TICKET_BY_SEGMENT`). Larger sales are disputed more often, and the share of disputes under $25 falls from about 32% to about 13%, close to SRC-6.9's 12% auto-accepted. The month's calibration is unchanged, so the M1 targets still hold. `SETTLED_SALE_COLUMN_TYPES` gains `captured_amount`.

### `core/calendar.py` (changed): two helpers

- `count_business_days(start_date, end_date) -> Column`: the business days after `start_date`, up to and including `end_date`. It caps the submission delay of fought disputes at the business days left before `respond_by`.
- `roll_to_business_day_within(on_date, last_date) -> Column`: roll a weekend forward to Monday, or back to Friday when Monday would pass `last_date`. Task 23's `_add_received_ts` does this inline; it moves here and both use it, with the same results.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| The disputes lack a column the builder reads, or it has another type | `KeyError` / `TypeError`, naming the column | `check_column_types` (core) |
| `auto_accept_limit` is not above 0 | `ValueError` naming the value | new |
| A fought dispute of a category without a win rate | The job stops, naming the category and the payment | `look_up_value` (task 23) |
| In the report: a dispute without exactly one round, a deadline not 30 days after the notice, auto-accepted rounds that aren't the disputes under the limit | `ValueError` naming the counts | `check_count_matches` |
| In the report: a case action before the one it follows, an analyst or merchant action outside working hours, or a submission after `respond_by` | `ValueError` naming the count | `check_count_matches` |

**Moved for reuse:** `disputes._build_batch_ts` becomes the public `build_dispute_batch_ts`, for the ruling notices. Task 23's weekend roll becomes `BusinessCalendar.roll_to_business_day_within`.

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `choose_weighted`); `IdFactory.build_numbered_id` with `NumberedPrefix.ANALYST`; `BusinessCalendar` (`get_eastern_date`, `add_business_days`, `place_in_working_hours`, `is_in_working_hours`, `get_eastern_seconds_after_midnight`); `DISPUTE_COLUMN_TYPES` and `DISPUTE_BATCH_HOURS`; `look_up_value` (task 23); `CountReport` and its check builders; `SeedReader.get_threshold_value`.

**Not in this task:**

- Pre-arbitration and arbitration: task 25.
- The notifications (`chargeback_opened`, `dispute_won`, `dispute_lost`) and the case actions files with their IDs: tasks 26 and 27.
- Saving the rounds by sale month: task 29.
- M6 on the full run: task 31.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-6.4 Which sales | The amount factor (decision A1) | — |
| SRC-6.8 Deadline | First round | Task 25 (later rounds) |
| SRC-6.9 First round outcomes | All four, with their timing | — |
| SRC-6.10 Win rate | By category | — |
| SRC-8.3 Case opened | Within an hour; auto-accepted at the same time | Task 27 (in the files) |
| SRC-8.4 Merchant notified | 0 to 3 business days, median 1, 5% tail | — |
| SRC-8.5 Evidence received | 3 to 25 days, 20% after the limit | — |
| SRC-8.6 Evidence submitted | 1 to 5 business days, never after `respond_by` | — |
| SRC-8.7 Accepted | 2 to 15 days | — |
| SRC-8.9 Where expired stall | 55 / 30 / 15 | — |
| SRC-8.10 Working hours | Analyst and merchant actions | Task 25 (arbitration) |
| SRC-B.4 Missed deadlines | Expired 18% of disputes | Task 31 (M6) |
| SRC-C.4 Reproducibility | The same disputes give the same rounds | — |

## Tests

The hand-made month gives about 57 disputes: enough for the table's shape and the report, too few for the shares. The shares are tested on hand-made disputes, in thousands, as in task 23.

### `tests/generator/business_rules/test_dispute_rounds.py` (new)

| Test | Cases | Rules |
| --- | --- | --- |
| `TestDisputeRoundBuilder.test_build_first_rounds_respond_by_thirty_days_after_notice` | Notices on each weekday and in both daylight saving periods | SRC-6.8 |
| `test_build_first_rounds_under_limit_auto_accepted` | $24.99 is auto-accepted, $25.00 is not; opened and auto-accepted at the same time, within an hour of the notice, and nothing else | SRC-6.9, SRC-8.3 |
| `test_build_first_rounds_outcome_shares` | 20,000 disputes of $25 or more: 13 / 18 / 57 out of 88, and the expired split 55 / 30 / 15, each within 4 standard deviations | SRC-6.9, SRC-8.9, SRC-B.4 |
| `test_build_first_rounds_win_rate_by_category` | 5,000 fought disputes per category: each category's rate | SRC-6.10 |
| `test_build_first_rounds_notified_delay` | 0 to 3 business days with a median of 1, the 5% tail up to 10; never-notified and auto-accepted disputes have none | SRC-8.4 |
| `test_build_first_rounds_notified_same_day_after_opening` | A notification on the opening day comes after the case opened | SRC-8.4, SRC-8.3 |
| `test_build_first_rounds_fought_evidence_timing` | 3 to 25 days after notification, 20% after day 20; submitted 1 to 5 business days later and on or before `respond_by` | SRC-8.5, SRC-8.6 |
| `test_build_first_rounds_late_evidence_not_submitted` | Late evidence: received, never submitted, fewer business days left than the analyst would have needed | SRC-8.9, SRC-8.6 |
| `test_build_first_rounds_merchant_accepted_timing` | 2 to 15 days after notification, on or before `respond_by` | SRC-8.7 |
| `test_build_first_rounds_ruling_timing_and_amount` | 20 to 45 days after the submission, on a business-day batch; won returns the round's amount, lost 0 | SRC-6.9, SRC-6.10 |
| `test_build_first_rounds_actions_in_working_hours` | Every analyst and merchant action falls between 8:00 and 20:00 Eastern on a business day, and each comes after the one before | SRC-8.10 |
| `test_build_first_rounds_same_inputs_same_rounds` | Two builds of the same disputes, one repartitioned, are equal | SRC-C.4 |
| `test_build_first_rounds_unknown_category_stops_the_job` | Disputes of a category without a win rate | — |
| `test_init_limit_not_positive_raises_error` | 0 and −1 | — |
| `test_build_first_rounds_missing_column_raises_error` | Disputes without `dispute_amount` | — |
| `test_summarize_first_rounds_counts` | The exact report lines on the hand-made month | SRC-6.9 |
| `test_summarize_first_rounds_action_out_of_order_raises_error` | A hand-made row submitted before its evidence arrived | SRC-8.6 |
| `test_summarize_first_rounds_missing_round_raises_error` | One dispute's round removed | — |

### Changed test files

| File | Test | Cases | Rules |
| --- | --- | --- | --- |
| `test_dispute_probability.py` | `test_add_dispute_probability_amount_factor` | Two sales of one merchant at $20 and $80: the probability doubles every time the amount does | SRC-6.4 |
| `test_dispute_probability.py` | `test_add_dispute_probability_under_limit_share` | 20,000 hand-made sales with the spec's segment mix: about 13% of the expected disputes come from sales under $25 | SRC-6.9 |
| `test_dispute_probability.py` and `test_disputes.py` | Existing tests | The weight now includes the amount; the report's scale line changes | — |
| `core/test_calendar.py` | `TestBusinessCalendar.test_count_business_days_…` | Within a week, across a weekend, an end on a weekend, an end before the start (0) | SRC-C.6 |
| `core/test_calendar.py` | `TestBusinessCalendar.test_roll_to_business_day_within_…` | A business day is kept; a weekend goes to Monday, or to Friday when Monday passes the last day | SRC-C.6 |

## Decisions to make

**A. The auto-accept share doesn't match the amounts.** SRC-6.9 expects about 12% of disputes to be auto-accepted, but about 32% of task 23's disputes are under $25. Payment amounts are log-normal around each segment's mean ($35 for subscriptions, so half of their sales are under $25), and subscriptions carry 37% of the disputes. On the hand-made month, 14 of 57 disputes are under $25.

- **A1 (recommended):** make the dispute probability grow with the sale's amount: weight × amount ÷ the segment's mean ticket. Under $25 then falls to about 13%. It is also realistic, since cardholders dispute larger purchases more often. The cost is a change to task 23's merged code and to SRC-6.4 ("…a per-merchant factor, its amount, and a portfolio trend"). The mean disputed amount also roughly doubles (e-commerce about $160), which raises the money metrics, including the written-off amount that task 31 tunes.
- A2: keep the amounts and change SRC-6.9's shares to about 32% auto-accepted, 12% accepted, 18% expired and 38% fought. Nothing merged changes, but a third of disputes are never worked, and the fight rate (M9) and the analysts' workload (case actions, about 40,000 in the Volumes) shrink.

**B. How expired disputes and their stalls come about.** The spec gives both the step timings (SRC-8.4 to 8.6) and the outcome shares (SRC-6.9, SRC-8.9). If outcomes were left to emerge from the timings, both can't hold together. Tuned so that 20% of fought evidence comes after day 20, late evidence is only about 21% of the stalls (not 30%), and M6 falls to about 16%. I worked this out exactly over every weekday and delay.

- **B1 (recommended):** outcome first. Each dispute not auto-accepted draws merchant accepted, expired (with its stall step) or fought. Its timing is then drawn to fit: fought evidence always leaves time to submit, and late evidence always arrives too close to the deadline. The shares hold in expectation, and every timing stays within the spec's ranges with one exception. A merchant notified on the day a Wednesday chargeback arrives, whose evidence is late, gets it on day 26 after the notification, because days 24 and 25 fall on the weekend. That is about 0.2% of disputes.
- B2: timing first. Draw accepted, never notified, no evidence or fight, and a fight becomes late evidence when its submission falls after `respond_by`. Simpler, but the stall shares and M6 miss their targets as above.

**C. The overall win rate.** With SRC-6.10's rates by category and task 23's category mix, the overall win rate is about 41%, not 45%. Fraud (30%) is a third of the disputes.

- **C1 (recommended):** keep the rates by category, which question 13 shows, and change SRC-6.10's overall to "about 41%". No acceptance check uses it.
- C2: multiply every rate by 1.11 to reach 45% (fraud 33%, processing_error 67%, …), changing the rates the spec lists.

**D. The shape of the table.**

- **D1 (recommended):** one row per dispute and round, with a column per case action's time. The rules about order and deadlines are checked within a row, task 25 adds rows for the later rounds, and tasks 26 and 27 turn the columns into notices and actions.
- D2: one row per case action, as the file has it. Closer to Source 8, but every timing rule then needs a self-join, and the outcome needs its own table anyway.

**E. Who handles a case.**

- **E1 (recommended):** one analyst per case, for every analyst action of all its rounds, as a queue assigns it.
- E2: an analyst drawn per action. Possible in a shared queue, but "time per step by analyst" then means nothing.

**F. The notification tail.** SRC-8.4 says the 5% tail happens "when the queue is backed up".

- **F1 (recommended):** 5% of cases, drawn on their own. Simple, and the median and the tail hold.
- F2: the tail on busy days (many notices in a day). Closer to the wording, but it needs a count per day across sale months, which run one at a time.

## Spec changes (with the code, if approved)

- SRC-6.4: add the amount to the probability's parts (decision A1).
- SRC-6.10: "about 41% overall" (decision C1).
- Plan: the code layout gains `dispute_rounds.py`, and task 24's line names it.

## Decisions made

Approved 2026-12-18, all as recommended:

- **A1:** the dispute probability grows with the sale's amount (weight × amount ÷ the segment's mean ticket); SRC-6.4 names it.
- **B1:** the outcome is drawn first, and its timing fitted to it.
- **C1:** the rates by category stay; SRC-6.10's overall becomes about 41%.
- **D1:** one row per dispute and round, a column per case action.
- **E1:** one analyst per case.
- **F1:** the 5% notification tail is drawn on its own.

### Found while coding

- The segment weight and the mean ticket are looked up together (`_SEGMENT_WEIGHTS_PER_DOLLAR`), so a sale of an unknown segment still stops the job with task 23's "no dispute weight" message.
- Only a fought dispute needs a win rate, so only a fought dispute of a category without one stops the job.
- The report reads steps that many rounds don't have, so it takes Eastern dates with a null-tolerant helper instead of `get_eastern_date`, which stops the job on a null.
- The plan's code layout gains `dispute_probability.py` too, which task 23 left out.

### Code review

`/code-review` on the branch's changes found one important finding. It was fixed, with the user's approval on 2026-12-18:

1. **A very large sale could get a probability above 1.** The amount factor had no upper bound. A $5,000 subscriptions sale is 143 times the segment's $35 mean ticket, so with a high tier and a large merchant factor its probability came to about 3.9. Such a sale is always disputed, but the month's calibration counted it as 3.9 expected disputes, so the month fell short of its M1 target. **Fixed:** an amount counts at most `MAX_AMOUNT_FACTOR` (10) times its segment's mean ticket, so the largest possible probability is about 0.6. The cap touches about 0.05% of sales, and the share under $25 doesn't move. Test: `test_add_dispute_probability_amount_factor_capped`.

## Result

- **Code:**
  - `DisputeRoundBuilder` in `business_rules/dispute_rounds.py`: the `dispute_rounds` table's first round (decision D1). It adds `respond_by`, the outcome drawn first with its stall step (decision B1), the case opened, one analyst per case (decision E1), the notification with its 5% tail (decision F1), the merchant's acceptance, the evidence and its submission, and the ruling with the win rates by category (decision C1). It also writes the "first round report".
  - `DisputeProbability`: the weight gains the sale's amount ÷ its segment's mean ticket, capped at `MAX_AMOUNT_FACTOR` (decision A1, review finding 1).
  - `BusinessCalendar.count_business_days` and `roll_to_business_day_within`; task 23's weekend roll now uses the latter.
  - Moved for reuse: `build_dispute_batch_ts` (public).
- **Spec:** SRC-6.4 names the amount; SRC-6.10's overall win rate is about 41%. **Plan:** `dispute_rounds.py` and `dispute_probability.py` in the code layout; task 24 ticked.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - rounds: 51 (task 23's 57 disputes fall to 51 with the amount factor)
  - expired by stall step: 2 never notified, 4 no evidence, 3 late evidence
  - won of fought by category: fraud 2/4, merchandise_not_received 3/6, not_as_described 0/3, subscription_cancelled 0/6, processing_error 5/7
  - respond_by 30 days after the notice: 51 (expected 51) ok
  - auto-accepted: 7 (expected 7) ok
  - merchant accepted: 9 (expected 6, range 0 to 16) ok
  - expired: 9 (expected 9, range 0 to 20) ok
  - fought: 26 (expected 28, range 16 to 41) ok
  - expired, no evidence: 4 (expected 5, range 0 to 11) ok
  - expired, late evidence: 3 (expected 3, range 0 to 8) ok
  - expired, never notified: 2 (expected 1, range 0 to 6) ok
  - won: 10 (expected 12, range 2 to 22) ok
  - fought evidence after the 20-day limit: 5 (expected 5, range 0 to 13) ok; the shares are tested on thousands of hand-made disputes
- **Tests:** 817 pass in CI (lint and unit tests, bundle validate and dbt build), with 99% line coverage (one line not covered). ruff, mypy and sqlfluff are clean. The rule coverage command finds tests for SRC-6.4, SRC-6.8, SRC-6.9, SRC-6.10, SRC-8.3, SRC-8.4, SRC-8.5, SRC-8.6, SRC-8.7, SRC-8.9, SRC-8.10, SRC-B.4 and SRC-C.4, and there are no unknown IDs.
- **`/code-review`:** one important finding, fixed (see Code review).
- **Not yet:** pre-arbitration and arbitration (task 25); the notifications (task 26); the case actions file (task 27); saving the rounds (task 29); M6 on the full run (task 31).
