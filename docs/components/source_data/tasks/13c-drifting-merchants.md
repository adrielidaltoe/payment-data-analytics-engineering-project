# Task 13c: Drifting merchants

**Status:** spec, waiting for approval · **PR:** — · [Plan](../plan.md)

## Why this task is needed

Risk's main question is "which merchants are heading for Visa's 1.5% limit, and did we see it early?" (business context, question 6; metrics M3 and M5). The data can only answer it if some merchants actually drift: their dispute rate climbs over a few months, crosses the 0.75% watch line, and Risk reacts, late. SRC-B.2 asks for that:

- About 5% of merchants get a dispute rate that grows over 60 to 120 days.
- They are picked among merchants with at least 200 settled sales per 30 days, so M3 doesn't label them low volume and they show up in M5.
- Risk raises their tier 30 to 60 days after they reach 0.75%.
- A third of them end up suspended and then closed.
- Targets at the end of the window: about 10 merchants in the M5 watch band (0.75% ≤ M3 < 1.5%), and 3 merchants reaching the band above Visa's limit (M3 ≥ 1.5%) in the last quarter.

The disputes themselves come in task 23. This task plans each drift, as a **planned dispute rate** day by day, and adds Risk's reaction to the merchant changes, which task 13b's version builder turns into versions.

**The merchants come first, the disputes follow (decision 1).** The payments and disputes need the merchant versions: a suspended merchant sells nothing, and a dispute's probability depends on the tier (SRC-6.4). So Risk's reaction can't wait for the disputes generated. It is scheduled from the planned rate, and task 23 then generates disputes that follow the plan. M3 counts disputes when they are received, some weeks after the sale, so each reaction is shifted by `DISPUTE_DELAY_DAYS` (30): in the data, Risk reacts about 30 to 60 days after M3 reaches 0.75%, give or take a few weeks per merchant.

## Worked example

`mer_00733` is a retailer with a large size weight. Its drift, with the recommended options:

| Day | What happens | Planned dispute rate | Version |
| --- | --- | --- | --- |
| 2026-03-10 | Drift starts | 0.40% | — |
| 2026-04-18 | The rate crosses the 0.75% watch line | 0.75% | — |
| 2026-06-08 | The rate peaks, 90 days after the start | 1.20% | — |
| 2026-07-02 | Risk raises its tier, 30 + 45 days after the crossing; the rate starts falling back | 1.20% | `drift_tier_raise`: medium → high, reserve 5% → 10% |
| 2026-09-30 | Back to normal, 90 days later | 0.40% | — |

`mer_00910` is in the third whose rate goes past Visa's limit:

| Day | What happens | Planned dispute rate | Version |
| --- | --- | --- | --- |
| 2026-05-01 | Drift starts, towards a peak of 2.00% | 0.40% | — |
| 2026-05-18 | Crosses 0.75% | 0.75% | — |
| 2026-06-25 | Crosses 1.5% | 1.50% | — |
| 2026-07-20 | The rate peaks, 80 days after the start, and stays there | 2.00% | — |
| 2026-07-27 | Risk raises its tier, 30 + 40 days after the 0.75% crossing | 2.00% | `drift_tier_raise` |
| 2026-08-17 | Suspended, 20 days after the later of the raise and the 1.5% crossing + 30 days, moved to Monday | 2.00% | `suspension`: status `suspended` |
| 2026-10-01 | Closed, 45 days later | — | `closure`: status `closed` |

## What will be built

In short:

1. Pick the drifting merchants.
2. Plan each one's story as a few dates and a peak rate.
3. Apply the drifts to the merchant changes: add Risk's reactions, and remove the ordinary changes that would get in the way.
4. Teach the version builder the tier raise.
5. Report the counts in the job log.

The disputes themselves are not built here: task 23 reads the plans and makes each merchant's disputes follow its planned rate.

### 1. Pick the drifting merchants

About 5% of the merchants drift: 58 at 1% (`scale_count`). Each must:

- be among the larger merchants: size weight in the top 20% (decision A), so it has enough sales to count in M3 and M5;
- have been live for at least 30 days before its drift starts;
- have no ordinary closure before its drift ends (decision F).

The pick takes exactly 58 among the eligible merchants, using `pick_merchants` (task 13b), so the count is exact, not random.

### 2. Plan each story: `business_rules/merchant_drift.py`, `MerchantDrift`

```python
merchant_plans = timeline.build_merchant_plans(merchants)
ordinary_changes = timeline.build_changes(merchant_plans)

drift = MerchantDrift(scenario, calendar)
drift_plans = drift.build_drift_plans(merchant_plans)  # task 23 reads them too
changes = drift.apply_drifts(ordinary_changes, drift_plans)
drift.summarize_drift_plans(drift_plans).write_to_log(logger)

versions = version_builder.build_versions(changes)
```

The timeline knows nothing about drifts, and the version builder nothing about plans: everything about drifts is in this module.

The planned dispute rate (decision B) starts at 0.40% (`DRIFT_START_RATE`, about the portfolio's rate) and climbs in a straight line for 60 to 120 days to a peak. Then there are two stories:

- **Two thirds peak at 0.9% to 1.4%.** They cross the 0.75% watch line, and Risk raises their tier. After the later of the peak and the raise, the rate falls back to normal over 60 to 120 days, as if the merchant fixed its problem (decision C).
- **One third peak at 1.6% to 2.4%, past Visa's limit.** Risk raises their tier, suspends them 14 to 30 days after the later of the raise and the 1.5% crossing, and closes them 30 to 60 days after that (decision D).

Drifts start more often later in the window: the start density grows in a straight line from `payments_start` + 30 days to `end_date` (decision C), in step with the rising portfolio rate of SRC-B.1.

Each reaction comes `DISPUTE_DELAY_DAYS` (30) later than the planned crossing alone would give, because a dispute arrives some weeks after its sale (decision 1). Reactions fall on business days.

**Input:** the merchant plans from task 13b's `build_merchant_plans` (`merchant_id`, `onboarding_date`, `size_weight`, `live_from`, `closure_date`, `active_until`).

**Output:** one row per drifting merchant, a hidden table (no source delivers it):

| Column | Type | Meaning |
| --- | --- | --- |
| `merchant_id` | STRING | The drifting merchant |
| `drift_start_date` | DATE | The planned rate starts climbing from 0.40% |
| `peak_date` | DATE | It reaches its peak, 60 to 120 days later |
| `peak_dispute_rate` | DECIMAL(5,4) | 0.0090 to 0.0140, or 0.0160 to 0.0240 past the limit |
| `watch_line_date` | DATE | The planned rate crosses 0.75% |
| `limit_date` | DATE | It crosses 1.5%; null if it never does |
| `tier_raise_date` | DATE | Risk raises the tier: `DISPUTE_DELAY_DAYS` + 30 to 60 days after `watch_line_date` |
| `suspension_date` | DATE | Null, or 14 to 30 days after the later of `tier_raise_date` and `limit_date` + `DISPUTE_DELAY_DAYS` |
| `drift_closure_date` | DATE | Null, or 30 to 60 days after the suspension |
| `recovery_end_date` | DATE | For the others, the day the rate is back to 0.40%, 60 to 120 days after the later of the peak and the tier raise |

On any day, the planned rate is the straight line between these points. Before `drift_start_date` and after `recovery_end_date`, the merchant has its normal rate.

**Steps:**

1. `_add_drift_dates`: for every merchant, draws a drift start, a ramp length and a peak rate, and works out the other dates.
2. `_pick_drifting_merchants`: keeps the 58 picked as in step 1 above.

**Report:** `summarize_drift_plans` returns a `CountReport` (task 13b), titled "merchant drift report", with:

- drifting merchants (exact);
- past the limit (random, a third of the drifting merchants);
- in the planned watch band on `end_date` (target about 10);
- crossing 1.5% in the last quarter (target about 3).

The last two ranges come from the simulation below.

### 3. Apply the drifts to the changes: `apply_drifts`

`apply_drifts(ordinary_changes, drift_plans)` takes the timeline's changes and returns all the changes, ready for the version builder:

1. **Removes** the ordinary tier reviews from each drift's start to its end (the recovery end, or the closure), so a random review doesn't undo Risk's raise (decision F).
2. **Removes** a suspended merchant's ordinary closure: its drift closure replaces it (decision F).
3. **Adds** Risk's reactions, placed in working hours on business days:
   - `drift_tier_raise`: `tier_move` = `raise`;
   - `suspension`: `status` = `suspended`;
   - the drift closure, as a `closure`: `status` = `closed`.

Category changes and typo fixes stay as they are.

### 4. The tier raise: task 13b's changes format and version builder

- In `merchant_changes.py`: `ChangeKind` gains `drift_tier_raise` and `suspension`, and `TierMove` gains `raise`.
- In `merchant_versions.py`: the tier walk applies `raise` as one step up, capped at high.
- **A change that sets nothing new writes no version.** A raise for a merchant already at high changes nothing, so it is dropped (decision E). This is a general rule of the builder: it doesn't need to know what a drift is.
- `summarize_versions` adds the drift tier raises actually written, so the report shows how many were dropped.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| `merchant_plans` lacks a column `build_drift_plans` needs | `KeyError: the table has no size_weight column; ...` | `check_column_type` |
| `ordinary_changes` or `drift_plans` lacks a column `apply_drifts` needs | `KeyError: the table has no ... column; ...` | `check_column_type` |
| Fewer eligible merchants than the drifting count | `ValueError: the plans have 55 drifting merchants, expected 58; too few merchants qualify` | `summarize_drift_plans`, as task 13's check for exact counts |

**Reuses:** `RandomValueGenerator`, `BusinessCalendar.roll_to_business_day` and `place_in_working_hours`, `GenerationScenario.scale_count`, `check_column_type`, `SIZE_SPREAD` (for the top-20% size weight), `pick_merchants`, `core/count_report.py` and `merchant_changes.py` (task 13b).

**Not in this task:** the disputes that follow the planned rate (task 23), and the check that drifting merchants really have 200 or more settled sales per 30 days (task 15, once payments exist).

## How the numbers were chosen

A simulation of 4,000 runs of 58 drifting merchants on the spec's window, with Risk's reactions shifted by `DISPUTE_DELAY_DAYS`:

| Option | In the watch band on `end_date` | Past 1.5% in the last quarter |
| --- | --- | --- |
| **C1: rising start density, recovery right after the raise or peak (recommended)** | **11.8** | **3.7** |
| C2: even start density, 60 to 120 days at the peak before recovering | 11.0 | 2.1 |
| C3: no recovery, even density | about 25 (before ordinary closures) | 2.2 |

Targets: 10 and 3.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-B.2 Drifting merchants | Picked among large merchants, 5%; planned rate over 60 to 120 days; tier raise 30 to 60 days after 0.75%; a third suspended then closed; planned watch band and limit counts | Task 15: 200+ sales per 30 days. Task 23: disputes follow the plan. Task 31: M5 on the full run |
| SRC-9.5 Changes (type 2) | Status moves to `suspended` and `closed` | — |
| SRC-B.6 Status changes over months | Tier and status changes of drifting merchants | — |

## Tests

### `tests/generator/business_rules/test_merchant_drift.py`

`TestMerchantDrift`, on the spec's scenario at 1%, built once per module.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_drift_plans_picks_large_merchants` | 58 merchants, all in the top 20% by size weight, each live for 30 days before its drift and with no ordinary closure before it ends | SRC-B.2 |
| `test_build_drift_plans_dates_in_order` | Ramp of 60 to 120 days; watch line, limit and peak dates on the straight line; tier raise `DISPUTE_DELAY_DAYS` + 30 to 60 days after the watch line, on a business day; suspension and closure gaps | SRC-B.2 |
| `test_build_drift_plans_third_past_limit` | 12 to 27 past-limit merchants (a third of 58, ± 2 standard deviations; the seed is fixed), each suspended then closed; the others recover | SRC-B.2 |
| `test_build_drift_plans_targets` | Planned watch band on `end_date` 4 to 17; past 1.5% in the last quarter 1 to 8 | SRC-B.2 |
| `test_build_drift_plans_same_seed_same_rows` | Same seed, same plans; seed 43, other ones | SRC-C.4 |
| `test_build_drift_plans_missing_column_raises_error` | Without `size_weight` | — |
| `test_apply_drifts_adds_reactions` | Each drifting merchant has a raise, and its suspension and closure when planned, on business days in working hours | SRC-B.2, SRC-9.5 |
| `test_apply_drifts_pauses_ordinary_changes` | No ordinary review during a drift; a suspended merchant has only its drift closure; other changes untouched | SRC-B.2 |
| `test_apply_drifts_missing_column_raises_error` | `drift_plans` without `tier_raise_date` | — |
| `test_summarize_drift_plans_counts_match_plans` | The four lines count what the plans hold, each in its range | SRC-B.2 |

### Additions to `test_merchant_versions.py` (task 13b)

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_versions_tier_walk` (extended) | A raise moves one step up, capped at high; the reserve follows | SRC-9.4, SRC-B.2 |
| `test_build_versions_change_without_effect_dropped` | A raise at high writes no version | SRC-9.1 |
| `test_build_versions_carry_attributes_forward` (extended) | A suspension changes only the status | SRC-9.1, SRC-9.5 |

## Decisions to make

**A. How to know a merchant has 200 settled sales per 30 days before payments exist (task 15).**

- **A1 (recommended):** pick among merchants whose size weight is in the top 20% (`e^(0.8416 × SIZE_SPREAD)` ≈ 2.94 and above, a fixed threshold, so no ranking is needed).
  - At the spec's volumes (4,530 captures a day, about 400 active merchants, mean weight 2.27), they expect about 440 sales per 30 days, more than twice the 200.
  - Scale doesn't change it: merchants and payments shrink together.
  - Task 15's tests will check the 200.
- A2: pick them in task 23, once payments exist. Then the merchant versions would depend on the payments, which the plan rules out.

**B. What the drift plans.**

- **B1 (recommended):** a **planned dispute rate**: a straight line from 0.40% (about the portfolio rate) up to the peak, and back down. The dates of crossing 0.75% and 1.5% are then known here, so Risk's reaction can be scheduled now. Task 23 makes the merchant's disputes follow it.
- B2: a factor that multiplies the merchant's normal probability (the spec's wording, "a dispute factor"). The crossing dates would depend on each merchant's normal rate, which only task 23 knows, so the reaction couldn't be scheduled here.

**C. What happens to the two thirds that are not suspended, and when drifts start.** The spec doesn't say. A merchant that stays at its peak forever stays on the watch list forever, which gives far more than 10 at the end (simulation, C3).

- **C1 (recommended):** after the later of its peak and the tier raise, the rate falls back to normal over 60 to 120 days (the warned merchant fixes its problem). Drift starts become more frequent over time, in step with SRC-B.1's rising portfolio rate. Simulated: 11.8 in the watch band at the end, 3.7 past the limit in the last quarter.
- C2: drifts start evenly over the window, and the rate stays at its peak for 60 to 120 days before falling back. Simulated: 11.0 and 2.1, short of the 3.
- C3: no recovery. Fewer drifting merchants would be needed (about 15), against the spec's 5%.

**D. Who is suspended.**

- **D1 (recommended):** the third whose rate goes past Visa's limit: each drifting merchant has a one-in-three chance of a peak of 1.6% to 2.4%, then it is suspended 14 to 30 days after the later of the tier raise and the 1.5% crossing (+ `DISPUTE_DELAY_DAYS`), and closed 30 to 60 days later. The others peak at 0.9% to 1.4%. The merchants past the limit are then the ones Risk shuts down, as the business context's "last resort" describes.
- D2: a random third, whatever its peak. A merchant that never neared 1.5% could be closed while one past it stays open.

**E. A tier raise for a merchant already at high.**

- **E1 (recommended):** it keeps high, and no version is written (nothing changed). The report counts the raises actually written.
- E2: pick only merchants below high. The tier when the drift starts is only known after the tier walk, so the pick would depend on it.

**F. Ordinary changes during a drift.**

- **F1 (recommended):**
  - No ordinary tier review from the drift start until its end (the recovery end, or the closure).
  - A merchant is eligible only if its ordinary closure, if any, falls after its drift ends.
  - A suspended merchant's ordinary closure is dropped; the drift closure replaces it.

  Category changes and typo fixes stay as they are.
- F2: keep the ordinary reviews and closures. A random review could undo Risk's raise the next Monday, and a merchant could close mid-drift before it reaches the watch line.

**G. Spec change.** SRC-B.2 would gain what C and D decide. Proposed wording, to add after "…end up suspended and then closed.":

> The drift is a planned dispute rate rising in a straight line from 0.40% to a peak of 0.9% to 1.4%, or 1.6% to 2.4% for the third that goes past Visa's limit. Drift starts become more frequent over the window. Merchants past the limit are suspended 14 to 30 days after the later of the tier raise and their 1.5% crossing, then closed 30 to 60 days later. The others recover after the later of their peak and the tier raise, back to their normal rate over 60 to 120 days.

## Decisions made

1. **Risk reacts to the planned rate (option 1 of three, approved).** The tier raise, suspension and drift closure are scheduled from the planned dispute rate, before payments and disputes exist, so those are generated to match: no sales after a suspension, the reserve following the tier. Each reaction is shifted by `DISPUTE_DELAY_DAYS` = 30, the typical days from sale to dispute, which task 23 must keep to. Rejected: raising the tier from the generated disputes (a rolling M3 in the generator, SRC-6.4 without the tier, the plan reordered), and deriving the suspension too (payments after it, and all that follows from them, would have to be removed). **Risk for task 31:** measure, on the full run, the gap between each drifting merchant's M3 reaching 0.75% and its tier raise; adjust `DISPUTE_DELAY_DAYS` if it falls outside about 30 to 60 days.
2. **Shared report and pick (approved).** `CountCheck`, the report and its check builders move to `core/count_report.py`, and `_pick_merchants` to `business_rules/merchants.py` as `pick_merchants`, since the drift step uses them too. Each step builds its own `CountReport`. Done in task 13b.
3. **The drift owns its overrides (approved).** The timeline builds the ordinary changes from the merchant plans only; `apply_drifts` removes what the drift replaces and adds Risk's reactions; the version builder turns any changes into versions. The split itself is task 13b, before this task.

## Result

—
