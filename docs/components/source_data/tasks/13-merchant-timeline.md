# Task 13: Merchant timeline

**Status:** done · **PR:** [#42](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/42) · [Plan](../plan.md)

## Why this task is needed

Task 12 built each merchant as it is when it goes live. But a merchant changes over its life: Risk moves its tier, it closes, its category is corrected. The pipeline must keep that history (CLAUDE.md: "Keep history (SCD2 / event tables); never overwrite status or merchant attributes"), so reports can use the values that were true at the time of each sale. The merchants source (Source 9, task 14) delivers it as a daily change extract: one row per merchant created or changed that day, with all its current attributes (SRC-9.1).

This task builds that history: one row per **version** of each merchant, from its first record to its last change. Task 14 then only selects the columns and delivers the rows.

What the spec asks for, at 1% scale:

| Rule | What changes | How often |
| --- | --- | --- |
| SRC-9.5 | Risk tier, one step up or down; the reserve rate follows | Weekly review on Mondays, about 1% of merchants a week (≈ 3.5 changes a week) |
| SRC-9.3 | Status `active` → `closed` | About 0.9 closures a day, so the portfolio goes from ≈ 300 + 850 merchants to ≈ 400 live at the end |
| SRC-9.5 | Segment and MCC | About 5 merchants over the whole history |
| SRC-9.6 | Legal name: a typo fixed, nothing else changing (type 1) | About 10 merchants |
| SRC-9.8 | Any change reaches the extract 1 to 3 days after its `updated_at` | 2% of changes |
| SRC-9.7 | A new merchant's record arrives in the next morning's extract | Every new merchant |

The drifting merchants of SRC-B.2, Risk's late reaction to them and their suspensions are task 13b, which adds their versions to this table.

## Worked example

Merchant `mer_00412`, onboarded 2025-03-02 at medium tier. Its versions:

| updated_at (UTC) | extract_date | change_kind | risk_tier | reserve_rate | status | legal_name |
| --- | --- | --- | --- | --- | --- | --- |
| 2025-03-02 14:21:08 | 2025-03-02 | onboarding | medium | 0.0500 | active | Summit Makret LLC |
| 2025-06-09 15:02:44 | 2025-06-09 | tier_review | high | 0.1000 | active | Summit Makret LLC |
| 2025-08-20 18:40:31 | 2025-08-20 | name_correction | high | 0.1000 | active | Summit Market LLC |
| 2025-11-17 13:15:00 | **2025-11-19** | tier_review | medium | 0.0500 | active | Summit Market LLC |
| 2026-04-03 16:55:12 | 2026-04-03 | closure | medium | 0.0500 | closed | Summit Market LLC |

- Each row carries **all** the merchant's attributes at that moment, as the extract does (SRC-9.1). Only the changed one differs from the row before.
- 2025-06-09 and 2025-11-17 are Mondays: tier reviews (SRC-9.5).
- The onboarding record had a typo, fixed in August (SRC-9.6).
- The November review is backdated: it took effect on the 17th but reached the extract of the 19th (SRC-9.8).
- Task 14 delivers each row in the extract of its `extract_date`, arriving at 05:00 UTC the next day.

A merchant already live when payments start, such as `mer_00001` (onboarded 2021-07-04), gets one first row with `change_kind = initial_extract` and `extract_date` = the day before payments start (decision B).

## What will be built

### `business_rules/merchant_timeline.py`: `MerchantTimeline`

```python
timeline = MerchantTimeline(scenario, calendar, merchant_categories)
versions = timeline.build_versions(merchants)  # merchants: task 12's table
```

**Inputs**
- `scenario`: the window and seed.
- `calendar`: to place change times in US Eastern working hours on business days.
- `merchant_categories`: the seed's MCCs, for the category changes.
- `merchants` (to `build_versions`): task 12's table, one row per merchant.

**Output**: one row per version of each merchant.

| Column | Type | Meaning |
| --- | --- | --- |
| `merchant_id`, `legal_name`, `mcc`, `segment`, `risk_tier`, `reserve_rate`, `status`, `account_manager_id`, `contact_email`, `onboarding_date`, `updated_at` | as in SRC-9.2 | The merchant's attributes in this version, and when it took effect |
| `extract_date` | DATE | The day whose extract holds the row: `updated_at`'s US Eastern date (decision 7), 1 to 3 days later when backdated; the day before payments start for the initial extract |
| `change_kind` | STRING | Hidden: `initial_extract`, `onboarding`, `tier_review`, `closure`, `category_change` or `name_correction` |

**Steps.** `build_versions` first builds the **changes**, one row per change with only what it changes, then turns them into **versions**, carrying every attribute forward:

1. `_build_first_records`: one per merchant. `onboarding` for merchants onboarded from `payments_start`, `initial_extract` for those live before (decision B). Carries the starting attributes from task 12, with the typo when the merchant is one of the typo fixes.
2. `_build_closures`: each merchant draws its closing date (decision A); none if after `end_date`.
3. `_build_tier_reviews`: every Monday the merchant is live and active from `payments_start`, a draw picks 1% of merchants to move.
4. `_build_category_changes`: the 5 merchants (at 1%) with the lowest draw among those live at least 90 days get another MCC (decision C), on a business day while they are active.
5. `_build_name_corrections`: the 10 merchants (at 1%) with the lowest draw get their typo fixed 30 to 180 days after their first record, while active.
6. `_build_versions`: sorts each merchant's changes by `updated_at` and carries each attribute forward to the next change. The tier is a walk, one step at each review, so it is worked out with Spark's `aggregate` over each merchant's sorted reviews (decision D). The reserve rate follows the tier.
7. `_add_extract_dates`: 2% of changes (not first records) are backdated 1 to 3 days (SRC-9.8).

The counts of category changes and typo fixes scale with `scale` (5 and 10 at 1%, rounded half up); the review share and the closure rate are per merchant, so they scale by themselves.

**Change times.** Risk and KYC staff work US Eastern working hours on business days: reviews, category changes and typo fixes are placed with `BusinessCalendar.place_in_working_hours`. Onboarding and closures can happen any day, at a drawn time from 8:00 to 20:00 US Eastern (`build_utc_timestamp`). Every time is drawn from the merchant ID and the change, so the same seed gives the same history.

**After a closure**, a merchant has no other change: reviews, category changes and typo fixes are drawn only while it is active.

### The versions report: `summarize_versions`

Most counts above are random: their target is an average, not a promise. The report shows what a run actually generated next to what its own scenario expects, so a job run can be checked in its log (decision 8).

```python
report = timeline.summarize_versions(versions)  # task 29, on the saved table
report.write_to_log(logger)
```

```text
first records: 300 initial extract, 850 onboarding
closures: 728 (expected 740, range 685 to 795) ok
active at end: 422 (expected 410, range 355 to 465) ok
tier reviews: 423 (expected 436, range 353 to 519) ok
backdated changes: 30 (expected 23, range 4 to 42) ok
category changes: 5 (expected 5) ok
name corrections: 10 (expected 10) ok
```

- `summarize_versions(versions)` counts the versions in one aggregation and returns a `MerchantTimelineReport`: the first records, and one `CountCheck` per count (name, actual, expected, lowest and highest).
- **Expected values come from this run's own scenario**, at any scale and seed:
  - Closures: the sum over merchants of each one's chance of closing by `end_date`, `1 − e^(−0.0024 × days)`.
  - Active at end: merchants minus expected closures.
  - Tier reviews: 1% of the Mondays each merchant was reviewable.
  - Backdated changes: 2% of the changes other than first records.
- **The range** is expected ± 4 standard deviations, so a correct run falls outside it about 1 time in 15,000.
- **Category changes and name corrections are exact.** If fewer merchants qualify than the count asks for, `summarize_versions` raises `ValueError` (review finding 2).
- `write_to_log(logger)` writes each line at INFO, and a count out of its range at WARNING, marked `OUT OF RANGE`; the job goes on.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| `merchants` lacks a column of task 12's table | `KeyError: the table has no size_weight column; its columns are [...]` | `check_column_type`, for each column with its type |
| A category change has no MCC of another segment to move to | `ValueError: ...` | Not possible with the seed (every segment has MCCs, checked in task 12); `group_mccs_by_segment` is reused from `merchants.py` |
| Fewer category changes or name corrections than asked for (too few merchants qualify) | `ValueError: the versions have 4 category changes, expected 5; too few merchants qualify` | New, in `summarize_versions` |
| `versions` lacks a column the report needs | `KeyError: the table has no change_kind column; its columns are [...]` | `check_column_type` |

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `choose_weighted`), `BusinessCalendar` (`place_in_working_hours`, `build_utc_timestamp`, `roll_to_business_day`), `check_column_type`, and from `merchants.py`: `NAME_WORDS`, `group_mccs_by_segment` (made public), the tier's reserve rate (moved out of `_add_starting_risk_tier` into a shared `build_reserve_rate`), the column types (a new `MERCHANT_COLUMN_TYPES`, from which `MERCHANT_COLUMNS` is now derived), and the rounding of scaled counts (moved to `GenerationScenario.scale_count`, decision E).

**Not in this task:**
- Drifting merchants, their tier raise, suspensions and their closures: task 13b. It will exclude the drifting merchants from the random reviews and closures here and add their own changes; the version step (6) takes any changes, so it doesn't change.
- Writing the extract files: task 14.
- Logging the report in the job: task 29 calls `summarize_versions` on the saved versions table and `write_to_log`.
- Changes near the end of the window: a version whose extract arrives after `end_date` (the last day's extract, or a change backdated past it) stays in the table; task 11's `write_files` delivers only files arriving inside the window, so it is delivered by a run with a later window (review finding 1).

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-9.1 Grain | One row per version, a merchant changed twice in a day has two rows | Task 14: the files |
| SRC-9.3 Portfolio | ≈ 750 closures, ≈ 400 merchants live at the end | Task 31: the full run |
| SRC-9.4 Risk tier and reserve | The reserve rate follows every tier change | — |
| SRC-9.5 Changes (type 2) | Monday reviews, ≈ 1% a week, one step; 5 category changes | — |
| SRC-9.6 Corrections (type 1) | 10 typo fixes, nothing else changing | — |
| SRC-9.7 Late-arriving dimension | `extract_date` = onboarding's US Eastern date, so the record arrives the next morning | Task 14 |
| SRC-9.8 Backdated changes | 2% of changes, 1 to 3 days later | Task 14 |
| SRC-9.9 Initial extract | The 300 merchants live before payments start have one first record, dated the day before, with their onboarding time | Task 14 |
| SRC-C.4 Reproducibility | Same seed, same versions | Task 30 |

## Tests

### `tests/generator/business_rules/test_merchant_timeline.py`

`TestMerchantTimeline`, on the spec's scenario at 1% (2,316 versions), built once per module.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_versions_first_record_per_merchant` | Every merchant has one first record; `initial_extract` for the 300 live before payments start, dated the day before; `onboarding` for the 850 others, `extract_date` = the US Eastern date of `updated_at` | SRC-9.7, SRC-9.9 |
| `test_build_versions_carry_attributes_forward` | Each version differs from the one before only in what its change changes | SRC-9.1, SRC-9.6 |
| `test_build_versions_tier_reviews_on_mondays` | Reviews on Mondays in working hours, one tier step, ≈ 1% of active merchants a week (2 to 7 a week on average), reserve rate follows | SRC-9.4, SRC-9.5 |
| `test_build_versions_closures_match_portfolio` | 650 to 850 closures; 350 to 450 merchants active on `end_date`; nothing after a closure | SRC-9.3 |
| `test_build_versions_category_changes` | Exactly 5, each to an MCC of another segment, the segment following | SRC-9.5 |
| `test_build_versions_name_corrections` | Exactly 10; the first record's name has two adjacent letters swapped, the fix restores task 12's name, nothing else changes | SRC-9.6 |
| `test_build_versions_backdated_share` | 1% to 3% of changes backdated, each by 1 to 3 days; no first record backdated | SRC-9.8 |
| `test_build_versions_same_seed_same_rows` | Two builds give the same rows, every column compared; seed 43 gives other ones | SRC-C.4 |
| `test_build_versions_invalid_merchants_raises_error` | `merchants` without `size_weight`; `onboarding_date` as a string | — |
| `test_build_versions_unknown_name_word_raises_error` | A legal name whose first word is not in `NAME_WORDS` stops the job when a typo is built | — |
| `test_summarize_versions_counts_match_versions` | Each count equals the versions' own; every count is in its range on the spec's run; the log lines | SRC-9.3, SRC-9.5, SRC-9.6, SRC-9.8 |
| `test_summarize_versions_too_few_picks_raises_error` | The versions without their category changes | — |
| `test_summarize_versions_missing_column_raises_error` | `versions` without `change_kind` | — |

`TestMerchantTimelineReport`: `test_write_to_log_out_of_range_logs_warning` (a count above its range is logged at WARNING, the others at INFO).

`TestListTypoWords`: `test_list_typo_words_swaps_adjacent_different_letters` (`Summit` gives `Smumit`, `Sumimt`, `Summti`; SRC-9.6) and `test_list_typo_words_no_letters_to_swap_raises_error`.

### `tests/generator/test_scenario.py`

`test_scale_count_rounds_half_up` (500 at 1% gives 5, 500 at 0.1% gives 1, 499 at 0.1% gives 0; SRC-C.3) and `test_scale_count_invalid_count_raises_error` (negative, NaN, infinite).

## Decisions to make

**A. How closures are drawn.** The spec wants about 0.9 closures a day and about 400 merchants live at the end.

- **A1 (recommended):** every merchant has the same small chance of closing each day, 0.24%. Its closing date is drawn once, from the day it starts counting (`payments_start`, or its onboarding date if later), as an exponential waiting time. With 300 merchants at the start and one new a day, that gives ≈ 750 closures (0.88 a day) and ≈ 400 live at the end. Each merchant is drawn on its own, so it's one column expression.
- A2: close exactly 0.9 merchants a day, picked among those live that day. Matches the wording exactly, but each day depends on who closed before, which Spark can only do one day at a time.

**B. The first record of the merchants live when payments start.** The extract only holds merchants created or changed that day, and the history starts at `payments_start`. The 300 merchants onboarded before then would never be delivered.

- **B1 (recommended):** they are delivered once, in an **initial extract** dated the day before payments start (so it arrives at 05:00 on `payments_start`), each row with its real onboarding time as `updated_at`. That's how a KYC system's first full load looks. The spec gets a new rule, **SRC-9.9 Initial extract**.
- B2: their first record takes `payments_start` as `updated_at`. No new rule, but the version history then claims they changed on that day, and their real onboarding time is lost from `updated_at`.

**C. What a category change does.**

- **C1 (recommended):** the merchant moves to an MCC of **another segment**, so the segment changes too (for example a retailer that becomes mostly e-commerce). Segment-level reports then show why type 2 history matters.
- C2: a new MCC within the same segment. The segment never changes, so SRC-9.5's "segment … change rarely" would never happen.

**D. A tier review at the lowest or highest tier.** "Move one tier up or down" can't go below low or above high.

- **D1 (recommended):** at low the move is up, at high it is down; at medium, up or down with equal chance. Every picked merchant moves, so ≈ 1% a week change. Needs the tier walk (step 6).
- D2: the direction is drawn 50/50 for everyone, and a move past the end is dropped. Simpler, but fewer than 1% change, and the tier still has to be worked out step by step.

**E. Where `_round_half_up` goes.** Task 12 has it in `merchants.py`; this task needs it too (the counts of category changes and typo fixes). CLAUDE.md asks for one shared place.

- **E1 (recommended):** a method of the scenario, `GenerationScenario.scale_count(full_scale_count)`, which returns a full-scale count times `scale`, rounded half up (500 category changes at full scale → 5 at 1%). Both modules call it, and the scaling rule lives next to `scale`. It isn't a check, so `core/checks.py` is the wrong place.
- E2: a new module `core/counts.py` with `round_half_up`. One more module for one function.

## Decisions made

1. **Split (approved):** the drifting merchants, Risk's reaction and suspensions move to a new task 13b; the plan says so.
2. **A1:** closures come from a daily closing chance of 0.24%, drawn once per merchant as an exponential waiting time from `payments_start` or its onboarding date.
3. **B1:** the merchants live before payments start come in an initial extract dated `payments_start` − 1, each row keeping its real onboarding `updated_at`. New spec rule SRC-9.9 Initial extract (wording approved).
4. **C1:** a category change moves the merchant to an MCC of another segment; the segment follows.
5. **D1:** at a tier review, low moves up, high moves down, medium moves up or down 50/50.
6. **E1:** `GenerationScenario.scale_count(full_scale_count)` rounds scaled counts half up; `merchants.py` uses it in place of `_round_half_up`.
7. **Extract date in US Eastern time (found while coding):** `extract_date` is the US Eastern date of `updated_at`, not its UTC date. Changes happen from 8:00 to 20:00 Eastern, and from 19:00 EST (20:00 EDT) the UTC date is already the next day: those merchants would arrive two mornings later, against SRC-9.7, and an initial extract row could have an `updated_at` after its extract date. The extract closes at Eastern midnight (04:00 or 05:00 UTC), so its 05:00 UTC arrival comes after every row in it. No spec rule changes.

8. **Versions report, R1 (asked for after the review):** `summarize_versions` reports each count with its expected value and a ± 4 standard deviation range. A shortfall in the exact counts (category changes, name corrections) raises `ValueError`; a random count out of its range is logged as a warning and the job goes on. Task 29 logs it.

## Result

- `business_rules/merchant_timeline.py`: `MerchantTimeline` with `build_versions` and `summarize_versions`, `MerchantTimelineReport` and `CountCheck`, and `list_typo_words`. 100% covered.
- On the spec's run at 1%: 2,316 versions; 300 initial extract and 850 onboarding records; 728 closures (expected 740); 422 merchants active at the end; 423 tier reviews (expected 436); 5 category changes; 10 typo fixes; 30 backdated changes (expected 23). Every count is in its range.
- Spec: new rule SRC-9.9 Initial extract.
- `GenerationScenario.scale_count` replaces `_round_half_up` and rounds a half up exactly with `Decimal` (review finding).
- `merchants.py` now shares `MERCHANT_COLUMN_TYPES`, `build_reserve_rate` and `group_mccs_by_segment`.
- Tests: 17 in `test_merchant_timeline.py`, 2 new in `test_scenario.py`; 453 tests pass. CI green on PR #42.
