# Task 13b: Split the merchant timeline

**Status:** done · **PR:** [#43](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/43) · [Plan](../plan.md)

## Why this task is needed

Task 13's `MerchantTimeline` does two jobs in one class:

- It plans what happens to each merchant: when it closes, which Mondays Risk reviews it, who gets a category change or a typo fix.
- It turns those events into SCD2 versions: sorting them, carrying every attribute forward, walking the tier, and working out the extract dates.

Task 13c (drifting merchants) adds a second planner, whose events must go through the same versions step. With both jobs in one class, the drift would have to be planned inside the timeline. This task splits them, without changing what is generated:

- **The planners** (the timeline now, the drift in task 13c) each turn their plans into **changes**: one row per event, holding only what it sets.
- **The version builder** turns any changes into versions. It knows nothing about plans or drifts.
- **The changes format** (its columns, the change names and the tier moves) lives in a module of its own, which both sides import. Dependencies follow the order of the steps: no planner imports anything from the builder.

It also moves the report and the pick of task 13 to shared modules, since task 13c uses them too.

**Nothing generated changes:** the same seed gives the same versions, row for row, as task 13.

## How the pieces fit

```python
timeline = MerchantTimeline(scenario, calendar, merchant_categories)
merchant_plans = timeline.build_merchant_plans(merchants)  # merchants: task 12's table
changes = timeline.build_changes(merchant_plans)
timeline.summarize_changes(changes).write_to_log(logger)

version_builder = MerchantVersionBuilder(scenario, calendar)
versions = version_builder.build_versions(changes)
version_builder.summarize_versions(versions).write_to_log(logger)
```

Task 13c will slot in between: `drift.apply_drifts(changes, drift_plans)` changes the list of changes before the version builder runs.

For one merchant, the changes and the versions they give:

| updated_at | change_kind | The change sets | The version holds |
| --- | --- | --- | --- |
| 2025-03-02 14:21 | `onboarding` | every attribute, tier `medium` | everything, tier `medium`, reserve 5% |
| 2025-06-09 15:02 | `tier_review` | `tier_move` = `review`, a direction draw | the same, tier `high`, reserve 10% |
| 2025-08-20 18:40 | `name_correction` | `legal_name` | the same, the fixed name |
| 2026-04-03 16:55 | `closure` | `status` = `closed` | the same, status `closed` |

## What will be built

### 1. `business_rules/merchant_timeline.py`: `MerchantTimeline`, the ordinary life of a merchant

Keeps the planning half of task 13's code, split into two public methods.

**`build_merchant_plans(merchants)`.** Input: task 12's table. Output: one row per merchant, task 12's columns plus:

| Column | Type | Meaning |
| --- | --- | --- |
| `live_from` | DATE | The day its history starts: `payments_start` or its onboarding |
| `closure_date` | DATE | Its ordinary closure; null if after `end_date` |
| `active_until` | DATE | The first day it is no longer active: its closure date, or the day after `end_date` |
| `category_change_date` | DATE | Null, or the day of its category change |
| `name_correction_date` | DATE | Null, or the day its typo is fixed |

Steps, as in task 13: `_check_merchants`, `_add_live_period`, `_add_category_change_dates`, `_add_name_correction_dates`.

**`build_changes(merchant_plans)`.** Output: the changes table (below), from `_build_first_records`, `_build_tier_reviews`, `_build_category_changes`, `_build_name_corrections` and `_build_closures`, unchanged. Task 13c's drift plans need `merchant_plans` too, which is why it is a public step of its own.

**`summarize_changes(changes)`.** Returns the part of task 13's report the timeline knows: first records, closures, active at end, tier reviews, category changes and name corrections, each with its expected value and range as in task 13.

Keeps: the closure, review, category change and name correction constants; `list_typo_words`; `_build_typo_name`; `_build_mondays`; `_is_reviewable`.

### 2. `business_rules/merchant_changes.py` (new): the changes format

The agreement between the planners and the builder. It holds no logic:

```text
merchant_timeline.py ──┐
merchant_drift.py ─────┼──> merchant_changes.py
merchant_versions.py ──┘
```

- `ChangeKind`: the change names, moved from task 13. Their order is the order of two changes at the same `updated_at`.
- `TierMove`: `review` (task 13c adds `raise`).
- `CHANGE_COLUMN_TYPES`: the columns of the changes table and their types, below. The builder checks its input against it; the planners' tests check their output against it.

### 3. `business_rules/merchant_versions.py` (new): `MerchantVersionBuilder`, from changes to versions

```python
version_builder = MerchantVersionBuilder(scenario, calendar)
versions = version_builder.build_versions(changes)
```

**Input, the changes table** (`CHANGE_COLUMN_TYPES`): one row per change, holding only what it sets; the rest is null.

| Column | Type | Set by |
| --- | --- | --- |
| `merchant_id` | STRING | every change |
| `updated_at` | TIMESTAMP | every change |
| `change_kind` | STRING | every change: a `ChangeKind` |
| `legal_name`, `mcc`, `segment`, `status`, `account_manager_id`, `contact_email` | STRING | the first record, and the changes that set them |
| `onboarding_date` | DATE | the first record |
| `risk_tier` | STRING | the first record: the starting tier |
| `tier_move` | STRING | a tier change: a `TierMove`; `review` is task 13's walk: to medium from low or high, from medium up or down by the draw |
| `tier_move_draw` | DOUBLE | a tier change: the direction draw |

Task 13c adds `raise` (one step up, capped at high) to `tier_move`.

**Output:** the versions, `VERSION_COLUMNS`, exactly as in task 13.

**Steps,** moved from task 13: `_check_changes` (new: the columns of `CHANGE_COLUMN_TYPES` and their types), `_build_versions` (sort, carry forward, tier walk, reserve rate) and `_add_extract_dates` (US Eastern date, initial extract, 2% backdated).

**`summarize_versions(versions)`.** Returns the part of the report the builder knows: backdated changes, with its expected value and range as in task 13.

Moves here from task 13, as only the builder uses them: `VERSION_COLUMNS` (the output's columns), `RISK_TIERS` (the tiers in walk order), the backdating constants (2%, 1 to 3 days) and `_move_tier_level` (one step of the walk).

### 4. `core/count_report.py` (new): the reports

- `CountCheck`, unchanged.
- `CountReport`: a title, info lines and count checks, with `list_lines` and `write_to_log` as before. Replaces `MerchantTimelineReport`.
- `build_exact_count_check`, `build_random_count_check`, `build_share_count_check`: task 13's private helpers, made public.
- `REPORT_RANGE_STANDARD_DEVIATIONS`.

The log of a run is the same lines as task 13's, under two titles:

```text
merchant changes report
first records: 300 initial extract, 850 onboarding
closures: 728 (expected 740, range 685 to 795) ok
active at end: 422 (expected 410, range 355 to 465) ok
tier reviews: 423 (expected 436, range 353 to 519) ok
category changes: 5 (expected 5) ok
name corrections: 10 (expected 10) ok
merchant versions report
backdated changes: 30 (expected 23, range 4 to 42) ok
```

### 5. `business_rules/merchants.py`: `pick_merchants`

Task 13's `_pick_merchants`, as a function that takes the `RandomValueGenerator`. It picks **exactly N** merchants at random for a rare change:

1. Keeps only the eligible merchants.
2. Gives each a random number from its merchant ID and the change's name, the same on every run.
3. Sorts by that number, the ID breaking ties, and keeps the first N.
4. Adds a date column: the change date for the picked merchants, null for the others.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| `merchants` lacks a column of task 12's table | `KeyError: the table has no size_weight column; ...` | `check_column_type`, as in task 13 |
| `merchant_plans` lacks a column `build_changes` needs | `KeyError: the table has no closure_date column; ...` | `check_column_type`, new call |
| `changes` lacks a column of `CHANGE_COLUMN_TYPES`, or has another type | `KeyError` / `TypeError` | `check_column_type`, new call |
| Too few category changes or name corrections | `ValueError: the changes have 4 category changes, expected 5; too few merchants qualify` | Task 13's, now in `summarize_changes` |
| A change has a `change_kind` the builder doesn't know | `SparkRuntimeException: unknown change kind: suspension`, when Spark computes the versions | New (decision 6) |
| A first record has no `risk_tier`, or one not in `RISK_TIERS` | `SparkRuntimeException: unknown starting risk tier: High` | New (decision 6) |
| A change other than a first record sets `risk_tier` | `SparkRuntimeException: only a first record sets risk_tier, got it on a tier_review` | New (decision 6) |
| A tier move the builder doesn't know, or one without a draw | `SparkRuntimeException: unknown tier move: jump` / `tier move without a draw: review` | New (decision 6) |
| `versions` lacks a column the builder's report needs | `KeyError: the table has no extract_date column; ...` | Task 13's report check, now in `summarize_versions` |

**Reuses:** all of task 13's code, moved, not rewritten; `check_column_type`.

**Not in this task:** anything about drifts (task 13c); logging the reports in the job (task 29).

## Rules covered

No new rule. Every rule task 13 covers stays covered by the same checks, now in the tests of the module that does the work.

## Tests

**Proof of no change:** before the refactor, the versions of the spec's run (seed 42, 1%) are saved to a scratch file; after it, the new chain must give the same rows. This check runs once, during the task; the file is not committed. The tests below keep every assertion of task 13.

### `tests/generator/business_rules/test_merchant_timeline.py`

`TestMerchantTimeline`, on the spec's scenario at 1%, checking the plans and the changes.

| Test | From task 13's | Rules |
| --- | --- | --- |
| `test_build_changes_first_record_per_merchant` | `test_build_versions_first_record_per_merchant` (without the extract dates) | SRC-9.7, SRC-9.9 |
| `test_build_changes_set_only_their_columns` | New (decision 6): the output has exactly the `CHANGE_COLUMN_TYPES` columns, and each change sets only its own | SRC-9.1 |
| `test_build_changes_tier_reviews_on_mondays` | `..._tier_reviews_on_mondays` (the share and the timing; the tier step moves to the builder) | SRC-9.5 |
| `test_build_changes_closures_match_portfolio` | `..._closures_match_portfolio` | SRC-9.3 |
| `test_build_changes_category_changes` | `..._category_changes` | SRC-9.5 |
| `test_build_changes_name_corrections` | `..._name_corrections` | SRC-9.6 |
| `test_build_changes_same_seed_same_rows` | `..._same_seed_same_rows`, on the changes | SRC-C.4 |
| `test_build_merchant_plans_invalid_merchants_raises_error` | `..._invalid_merchants_raises_error` | — |
| `test_build_changes_missing_column_raises_error` | new: `merchant_plans` without `closure_date` | — |
| `test_build_changes_unknown_name_word_raises_error` | `..._unknown_name_word_raises_error` | — |
| `test_summarize_changes_counts_match_changes` | `test_summarize_versions_counts_match_versions`, without backdating | SRC-9.3, SRC-9.5, SRC-9.6 |
| `test_summarize_changes_too_few_picks_raises_error` | `test_summarize_versions_too_few_picks_raises_error` | — |
| `test_summarize_changes_missing_column_raises_error` | `test_summarize_versions_missing_column_raises_error` | — |

`TestListTypoWords`: unchanged.

### `tests/generator/business_rules/test_merchant_versions.py` (new)

`TestMerchantVersionBuilder`. The first three tests use a few hand-made changes, so they are exact; the others use the spec's run.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_versions_carry_attributes_forward` | The SRC-9.2 columns, then `extract_date` and `change_kind`; each version differs from the one before only in what its change sets | SRC-9.1, SRC-9.2, SRC-9.6 |
| `test_build_versions_tier_walk` | A review moves one step: medium from low and high, up or down from medium by the draw; the reserve follows | SRC-9.4, SRC-9.5 |
| `test_build_versions_same_time_in_change_kind_order` | Two changes at the same `updated_at` come in `ChangeKind` order | SRC-9.1 |
| `test_build_versions_extract_dates` | Initial extract: the day before payments start; onboarding: the US Eastern date of `updated_at` | SRC-9.7, SRC-9.9 |
| `test_build_versions_backdated_share` | Task 13's, on the spec's run | SRC-9.8 |
| `test_build_versions_same_seed_same_rows` | Task 13's, on the spec's run | SRC-C.4 |
| `test_build_versions_invalid_change_values_raises_error` | New (decision 6): a review setting `risk_tier`, a `tier_move` of `jump`, a review without a draw, a `change_kind` of `suspension` | — |
| `test_build_versions_unknown_starting_tier_raises_error` | New (decision 6): a first record with a null tier, or `High` | — |
| `test_build_versions_invalid_changes_raises_error` | Without `change_kind`; `tier_move_draw` as a string | — |
| `test_summarize_versions_counts_match_versions` | The backdated line | SRC-9.8 |
| `test_summarize_versions_missing_column_raises_error` | New (decision 6): `versions` without `extract_date` | — |

### `tests/generator/core/test_count_report.py` (new)

| Test | Cases | Rules |
| --- | --- | --- |
| `TestCountReport.test_write_to_log_out_of_range_logs_warning` | Task 13's report test, on `CountReport` | — |
| `TestCountReport.test_list_lines_info_lines_then_checks` | New (decision 6): info lines first, an exact count below its value shown out of range | — |
| `TestBuildRandomCountCheck.test_build_random_count_check_range_not_below_zero` | Expected ± 4 standard deviations; the low end stops at 0 | — |
| `TestBuildShareCountCheck.test_build_share_count_check_binomial_range` | 100 chances at 1%: expected 1, range 0 to 4.98 | — |

### `tests/generator/business_rules/test_merchants.py`

`TestPickMerchants.test_pick_merchants_exact_count_eligible_only`: picks exactly N among the eligible merchants, the same on every run, null dates for the others.

## Decisions made

1. **Planners build their own changes; one builder builds the versions (approved).** The version builder knows only the changes table. Task 13c's drift is applied to the changes by `MerchantDrift.apply_drifts`, so the timeline doesn't know about drifts. Rejected: the builder building the changes from the plans (it would hold every planner's rules), and the timeline reading the drift plans.
2. **Separate refactoring task before the drift (approved),** so the drift PR only adds behavior.
3. **The changes format in its own module, `merchant_changes.py` (C2, approved).** Planners and builder both import it, and nothing else from each other. Rejected: `ChangeKind` in the builder's module (C1), which would make the planners, earlier steps, import from a later one.
4. **Each module reports what it builds (A1, approved).** The timeline reports on the changes (`summarize_changes`), the builder on the versions (`summarize_versions`): task 13's lines under two titles, each expected value next to the constant it comes from. Rejected: one report on the versions owned by the builder (A2), which would have to know the timeline's constants.
5. **Tier changes carry a `tier_move` and a `tier_move_draw` (B1, approved).** `review` now; task 13c adds `raise` without changing the format. Rejected: keeping task 13's internal draw column (B2), which task 13c would have to change.

6. **Additions found during coding and review (approved).** The builder stops the job on values it can't use: an unknown `change_kind`, a first record without a known tier, a later change setting `risk_tier`, a tier move that is unknown or has no draw (review findings 1 to 4). Tests the spec didn't list: those checks, the timeline's output keeping to the changes format, the builder report's column check, and the order of the report's lines. SRC-9.2 was only named in a test constant's docstring in task 13; it is now checked, on the versions' columns.
## Result

- **No change in what is generated:** the spec run (seed 42, 1%) gives the same 2,316 versions as task 13, every column alike, compared with a baseline saved before the split.
- `merchant_timeline.py` plans and builds the changes; `merchant_versions.py` builds the versions; `merchant_changes.py` holds the changes format they share; `core/count_report.py` and `merchants.pick_merchants` hold the shared report and pick.
- The builder stops the job on values it can't use (decision 6).
- 473 tests pass locally and in CI (lint and unit tests, bundle validate and dbt build), with 100% coverage of the four modules. The rule IDs the tests reference are the same as before the split.
- `/code-review`: findings 1 to 8 fixed, finding 9 (the plan's module tree listing `merchant_drift.py`) answered: the tree is the planned layout.
