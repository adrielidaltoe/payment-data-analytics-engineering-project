# Task 12: Merchant population

**Status:** done · **PR:** [#41](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/41) · [Plan](../plan.md)

## Why this task is needed

Every other part of the history hangs off a merchant: payments are made at a merchant (task 15), disputes are counted per merchant (M3, M5), the merchants source (task 14) delivers their records, and balances are kept per merchant (task 28). So the merchants come first. They are generated once for the whole window, before the first sale month (plan, "Generating month by month").

This task decides **who the merchants are**: how many, when each one went live, its segment and category, its starting risk tier and reserve, its account manager, name and contact, and how big it is. It doesn't decide **what happens to them later**: tier reviews, closures, drift, typo fixes and backdated changes are task 13, which builds on this table.

The spec's targets at 1% scale (SRC-9.3, SRC-9.4):

| Target | Value |
| --- | --- |
| Merchants already live when payments start (2024-07-04) | about 300 |
| New merchants | about 1 a day (850 over the 850 days to 2026-10-31) |
| Merchants in the history | about 1,150 |
| Segment mix | e-commerce 40%, subscriptions 20%, restaurants 20%, retail 20% |
| Size | the largest 10% of merchants process about half the payments |
| Starting tier | medium "in most cases"; reserve 0% (low), 5% (medium), 10% (high) |

## Worked example

Three of the 1,150 rows the task produces (`landing.generator_merchants` once task 29 saves it):

| merchant_id | onboarding_date | segment | mcc | starting_risk_tier | starting_reserve_rate | account_manager_id | legal_name | contact_email | size_weight |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| mer_00001 | 2021-07-09 | retail | 5411 | medium | 0.0500 | acm_007 | Summit Market LLC | owner_00001@example.com | 0.41 |
| mer_00301 | 2024-07-04 | ecommerce | 5651 | medium | 0.0500 | acm_015 | Bluebird Apparel Inc. | owner_00301@example.com | 3.87 |
| mer_01150 | 2026-10-31 | restaurants | 5812 | high | 0.1000 | acm_002 | Harbor Kitchen Co. | owner_01150@example.com | 1.02 |

- Merchant numbers follow the onboarding date, so `mer_00001` is the oldest merchant and the last number is the newest.
- `mer_00001` was already live when payments start (decision B).
- `size_weight` is a hidden fact: no file shows it. Payments (task 15) share each day's volume among the live merchants in proportion to it.

## What will be built

### `reference/seed_reader.py`: merchant categories

```python
seeds = SeedReader(Path("dbt/seeds"))
seeds.get_merchant_categories()
# (MerchantCategory(mcc="5651", description="Family Clothing Stores", segment="ecommerce"), ...)
```

- **`MerchantCategory`**: frozen dataclass with `mcc`, `description` and `segment`.
- **`SeedReader.get_merchant_categories() -> tuple[MerchantCategory, ...]`**: the rows of `merchant_categories.csv`, in file order. Like the thresholds, the file is read and checked once, when the reader is created (the class's existing rule), so the reader now needs both files.

The reader checks the file's shape. Which segments exist is a business rule, so `MerchantPopulation` checks that (below).

### `business_rules/merchants.py`: `MerchantPopulation`

```python
population = MerchantPopulation(scenario, seeds.get_merchant_categories())
merchants = population.build_merchants(spark)  # one row per merchant, a lazy DataFrame
```

**Inputs**
- `scenario`: the window, scale and seed. The counts scale with `scale`.
- `merchant_categories`: the seed's MCCs, by segment.
- `spark` (to `build_merchants`): the session to build the table on.

**Output**: one row per merchant.

| Column | Type | How it is made |
| --- | --- | --- |
| `merchant_id` | STRING | `mer_` + the merchant number, 5 digits (`IdFactory.build_numbered_id`) |
| `onboarding_date` | DATE | Drawn (decisions A, B) |
| `segment` | STRING | Weighted draw: ecommerce 40, subscriptions 20, restaurants 20, retail 20 |
| `mcc` | STRING | Equal draw among the seed's MCCs of the merchant's segment |
| `starting_risk_tier` | STRING | Weighted draw (decision C) |
| `starting_reserve_rate` | DECIMAL(5,4) | From the tier: low 0.0000, medium 0.0500, high 0.1000 |
| `account_manager_id` | STRING | Equal draw among `acm_001` to `acm_020` (decision E) |
| `legal_name` | STRING | Built from word lists (decision F) |
| `contact_email` | STRING | `owner_<number>@example.com`, from the merchant number (SRC-C.9) |
| `size_weight` | DOUBLE | Drawn from a log-normal distribution (decision D) |

The status and the later versions are not here: every merchant starts `active`, and task 13 builds the version timeline from this table.

**Steps.** `build_merchants` chains one `DataFrame -> DataFrame` step per rule with `.transform()`, as the plan asks:

1. `_build_onboarding_dates(spark)`: one row per merchant to create, numbered 1 to N by draw order, with its drawn `onboarding_date`.
2. `_add_merchant_ids`: sorts by onboarding date (then draw order), numbers the merchants 1 to N in that order and builds `merchant_id`. Every later draw is keyed on `merchant_id`.
3. `_add_segment_and_mcc`
4. `_add_starting_risk_tier`: the tier and its reserve rate.
5. `_add_account_manager_and_contact`: the account manager, legal name and email.
6. `_add_size_weight`

Each draw uses `RandomValueGenerator` with its own salt (`merchant_segment`, `merchant_mcc`, …), so the same seed gives the same merchants on any partitioning (SRC-C.4).

**Counts.** Worked out in Python before Spark runs, half rounded up:
- merchants live at the start = `30,000 × scale` (300 at 1%)
- new merchants = `100 × scale × days from payments_start to end_date` (850 at 1%)

`30,000` and `100` are the business context's full-scale figures (about 100 new merchants a day; about 40,000 active today, minus a year of net growth). They are module constants.

### `core/random_value_generator.py`: `draw_normal` (decision D)

`draw_normal(key, salt, mean, standard_deviation) -> Column`: a normal draw from two uniform draws of the same key (Box–Muller). `size_weight` is `exp(draw_normal(..., 0, 1.28))`, a log-normal whose top 10% hold about half the total. Task 15 can reuse it for payment amounts.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| `merchant_categories.csv` lacks a column | `KeyError: .../merchant_categories.csv is missing the columns ['segment']` | Same message as the thresholds file. The column check moves into a shared `_check_seed_columns` in `seed_reader.py`, used by both files. |
| An MCC is not 4 digits | `ValueError: .../merchant_categories.csv line 3: mcc '581' is not 4 digits` | No; message in the style of `_parse_number`. |
| A row has fewer fields than the header | `ValueError: .../merchant_categories.csv line 3: segment is missing` | No. |
| An MCC appears twice | `ValueError: .../merchant_categories.csv: mcc 5812 appears on lines 2 and 3` | No. |
| A category's segment is not one of the four | `ValueError: merchant category 5812 has segment 'food', not one of ['ecommerce', 'restaurants', 'retail', 'subscriptions']` | No. |
| A segment has no MCC | `ValueError: segment 'retail' has no merchant category in the seed` | No. |
| The scale gives more merchants than `mer_` IDs hold (99,999) | `ValueError: scale 1.0 gives 115,000 merchants; mer_ IDs hold at most 99999` | `build_numbered_id` stops the Spark job on it. This check fails before Spark runs and says why. |
| `draw_normal` gets a standard deviation not above 0, or a value that is not finite | `ValueError: standard_deviation must be above 0, got 0` | Same style as `draw_uniform`'s checks. |

**Reuses:** `GenerationScenario.payments_start`, `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `choose_weighted`), `IdFactory.build_numbered_id` with `NumberedPrefix.MERCHANT` and `ACCOUNT_MANAGER`, and the `SeedReader` patterns (`_parse_date` style messages, read once at creation).

**Not in this task:**
- Tier and reserve changes, suspensions and closures, drifting merchants, segment and MCC changes, typo fixes and backdated changes: task 13. That includes the 0.9 closures a day that bring the portfolio from about 300 + 850 merchants to about 400 live at the end.
- When the first record of a merchant already live before payments start reaches the merchants extract (its first version's `updated_at`): task 13 builds the versions and task 14 delivers them.
- Saving the table to `landing.generator_merchants`: task 29.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-9.3 Portfolio | Counts, onboarding over the window, segment mix, size skew | Task 13: closures, live merchants at the end; task 31: the full run |
| SRC-9.4 Risk tier and reserve | Starting tier and its reserve rate | Task 13: tier changes keep the reserve in step |
| SRC-R.1 Seeds shared with dbt | MCCs read from the dbt seed | — |
| SRC-C.9 Personal data | Fake contact emails | Task 14: the file |
| SRC-C.12 IDs | `mer_` and `acm_` IDs | Task 30 |
| SRC-C.4 Reproducibility | Same seed, same merchants, on any partitioning | Task 30 |

## Tests

### `tests/generator/business_rules/test_merchants.py`

`TestMerchantPopulation`, on the spec's scenario at 1% (about 1,150 rows, small enough for a unit test) unless the case says otherwise.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_merchants_counts_follow_scale` | 300 live at the start and 850 new at 1%; 30 and 18 on the test run's scenario (0.1%) | SRC-9.3 |
| `test_build_merchants_onboarding_dates_in_range` | Merchants live at the start onboarded in the 3 years before `payments_start` (decision B); new ones from `payments_start` to `end_date`; 15 to 50 in each of the 27 whole months | SRC-9.3 |
| `test_build_merchants_ids_follow_onboarding_order` | `mer_00001` to `mer_01150`, unique, numbered by onboarding date | SRC-C.12 |
| `test_build_merchants_segment_mix_matches_weights` | Each segment's share within ±5 points of 40/20/20/20 | SRC-9.3 |
| `test_build_merchants_mcc_belongs_to_segment` | Every MCC is a seed MCC of the merchant's segment; every MCC is used | SRC-R.1 |
| `test_build_merchants_starting_tier_and_reserve` | Tier shares near decision C's weights; reserve rate matches the tier | SRC-9.4 |
| `test_build_merchants_largest_tenth_hold_about_half` | Top 10% of `size_weight` hold 40% to 60% of the total | SRC-9.3 |
| `test_build_merchants_names_contacts_and_managers` | Email from the merchant number; managers `acm_001` to `acm_020`, all used; legal name of a listed word, a noun of the segment and a suffix | SRC-C.9, SRC-C.12 |
| `test_build_merchants_same_seed_same_rows` | Two builds give the same rows; seed 43 changes the size weight of 99% or more of the merchants. Every value comes from `RandomValueGenerator`, whose tests check it doesn't depend on the partitioning | SRC-C.4 |
| `test_create_scale_too_large_raises_error` | Scale 1.0 | — |
| `test_create_invalid_categories_raises_error` | A segment with no MCC; an unknown segment | — |

### `tests/generator/reference/test_seed_reader.py`

`TestSeedReader`, new cases:

| Test | Cases | Rules |
| --- | --- | --- |
| `test_get_merchant_categories_reads_real_seed` | 20 MCCs, 5 per segment, `5812` is restaurants | SRC-R.1 |
| `test_create_merchant_categories_missing_columns_raises_error` | No `segment` column | — |
| `test_create_invalid_mcc_raises_error` | `581`; `58A2`; empty | — |
| `test_create_category_row_with_missing_field_raises_error` | A row without its segment; one with only the MCC | — |
| `test_create_duplicate_mcc_raises_error` | `5812` twice | — |

The existing tests that write a thresholds file into `tmp_path` also get a small merchant categories file, through a shared helper.

### `tests/generator/core/test_random_value_generator.py`

`TestRandomValueGenerator`, new cases:

| Test | Cases | Rules |
| --- | --- | --- |
| `test_draw_normal_matches_mean_and_spread` | 100,000 draws: mean and standard deviation within 2%, 68.3% within one deviation | — |
| The existing tests run on every draw method (`DRAW_MAKERS`) | `draw_normal` joins them: same values on 1 and 8 partitions, other seed and salt give other values, null key, invalid key or salt | SRC-C.4 |
| `test_draw_normal_invalid_arguments_raise_error` | Standard deviation 0 and -1; NaN mean; infinite standard deviation | — |

## Decisions to make

**A. How many merchants, and when each new one goes live.**

- **A1 (recommended):** the counts are fixed from the scale (above): 300 and 850 at 1%. Each new merchant draws its onboarding date, each day equally likely, from `payments_start` to `end_date`. Some days get 0 or 2 merchants, which is realistic, and the monthly count stays near 30. The total always matches the spec, so later targets (≈400 live at the end) don't drift with the seed.
- A2: each day draws how many merchants go live that day. Closer to a real process, but the total varies with the seed, and Spark has no Poisson draw: it would need a new helper for little gain.

**B. When the merchants already live at the start were onboarded.** The spec only says about 300 are live when payments start.

- **B1 (recommended):** their onboarding dates are drawn over the 3 years before `payments_start` (2021-07-04 to 2024-07-03). The pipeline then sees a realistic mix of old and young merchants in `onboarding_date`.
- B2: all of them on the day before `payments_start`. Simpler, but every one of them would have the same `onboarding_date`, which no real portfolio has.

**C. The starting tier shares.** SRC-9.4 says new merchants start at medium "in most cases" but gives no numbers, and is silent on the merchants live at the start.

- **C1 (recommended):** every merchant, old or new, starts medium 80%, low 10%, high 10%. Task 13's weekly reviews then move them. One rule, easy to check. The spec's SRC-9.4 gets these numbers (spec change, in this PR).
- C2: new merchants 90% medium, 5% low, 5% high; merchants live at the start 50% low, 40% medium, 10% high, since Risk has already reviewed them for years. More realistic, but two rules to justify and check.

**D. How to make the size skew.** The largest 10% of merchants must process about half the volume.

- **D1 (recommended):** a log-normal weight, `exp(normal(0, 1.28))`: with that spread, the top 10% hold 50% of the total. It needs a normal draw, added to `RandomValueGenerator` as `draw_normal`, which task 15 can reuse for payment amounts.
- D2: a Pareto weight, `u^(-1/1.43)`, which uses only the existing `draw_uniform`. But its tail is so heavy that one merchant can take several percent of all payments, depending on the seed.

**E. How many account managers.** The business context has about 20 Merchant Success managers.

- **E1 (recommended):** 20 managers, `acm_001` to `acm_020`, whatever the scale: people don't scale with data, and the row filters need several managers to show anything. At 1%, each manages about 57 merchants. The spec's SRC-9.3 gets this sentence (spec change).
- E2: scale them too. At 1% that gives 0.2 managers, so a floor of 1 or 2 would be needed, and the row filters would have little to filter.

**F. Legal names.**

- **F1 (recommended):** a name from one word of a list of 20 (`Summit`, `Bluebird`, …), a noun that fits the segment (`Market`, `Apparel`, `Kitchen`, `Media`, 5 per segment) and a suffix (`LLC`, `Inc.`, `Co.`), drawn from the merchant ID. Reads like a business name, as the spec's example `Northwind Apparel LLC`. Names may repeat (300 combinations per segment); nothing needs them unique.
- F2: `Merchant 00412 LLC`. Simplest, unique, but it repeats the ID and makes the dashboards look synthetic.

**Also in this PR (housekeeping):** the plan still says `SourceGenerator.run()` in its patterns table and "select columns" in the code layout, left over from task 11. I'd update both to `build_source_table` and `write_files`.

## Decisions made

1. **A1:** the counts are fixed from the scale (300 live when payments start, 850 new at 1%), and each new merchant's onboarding date is drawn, each day equally likely, from `payments_start` to `end_date`. Payments start at `payments_start` (SRC-C.2), so the merchants live then (B1) cover the first warm-up payments.
2. **B1:** the merchants live when payments start were onboarded over the 3 years before `payments_start`.
3. **C1:** every merchant starts medium 80%, low 10%, high 10%. SRC-9.4 gets these numbers.
4. **D1:** `size_weight = exp(normal(0, 1.28))`, with a new `RandomValueGenerator.draw_normal`.
5. **E1:** 20 account managers, `acm_001` to `acm_020`, whatever the scale. SRC-9.3 gets this sentence.
6. **F1:** legal names from word lists: a word of 20, a segment noun of 5 and a suffix of 3, drawn from the merchant ID; names may repeat.
7. **Spec wording approved:** SRC-9.3 adds the 3 years before payments start and the 20 account managers; SRC-9.4 gives the starting tier shares. The plan's leftover `SourceGenerator.run()` references (task 11) are updated.
8. **During the code:** a normal draw needs two independent uniform draws from the same key and salt. `_draw_hash_bits` takes a `draw_number`; a later draw hashes `<salt>#<draw_number>` in place of the salt, so the first draw and every existing value stay the same, and a null key still names the caller's salt. In the worked example, the figures were illustrations; on seed 42 the spec scenario gives segments 42/20/20/18%, tiers 80/10/11% and a top 10% holding 50% of the size weight (largest merchant 2.4%).
9. **Code review:** fixed findings 1, 3, 4 and 6: a short seed row raises an error naming its line; a second draw hashes `<salt>#1`, so no key value can make it repeat the first; the email takes its digits from `merchant_id`; a comment says why numbering on one partition is safe. Finding 5 (docstrings on every test) left as is, following the other test modules. Finding 2: a scale that gives more than 99,999 merchants (above about 0.87 over the spec window) is refused; SRC-C.3 now says so (option 1, approved).

## Result

- 12 pytest tests in `test_merchants.py`, 7 new cases in `test_seed_reader.py` and `draw_normal` added to the random value tests pass locally and in CI (427 in the suite), with 100% line coverage of `src/`. They name SRC-9.3, SRC-9.4, SRC-R.1, SRC-C.9, SRC-C.12 and SRC-C.4; the rule coverage command lists no unknown ID.
- On the spec scenario (seed 42): 1,150 merchants (300 live when payments start, 850 new); segments 42/20/20/18%; starting tiers 80% medium, 10% low, 11% high; the largest 10% of merchants hold 50% of the size weight, the largest one 2.4%.
- `SeedReader` reads `merchant_categories` with a shared column check; `RandomValueGenerator` gained `draw_normal`, whose second uniform draw hashes `<salt>#1`.
- Spec: SRC-9.3 (3 years before payments start, 20 account managers), SRC-9.4 (starting tier shares) and SRC-C.3 (largest scale, about 0.87). Plan: task 11's leftover `run()` references updated.
- Ruff, ruff format and mypy pass. No dbt changes, so CI only validated the bundle.
