# Task 15: Payment volume and authorizations

**Status:** done · **PR:** [#47](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/47) · [Plan](../plan.md)

## Why this task is needed

Every later source hangs off the payments: captures, voids and settlement lines (task 16), refunds (19), alerts (20) and disputes (23) all start from a payment. This task decides, one sale month at a time, how many payments each merchant takes each day, and everything its authorization says: when, how much, which card, the risk score, and whether it was approved.

Like the merchants, the result is a business-rules table (`generator_payments`, saved by task 29), not a file: task 17 projects it into the authorization files.

Three things make the volume realistic:

- **Portfolio level (SRC-G.2):** about 5,000 payments a day on the spec run, growing 10% a year, with a +20% season from 15 November to 31 December.
- **Weekly pattern (SRC-G.2):** e-commerce and subscriptions dip on weekends; restaurants peak on Friday and Saturday.
- **Merchant share (SRC-9.3):** each active merchant takes its `size_weight`'s share of the day, so the largest 10% take about half.

## Worked example

How many payments does one restaurant take on Saturday 2025-11-22, on the spec run? The spec window runs from 2024-11-01 to 2026-10-31 (730 days, SRC-C.1), so this day is 386 days after the window starts and inside the season.

**1. The portfolio's level on the window's first day.** SRC-G.2 asks for 5,000 payments a day *on average over the window*, while volume also grows 10% a year and rises 20% in the season. Each day's level is therefore:

```
level on the first day × growth × season
growth = 1.1^(days since the window start / 365.25)    1.00 on day 0, 1.10 a year later, 1.21 at the end
season = 1.2 from 15 November to 31 December, 1.0 on other days
```

Averaged over the 730 days, `growth × season` is 1.1288: growth alone averages 1.1014, and the season adds about 2.5% (47 days in 365 at +20%). For the window to average 5,000, the first day's level is `5,000 / 1.1288` = 4,430 payments.

**2. The portfolio's level on the day.** On 2025-11-22, growth is `1.1^(386 / 365.25)` = 1.1060, and the season factor is 1.2:

```
4,430 × 1.1060 × 1.2 = 5,879 payments across the portfolio
```

**3. The restaurant's share.** Each merchant active that day takes its `size_weight`'s share of the day (SRC-9.3). Suppose, for illustration, that this restaurant's `size_weight` is 2.9 and the weights of all merchants active that day sum to 820:

```
5,879 × 2.9 / 820 = 20.79 payments
```

**4. The weekly pattern.** Restaurants take 1.30 times their weekly average on a Saturday (decision E). Each segment's seven factors average 1.0 over the week, so the pattern moves payments between days without changing the week's total:

```
20.79 × 1.30 = 27.03 expected payments
```

**5. The drawn count.** A day has a whole number of payments: the restaurant takes 27, plus a 28th with a chance of 0.03, the fraction left over (decision C). Over many days this rounding keeps the expected average.

**6. Each payment.** Each of the 27 or 28 payments then gets:
- an Eastern time of day from the card-present hours (decision D); on the day a merchant version takes effect, only after its `updated_at` (decision P);
- an amount drawn around the restaurants' $45 mean (SRC-1.6, decision F);
- a card from the BIN pool (decision G);
- a risk score (decision H);
- its result. About 0.4% of attempts score 0.85 or more and are blocked by the risk engine (SRC-1.3). The issuer declines 7.63% of the rest (SRC-1.4). That leaves `0.996 × (1 − 0.0763)` = 0.92, so 92 in 100 are approved with `00` and an `auth_code` (SRC-1.2).

## What will be built

### `business_rules/payment_volume.py`: `PaymentVolume` (decision L)

```python
payment_volume = PaymentVolume(scenario, calendar)
merchant_days = payment_volume.build_merchant_payment_dates(
    merchants, versions, sale_month
)
merchant_payment_date_counts = payment_volume.count_merchant_payment_dates(
    merchant_days, sale_month
)
payment_slots = payment_volume.build_payment_slots(merchant_payment_date_counts)
```

| Method | Input | Output |
| --- | --- | --- |
| `get_daily_payment_count(on_date) -> float` | A date | The portfolio's expected payments that day, before the weekly pattern: `scale × FULL_SCALE_DAILY_PAYMENTS / window mean × growth × season` (pure Python) |
| `build_merchant_payment_dates(merchants, versions, sale_month)` | Task 12's merchants (`size_weight`), task 13b's versions, the month | One row per merchant and Eastern date of the month on which it is `active`: `merchant_id`, `sale_date`, `segment`, `mcc`, `size_weight`, `sells_from_second` (decisions A, B, P) |
| `count_merchant_payment_dates(merchant_days, sale_month)` | The merchant days | The merchant days with `expected_count` (steps 3 and 4 of the worked example) and `payment_count` (step 5), days with 0 payments included (decision M) |
| `build_payment_slots(merchant_payment_date_counts)` | The merchant day counts | One row per payment: `merchant_id`, `sale_date`, `segment`, `mcc`, `payment_index` (1, 2, … within the merchant and day) |

A merchant's attributes on a day are those of its last version whose Eastern `updated_at` date is on or before that day. So a merchant onboarded on a day sells that day (SRC-9.7), a merchant closed or suspended on a day doesn't, and a new MCC applies from the day it changes. `updated_at` is the business time; the extract's lateness (`extract_date`) doesn't delay the business.

Constants: `FULL_SCALE_DAILY_PAYMENTS = 500_000`, `ANNUAL_GROWTH = 0.10`, `SEASON_START = (11, 15)`, `SEASON_FACTOR = 1.2`, `WEEKLY_FACTORS_BY_SEGMENT` (decision E).

#### Output tables

The values are illustrative and follow the worked example: Saturday 2025-11-22, 5,879 payments across the portfolio, active weights summing to 820. Three merchants are shown: the restaurant `mer_00412`, a small e-commerce shop `mer_00413` and a very small subscription `mer_00415`.

**`build_merchant_payment_dates` → merchant days** (`MERCHANT_DAY_COLUMN_TYPES`): one row per merchant and day on which it is `active`.

| merchant_id (string) | sale_date (date) | segment (string) | mcc (string) | size_weight (double) | sells_from_second (int) |
| --- | --- | --- | --- | --- | --- |
| mer_00412 | 2025-11-22 | restaurants | 5812 | 2.90 | 0 |
| mer_00413 | 2025-11-22 | ecommerce | 5651 | 0.21 | 36000 (onboarded at 10:00 Eastern that day) |
| mer_00415 | 2025-11-22 | subscriptions | 5968 | 0.05 | 0 |

**`count_merchant_payment_dates` → merchant day counts** (`MERCHANT_PAYMENT_DATE_COUNT_COLUMN_TYPES`): the same rows, plus the expected and drawn counts. Days drawn as 0 stay, for the report.

| merchant_id | sale_date | segment | mcc | size_weight | sells_from_second | expected_count (double) | payment_count (bigint) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| mer_00412 | 2025-11-22 | restaurants | 5812 | 2.90 | 0 | 27.03 (5,879 × 2.90 / 820 × 1.30) | 27 |
| mer_00413 | 2025-11-22 | ecommerce | 5651 | 0.21 | 36000 | 1.20 (5,879 × 0.21 / 820 × 0.80) | 1 |
| mer_00415 | 2025-11-22 | subscriptions | 5968 | 0.05 | 0 | 0.29 (5,879 × 0.05 / 820 × 0.80) | 0 |

**`build_payment_slots` → payment slots** (`PAYMENT_SLOT_COLUMN_TYPES`): one row per payment; `mer_00415` has none that day.

| merchant_id (string) | sale_date (date) | segment (string) | mcc (string) | sells_from_second (int) | payment_index (int) |
| --- | --- | --- | --- | --- | --- |
| mer_00412 | 2025-11-22 | restaurants | 5812 | 0 | 1 |
| mer_00412 | 2025-11-22 | restaurants | 5812 | 0 | 2 |
| … | … | … | … | … | … |
| mer_00412 | 2025-11-22 | restaurants | 5812 | 0 | 27 |
| mer_00413 | 2025-11-22 | ecommerce | 5651 | 36000 | 1 |

### `business_rules/payments.py`: `PaymentBuilder`

```python
payment_builder = PaymentBuilder(scenario, calendar)
payments = payment_builder.build_payments(payment_slots, sale_month)
payment_builder.summarize_payments(payments, merchant_payment_date_counts).write_to_log(
    logger
)
```

`build_payments` chains one `DataFrame -> DataFrame` step per rule:

| Step | Adds | Rule |
| --- | --- | --- |
| `_add_ids` | `payment_id` (`pay_`) and `authorization_id` (`auth_`), from one sequence number per payment, ordered by `merchant_id`, `sale_date`, `payment_index` | SRC-C.12 |
| `_add_channel` | `channel`: card-not-present for e-commerce and subscriptions; 90% card-present for restaurants and retail | SRC-1.5 |
| `_add_event_ts` | `event_ts`: an Eastern hour from the channel's profile, a second within it, on `sale_date`, stored in UTC; on a version's first day, the channel's hours squeezed into the part of the day from `sells_from_second` | decisions D, P |
| `_add_amount` | `amount` DECIMAL(18,2): log-normal around the segment's mean, kept from $1 to $5,000, rounded half up to the cent; `currency` `USD` | SRC-1.6, SRC-C.7, decision F |
| `_add_card` | `card_brand`, `card_type`, `card_bin`, `issuer_country` from the BIN pool; `card_last4` four random digits | SRC-1.7, SRC-C.8, decision G |
| `_add_risk_score` | `risk_score` DECIMAL(5,4), from 0 to 1, mean 0.12 | SRC-1.8, decision H |
| `_add_authorization_result` | `status`, `response_code`, `decline_type`, `decline_source`, `auth_code` | SRC-1.2 to SRC-1.4, decision I |

**Output (`PAYMENT_COLUMN_TYPES`):** the 19 SRC-1.1 columns in the spec's order, then the hidden `segment` that later tasks read (decision J). Spark computes nothing until the table is saved.

#### Output table

**`build_payments` → payments:** one row per payment. Three illustrative slots from the tables above, one for each result. The table is shown turned on its side: each column of the table is a row here. `sale_date` and `payment_index` are not kept (decision J).

| Column | Type | `mer_00412` slot 1: approved | `mer_00413` slot 1: issuer decline | `mer_00412` slot 2: risk engine block |
| --- | --- | --- | --- | --- |
| authorization_id | string | auth_K82HZ5W0PN | auth_2YVR8N3CKD | auth_M4QW9T6SL1 |
| payment_id | string | pay_3DDAMRTXA9 | pay_9GT4B1XQ7M | pay_X5PZ0H7J2B |
| merchant_id | string | mer_00412 | mer_00413 | mer_00412 |
| event_ts | timestamp | 2025-11-23T00:42:07Z (19:42 Eastern on the 22nd) | 2025-11-22T15:15:33Z | 2025-11-22T17:03:51Z |
| amount | decimal(18,2) | 52.40 | 118.95 | 31.70 |
| currency | string | USD | USD | USD |
| channel | string | card_present | card_not_present | card_present |
| card_brand | string | visa | mastercard | visa |
| card_type | string | credit | debit | credit |
| card_bin | string | 423757 | 516760 | 416760 |
| card_last4 | string | 4821 | 0937 | 2265 |
| issuer_country | string | US | US | US |
| mcc | string | 5812 | 5651 | 5812 |
| risk_score | decimal(5,4) | 0.0412 | 0.1873 | 0.8731 |
| status | string | approved | declined | declined |
| response_code | string | 00 | 51 | null |
| decline_type | string | null | soft | hard |
| decline_source | string | null | issuer | risk_engine |
| auth_code | string | 834201 | null | null |
| segment | string | restaurants | ecommerce | restaurants |

The approved payment's `event_ts` falls on 23 November in UTC: the sale date is the Eastern date (SRC-C.5). `mer_00413`'s payment, at 10:15:33 Eastern, comes after its onboarding at 10:00 (decision P).

**`summarize_payments` → the payments report** (a `CountReport`, written to the job log, not a table), as on the hand-made month:

```
payments report
payments per day: 504 over 31 days (window average 500, before growth and season)
payments: 15615 (expected 15604, range 15541 to 15668) ok
approved: 14378 (expected 14366, range 14230 to 14501) ok
issuer declines: 1176 (expected 1186, range 1054 to 1319) ok
risk engine blocks: 61 (expected 63, range 31 to 95) ok
```

**The BIN pool (`CARD_BINS`, decision G):** 200 fictional BINs, built once by a fixed formula, each with its brand, type and issuer country:

| Brand | BINs | First digits | Credit | Debit | Prepaid | Not US |
| --- | --- | --- | --- | --- | --- | --- |
| Visa | 130 | `4` | 72 | 52 | 6 | 7 |
| Mastercard | 70 | `51` to `55` | 38 | 28 | 4 | 3 |

A payment picks its brand (Visa 65%, Mastercard 35%), then one of the brand's BINs, each equally likely. So the shares come out as credit 55%, debit 40%, prepaid 5% and US 95%, and a BIN always gives the same brand, type and country, as a real one does. The 10 non-US BINs are 2 each from CA, GB, MX, DE and BR.

**The authorization result:**

1. `risk_score` ≥ 0.85: blocked by the risk engine: `declined`, `risk_engine`, `hard`, no response or approval code (SRC-1.3). About 0.4% of attempts.
2. Otherwise, 7.63% are declined by the issuer (so declines are 8% of all attempts): 60% soft, 40% hard, with a code drawn within the type (SRC-1.4).
3. The rest are `approved`, `00`, with a six-digit `auth_code` (SRC-1.2).

`summarize_payments(payments, merchant_payment_date_counts)` returns the "payments report" (decision K):

- payments: the rows against the sum of `expected_count` over the merchant days, with a range from the rounding's variance (the sum of `fraction × (1 − fraction)`), and a check that the rows equal the sum of `payment_count`;
- approved, issuer declines and risk engine blocks, each as a share check against 92%, 7.6% and 0.4% of the payments;
- an information line with the month's payments per day, for the spec's 5,000.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| Merchants or versions lack a column, or have another type | `KeyError: the table has no size_weight column; ...` / `TypeError` | `check_column_type` |
| Merchant days or day counts without their columns | Same | `check_column_type` |
| Two slots with the same `merchant_id`, `sale_date`, `payment_index` | The job stops, naming the values | `IdFactory.add_sequence_numbers` |
| A merchant in the versions but not in the merchants (no `size_weight`) | The job stops: `merchant mer_00412 has versions but no size_weight` | New, in `build_merchant_payment_dates` |
| A version with a null `status`, `segment` or `mcc` | The job stops, naming the merchant | New, in `build_merchant_payment_dates` |
| A merchant day outside the sale month | The job stops, naming the date | New, in `count_merchant_payment_dates` |
| A segment without weekly factors, channel rule or mean ticket | The job stops, naming the segment | New, in `count_merchant_payment_dates`, `_add_channel` and `_add_amount` |
| A version with an unknown or null `change_kind` | The job stops, naming the value and the merchant | New, in `build_merchant_payment_dates` |
| A version starting after its channel's last hour (never: versions start in working hours) | The job stops, naming the merchant, second, date and channel | New, in `_add_event_ts` |
| Payments not built from the day counts given to the report | `ValueError: the payments table's rows: 10, expected 15615; …` | `check_count_matches` |
| `on_date` not a `date` | `TypeError` | `check_date` |

**Reuses:** `BusinessCalendar.get_weekday_index` and `get_eastern_seconds_after_midnight`, made public in this task from the calendar's private helpers (decisions N, Q), `check_column_types`, new in `core/checks.py` (decision Q), `MERCHANT_COLUMN_TYPES` and `CHANGE_COLUMN_TYPES` for the input columns' types, `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `choose_weighted`, `draw_normal`), `IdFactory` (`add_sequence_numbers`, `build_coded_id`), `BusinessCalendar` (`get_eastern_date`, `build_utc_timestamp`), `check_column_type` and `check_date`, `CountReport`, `build_random_count_check` and `build_share_count_check`, `GenerationScenario.sale_months` and `payments_start`.

**Not in this task:** capture, void, expiry (SRC-1.9) and settlement, in task 16; the risk score's link to fraud disputes (the second half of SRC-1.8), in task 23 (decision H); the authorization files and their columns (SRC-1.1), and SRC-T.5 on the gateway side, in task 17; SRC-V.1 for authorizations, in tasks 17 and 30.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-G.2 Volume | Portfolio level, growth, season, weekly pattern | Task 31: the full run's volume |
| SRC-9.3 Portfolio | Each merchant's share follows its size weight | — |
| SRC-9.7 Late-arriving dimension | A merchant sells from its onboarding date | Task 17: its payments arrive before its record |
| SRC-1.2 Approval | 92% approved, with `00` and an approval code | — |
| SRC-1.3 Risk engine blocks | Score ≥ 0.85 blocked, about 0.4% of attempts, no codes | Task 30 |
| SRC-1.4 Issuer declines | Soft and hard shares and codes | — |
| SRC-1.5 Channel by segment | As specified | — |
| SRC-1.6 Ticket size | Means by segment, from $1 to $5,000 | — |
| SRC-1.7 Cards | Brand, type, country shares; the BIN pool | — |
| SRC-1.8 Risk score | Mean 0.12, mostly low | Task 23: higher on fraud disputes |
| SRC-C.7 Money | Amounts are DECIMAL(18,2) | Task 17: written as strings |
| SRC-C.8 Card data | Only `card_bin` and `card_last4` | Task 30 |
| SRC-C.12 IDs | `pay_` and `auth_` IDs, unique | Task 30 |
| SRC-C.4 Reproducibility | Same seed, same payments | Task 30 |

## Tests

Hand-made merchants and versions for the exact cases. For shares and means, one sale month of a hand-made portfolio of 40 merchants (10 per segment, about 15,000 payments), built once per module.

### `tests/generator/business_rules/test_payment_volume.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestPaymentVolume.test_get_daily_payment_count_window_average` | The 730 days of the spec window average 5,000 at 1% | SRC-G.2 |
| `test_get_daily_payment_count_grows_ten_percent_a_year` | Same date a year apart, outside the season: ratio 1.10 | SRC-G.2 |
| `test_get_daily_payment_count_season` | 15 Nov and 31 Dec are ×1.2 over the day before and after, net of growth | SRC-G.2 |
| `test_count_merchant_payment_dates_weekly_pattern` | One merchant per segment alone, over one week: each day's expected count follows the segment's factors | SRC-G.2 |
| `test_count_merchant_payment_dates_share_by_size_weight` | Two merchants with weights 1 and 3: 25% and 75% of the day | SRC-9.3 |
| `test_count_merchant_payment_dates_rounding_keeps_expected_count` | Expected 2.25: 2 or 3 payments, 3 in about a quarter of 2,000 merchant days | — |
| `test_build_merchant_payment_dates_sells_from_onboarding_date` | Onboarded on 2026-09-10 at 15:00 UTC: days from the 10th | SRC-9.7 |
| `test_build_merchant_payment_dates_stops_when_closed_or_suspended` | Suspended on the 12th, closed on the 20th: no day from the 12th | decision B |
| `test_build_merchant_payment_dates_takes_new_mcc_from_its_day` | MCC change on the 15th: old MCC to the 14th, new from the 15th | — |
| `test_build_merchant_payment_dates_uses_updated_at_not_extract_date` | A backdated change applies from its `updated_at` date | SRC-9.8 |
| `test_build_payment_slots_one_row_per_payment` | Counts 0, 1 and 3: no row, one row, rows 1 to 3 | — |
| `test_count_merchant_payment_dates_no_active_merchant_no_rows` | Every merchant closed: no rows, no division by zero | — |
| `test_build_merchant_payment_dates_merchant_without_size_weight_raises_error` | Versions of a merchant missing from the merchants | — |
| `test_build_merchant_payment_dates_missing_column_raises_error` | Merchants without `size_weight` | — |
| `test_build_merchant_payment_dates_null_attribute_raises_error` | A version of the month with a null `status`, `segment` or `mcc` | — |
| `test_build_merchant_payment_dates_sells_from_version_time_on_its_first_day` | MCC change at 15:00 UTC on the 15th: 39,600 (11:00 Eastern) that day, 0 on the others | — |
| `test_build_merchant_payment_dates_unknown_change_kind_raises_error` | `change_kind` `reactivation`, and null | — |
| `test_build_merchant_payment_dates_version_column_wrong_type_raises_error` | `updated_at` as text | — |
| `test_count_merchant_payment_dates_columns` | The day counts' columns and types | — |
| `test_count_merchant_payment_dates_date_outside_month_raises_error` | A merchant day in the next month | — |
| `test_count_merchant_payment_dates_unknown_segment_raises_error` | A segment without weekly factors | — |
| `test_count_merchant_payment_dates_missing_column_raises_error` | Merchant days without `size_weight` | — |
| `test_build_payment_slots_missing_column_raises_error` | Day counts without `payment_count` | — |
| `test_weekly_factors_average_one` | Each segment's seven factors average 1 | SRC-G.2 |
| `test_get_daily_payment_count_not_a_date_raises_error` | `on_date="2026-09-01"` | — |

### `tests/generator/core/test_calendar.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestBusinessCalendar.test_get_weekday_index_monday_to_sunday` | Monday 2026-08-17 to Sunday 2026-08-23: 0 to 6 | — |
| `test_get_eastern_seconds_after_midnight_follows_daylight_saving` | 15:00 UTC is 11:00 Eastern in summer, 10:00 in winter; 04:59:59 UTC in winter is 86,399 | SRC-C.5 |
| `test_null_input_raises_error` | Two more cases: a null given to `get_weekday_index` and to `get_eastern_seconds_after_midnight` | — |

### `tests/generator/core/test_checks.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestCheckColumnTypes.test_check_column_types_all_present_pass` | Every column there, with its type | — |
| `test_check_column_types_missing_column_raises_error` | One column missing | — |
| `test_check_column_types_other_type_raises_error` | One column of another type | — |

### `tests/generator/business_rules/test_payments.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestPaymentBuilder.test_build_payments_columns_in_order` | The SRC-1.1 columns with their types, then `segment` | SRC-1.1 |
| `test_build_payments_ids_unique_and_formatted` | `pay_` and `auth_` plus 10 characters, unique | SRC-C.12 |
| `test_build_payments_channel_by_segment` | Online segments all card-not-present; restaurants and retail 90% card-present | SRC-1.5 |
| `test_build_payments_event_ts_on_sale_date_in_channel_hours` | Each `event_ts` is on its Eastern `sale_date`, card-present only in its hours | decision D |
| `test_build_payments_event_ts_after_version_start` | Slots selling from 15:00: every payment at 15:00 or later, card-present before 23:00 | decision P |
| `test_build_payments_version_after_last_hour_raises_error` | Restaurant slots selling from 23:01 | — |
| `test_build_payments_segment_without_mean_ticket_raises_error` | A segment with a channel but no mean ticket | — |
| `test_build_payments_amounts_by_segment` | Mean per segment within 5% of $85, $35, $45, $60; all from $1 to $5,000 with two decimals | SRC-1.6, SRC-C.7 |
| `test_build_payments_card_shares` | Brand, type and US shares within 4 standard deviations | SRC-1.7 |
| `TestBuildCardBins.test_build_card_bins_brands_types_and_countries` | 200 unique six-digit BINs, Visa from `4`, Mastercard from `51` to `55`, the counts of the table above | SRC-1.7, SRC-C.8 |
| `test_build_payments_card_data_only_bin_and_last4` | `card_last4` is four digits; no other card number column | SRC-C.8 |
| `test_build_payments_risk_score_distribution` | Mean 0.12 ± 0.01; from 0 to 1; median below 0.06 | SRC-1.8 |
| `test_build_payments_approvals` | 92% approved; each has `00`, a six-digit `auth_code` and no decline fields | SRC-1.2 |
| `test_build_payments_risk_engine_blocks` | Every score ≥ 0.85 and only those: risk engine, hard, no codes; about 0.4% of attempts | SRC-1.3 |
| `test_build_payments_issuer_declines` | 60% soft with `51` or `91`, 40% hard with `05`, `14`, `54` or `43` | SRC-1.4 |
| `test_build_payments_same_seed_same_rows` | Two builds with seed 42 are equal; seed 43 differs | SRC-C.4 |
| `test_summarize_payments_counts` | The report's lines on the hand-made month | — |
| `test_summarize_payments_rows_differ_from_counts_raises_error` | Payments built from other day counts | — |
| `test_build_payments_missing_column_raises_error` | Slots without `payment_index` | — |
| `test_build_payments_unknown_segment_raises_error` | A slot of a segment with no channel rule | — |
| `test_summarize_payments_missing_column_raises_error` | Payments without `decline_source` | — |

## Decisions to make

**A. Which task decides when a merchant sells.** The plan puts "payments start only after the merchant exists, and stop when it closes" in task 16, but this task can't share a day's volume out without knowing which merchants sell that day.

- **A1 (recommended):** here, in `build_merchant_payment_dates`. Task 16 keeps the payment paths and settlement; its plan line loses that sentence, in this PR.
- A2: here, every merchant sells every day, and task 16 drops the payments of inactive merchants. The daily volume would then fall short of SRC-G.2 by the inactive merchants' share.

**B. Suspended merchants.** The spec says closed merchants stop; it doesn't say whether a suspended merchant still sells.

- **B1 (recommended):** no payments while suspended. Risk suspends processing, and a suspended merchant's disputes on past sales then stand out against no new sales.
- B2: it sells until it is closed.

**C. How a merchant's count for a day is drawn from its expected count.**

- **C1 (recommended):** the whole part, plus one with the chance of the fraction (2.25 gives 2, or 3 a quarter of the time). The average is exact and it needs one draw; the day-to-day spread is smaller than real data, which SRC-V.1 doesn't check.
- C2: a Poisson draw. Closer to real day-to-day noise, but Spark has no Poisson draw from a hash: it needs a normal approximation for large counts and a lookup for small ones.

**D. Time of day.** Each payment needs an `event_ts`, but the spec doesn't say at what time of day people pay. Paying at a restaurant or in a shop (card-present) happens while the place is open, mostly at lunch and dinner. Paying online (card-not-present) can happen at any hour, mostly in the evening. The proposal draws each payment's time in three steps:

1. **The day** is the merchant's `sale_date`, a US Eastern date, the same day the volume of steps 1 to 5 of the worked example was counted for.
2. **The hour** is drawn from the channel's profile below. Each number is the weight of *each* hour in its column, so an hour with weight 4 is twice as likely as an hour with weight 2. Card-present payments only happen from 7:00 to 22:59.
3. **The minute and second** are drawn uniformly within the hour. The Eastern time is then converted and stored in UTC (SRC-C.5).

| Eastern hours | 0–5 | 6–8 | 9–10 | 11–13 | 14–16 | 17–20 | 21–22 | 23 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Card-not-present: weight of each hour | 1 | 2 | 4 | 4 | 4 | 5 | 5 | 2 |
| Card-not-present: share of the day | 8% | 8% | 11% | 16% | 16% | 26% | 13% | 3% |
| Card-present: weight of each hour | 0 | 1 (7–8 only) | 2 | 5 | 3 | 5 | 2 | 0 |
| Card-present: share of the day | 0% | 4% | 7% | 28% | 17% | 37% | 7% | 0% |

So a card-present payment falls at lunch (11–13) 28% of the time and at dinner (17–20) 37% of the time, and never at night. A card-not-present payment falls at night (0–5) 8% of the time.

Two edge cases follow from storing Eastern times in UTC:
- **Clocks going forward.** On the second Sunday of March, Eastern time skips from 2:00 to 3:00, so a drawn time such as 2:30 doesn't exist. Spark moves it an hour on (3:30), as the calendar module already documents. This only affects card-not-present payments, the only ones at that hour.
- **The last evening of the window.** On `end_date`, 2026-10-31, a payment after 20:00 Eastern is after midnight UTC, on 1 November. It stays in this table, and the sources drop it because nothing arrives after `end_date` (SRC-C.1).

Options:
- **D1 (recommended):** the two profiles above.
- D2: one flat profile for both channels, every hour equally likely. Simpler, but restaurants would take payments at 4:00, and the hourly files would be the same size all day.

**E. The weekly factors.** The spec names the pattern but not the numbers. Each segment's factors average 1 over a week, so the weekly pattern doesn't change the volume:

| Segment | Mon–Thu | Fri | Sat | Sun |
| --- | --- | --- | --- | --- |
| E-commerce, subscriptions | 1.08 | 1.08 | 0.80 | 0.80 |
| Restaurants | 0.85 | 1.25 | 1.30 | 1.05 |
| Retail | 1.00 | 1.00 | 1.00 | 1.00 |

- **E1 (recommended):** as above; retail is flat, since the spec gives it no pattern.
- E2: other numbers you choose.

**F. The ticket's spread.** SRC-1.6 gives the means and the bounds, not the spread.

- **F1 (recommended):** a log-normal with σ = 0.8 for every segment, its μ set so the mean is the segment's (`ln(mean) - σ²/2`). Fewer than 3 in 100,000 tickets fall outside $1 to $5,000; they are moved to the bound.
- F2: a wider σ = 1.0 for e-commerce, for the occasional large order.

**G. Card attributes.**

- **G1 (recommended):** the BIN pool above, where each BIN carries its brand, type and country, so the three always agree.
- G2: brand, type and country drawn on their own for each payment. Simpler, but one BIN would show up as both credit and debit.

**H. The risk score's shape.** SRC-1.8 asks for a beta distribution with mean 0.12, and SRC-1.3 for about 0.4% of scores at 0.85 or above. Spark has no beta draw.

- **H1 (recommended):** the Kumaraswamy distribution, a beta look-alike that can be drawn from one uniform number: `(1 - (1 - u)^(1/1.94))^(1/0.37)`. With a = 0.37 and b = 1.94 its mean is 0.12 and 0.40% fall at 0.85 or above, so the blocks come out of the score as SRC-1.3 says. The link to fraud (SRC-1.8's "higher on fraud disputes") goes to task 23: disputes come later and read the payments, so task 23 picks fraud disputes more often among high scores, and this task doesn't need to know about disputes.
- H2: a mixture: 99.6% from a low beta-like shape, 0.4% uniform from 0.85 to 1. The block share is exact by construction, but the score has a visible step at 0.85.

**I. The decline codes within each type.** SRC-1.4 lists them without shares.

- **I1 (recommended):** soft: `51` 75%, `91` 25%; hard: `05` 55%, `14` 15%, `54` 15%, `43` 15%. Insufficient funds and "do not honor" are the most common real declines.
- I2: equal shares within each type.

**J. The hidden columns.**

- **J1 (recommended):** only `segment`, which refunds and disputes read for their rates. `sale_date` is the Eastern date of `event_ts`, so later tasks can compute it.
- J2: also keep `sale_date` and `payment_index`, to save later tasks the conversion.

**K. The report.**

- **K1 (recommended):** the "payments report" described above, logged for each sale month.
- K2: only the payments count.

**L. Where the code goes.** The plan's layout has one `payments.py` for volume, authorization, capture, void, expiry and settlement.

- **L1 (recommended):** `payment_volume.py` for the merchant days and the counts, and `payments.py` for each payment's authorization, which task 16 extends with the paths. Each class then has one job, as task 13b did for the merchants. The plan's code layout gets the new file in this PR.
- L2: everything in `payments.py`.

## Decisions made

- **M. The report's expected counts (2026-12-14).** Found while writing the code: slots exist only for payments, so a report summing `expected_count` over them misses the merchant days drawn as 0. The count step is split out: `count_merchant_payment_dates` keeps every merchant day with its `expected_count` and `payment_count`, `build_payment_slots` only turns them into rows, and `summarize_payments` reads the day counts.
- **N. The day of the week (2026-12-14).** The weekly pattern needs the weekday of `sale_date`. The calendar's private `_get_weekday_index` becomes the public `BusinessCalendar.get_weekday_index`, with the calendar's null check, rather than a second copy of the formula.
- **O. Output tables (2026-12-14).** The spec shows an example of each output table, under its module, so a reader sees the grain and the columns of each step before reading the code.
- **P. Payments after their version (2026-12-14, `/code-review` finding 1).** A version covered its whole Eastern day, but a payment's time was drawn from any hour, so a payment could come before its merchant's onboarding, or carry an MCC that took effect later that day (SRC-1.1: "at the time of the payment"). The merchant dates now carry `sells_from_second`, the Eastern time of the version's `updated_at` on its first day (0 on the others), and `_add_event_ts` squeezes the channel's hours (7:00 to 23:00 card-present, the whole day card-not-present) into the part of the day from that second, keeping the profile's shape. The day's count doesn't change. Versions start in working hours (8:00 to 20:00), so card-present payments always have room before 23:00; a version starting later stops the job. Chosen over keeping whole days (weaker SRC-1.1) and over drawing the time first and then the version (a bigger change).
- **Q. `/code-review` nits (2026-12-14).**
  1. An unknown or null `change_kind` stopped nothing and could change the order of versions at the same time between runs: it now stops the job, naming the value and the merchant.
  2. `build_utc_timestamp`'s docstring said no rule uses the daylight-saving hours; it now names card-not-present payments and what happens to them.
  3. `_add_amount` gave an unknown segment a null amount: it now stops the job.
  4. The BIN pool test moved to `TestBuildCardBins`.
  5. The loop checking a dict of column types is now `check_column_types` in `core/checks.py`, used by both modules. The calendar's private time-of-day helper also became public, `get_eastern_seconds_after_midnight`, for decision P, and `is_in_working_hours` uses it.
  6. The input columns' types are built from `MERCHANT_COLUMN_TYPES` and `CHANGE_COLUMN_TYPES` rather than repeated.
  7. A comment in `build_payment_slots` now says days without payments are dropped.
- **A–L (2026-12-14):** all approved as recommended: A1, B1, C1, D1, E1, F1, G1, H1, I1, J1, K1, L1. The plan now gives task 15 the days a merchant sells (A1) and lists `payment_volume.py` in the code layout (L1).

## Result

- **Code:** `business_rules/payment_volume.py` (`PaymentVolume`) and `business_rules/payments.py` (`PaymentBuilder`, `CARD_BINS`). `BusinessCalendar.get_weekday_index` and `get_eastern_seconds_after_midnight` are now public (decisions N, Q), and `core/checks.py` has `check_column_types` (decision Q).
- **`/code-review`:** finding 1 fixed as decision P; the seven nits fixed (decision Q).
- **The hand-made month (40 merchants, March 2026, scale 0.001):** the payments report reads
  - payments per day: 504 over 31 days (window average 500, before growth and season)
  - payments: 15615 (expected 15604, range 15541 to 15668) ok
  - approved: 14378 (expected 14366, range 14230 to 14501) ok
  - issuer declines: 1176 (expected 1186, range 1054 to 1319) ok
  - risk engine blocks: 61 (expected 63, range 31 to 95) ok
- **Tests:** 581 pass locally and in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage. The rule coverage command now finds tests for SRC-G.2, SRC-1.1 to SRC-1.8 and SRC-C.8, and no unknown IDs.
- **Not yet:** a run on the spec run's full months; that happens when task 29 saves the tables.
