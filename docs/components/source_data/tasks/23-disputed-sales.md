# Task 23: Disputed sales

**Status:** done · **PR:** [#55](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/55) · [Plan](../plan.md)

## Why this task is needed

Disputes are what this project is about. Without them:

- there is no dispute rate (M1, M3, M5): the headline metric and the acquirer's warning;
- the drifting merchants of task 13c have a planned dispute rate but no disputes, so Risk's reactions in the merchant versions answer nothing visible;
- the expired alerts of task 20 that should become chargebacks (SRC-7.4) never do;
- tasks 24 to 27 (outcomes, rounds, notifications, case actions) have nothing to work on.

This task decides, for each sale month, **which settled sales are disputed, when the dispute arrives, for how much and why**. The result is a hidden business rules table, `disputes`, one row per dispute. What happens next (accepted, expired, fought, won or lost) is task 24; later rounds, task 25; the files, tasks 26 and 27.

It also builds two things the plan assigns here:

- **The chargebacks after expired alerts.** Task 20 already drew which expired alerts become chargebacks and on what day (`chargeback_date`, task 20's decision F1). This task turns each of them into a dispute.
- **The unmatched reference trap (SRC-T.2).** 0.3% of disputes carry an `acquirer_reference` that matches no settlement line. It is decided once here, so every notice of the dispute (task 26) carries the same wrong reference.

## The rules, from the spec

- **SRC-6.4 Which sales:** each settled sale has a dispute probability built from its merchant's segment (subscriptions highest, restaurants and retail lowest), its risk tier, a per-merchant factor, and a portfolio trend calibrated to the targets. A payment has at most one dispute, and a fully refunded payment is never disputed.
- **SRC-6.5 When:** 1 to 120 days after the sale, about 60% within 30 days, 85% within 60 days, the rest up to 120. Notices arrive only on business days.
- **SRC-6.6 Amount:** the full sale amount in 92% of disputes, part of it in 8% (mostly `processing_error`).
- **SRC-6.7 Reason category by segment:** e-commerce mostly `fraud` and `merchandise_not_received`; subscriptions mostly `subscription_cancelled`; restaurants and retail mostly `processing_error` and `fraud`. The reason code is then picked from the network's codes for that category.
- **SRC-1.8 (second half):** the risk score is higher on payments that later turn out to be fraud disputes (left to this task by task 15's decision H1).
- **SRC-7.4:** 80% of expired alerts become a chargeback 3 to 20 days later, with the same `acquirer_reference` (the day is task 20's `chargeback_date`).
- **SRC-B.1:** M1 (disputes received in a month ÷ sales settled in that month) about 0.31% through October 2025, then rising steadily to about 0.46% by October 2026.
- **SRC-B.2:** the drifting merchants' disputes follow their planned dispute rate (task 13c's `build_planned_dispute_rate`), about `DISPUTE_DELAY_DAYS` (30) after the sale.
- **SRC-T.2:** 0.3% of disputes have an `acquirer_reference` that matches no settlement line.
- **SRC-C.12:** dispute IDs are `dsp_` plus a code.
- **SRC-V.1:** about 12,500 disputes over the spec's 24 months (14 to 21 new a day at 1%).

## Worked example

Three settled sales of March 2026 (the payments table after task 16, the refunds and alerts of tasks 19 and 20):

| payment_id | Merchant (segment, tier) | captured_amount | card_brand | risk_score | What happens |
| --- | --- | --- | --- | --- | --- |
| pay_8F3K2Q7A1B | mer_00412 (subscriptions, medium) | 29.99 | visa | 0.08 | Drawn as disputed: received 24 days later |
| pay_3DDAMRTXA9 | mer_00118 (retail, low) | 64.00 | mastercard | 0.05 | Not disputed |
| pay_2H7R5N4M8T | mer_00412 | 65.00 | mastercard | 0.21 | Alert expired; `chargeback_date` 2026-03-27 |

**Probability of pay_8F3K2Q7A1B** (decisions A1, C1): the month's portfolio target is 0.37% (March 2026 is on the rise from 0.31% to 0.46%). The sale's weight is subscriptions 2.0 × medium 1.0 × mer_00412's factor 1.15 = 2.30. Divided by the month's average weight of eligible sales (say 1.05) and scaled for the disputes that drifting merchants and alerts already bring (say × 0.93), its probability is 0.37% × 2.30 / 1.05 × 0.93 ≈ 0.75%.

The disputes table gets two rows:

| dispute_id | payment_id | acquirer_reference | network | dispute_amount | reason_category | reason_code | received_ts | origin |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| dsp_K82J1A6T3W | pay_8F3K2Q7A1B | 24692166075000012345671 | visa | 29.99 | subscription_cancelled | 13.2 | 2026-04-09T16:00:00Z | sale |
| dsp_5R9C2W7M4Q | pay_2H7R5N4M8T | 24692166068000009876543 | mastercard | 65.00 | fraud | 4837 | 2026-03-27T14:00:00Z | alert |

- The first: subscriptions draw `subscription_cancelled` most often; Visa's code for it is 13.2. Received 24 days after the sale, in one of the four business-day batches (14, 16, 18 or 20 UTC).
- The second comes from the expired alert, in the first batch on or after its `chargeback_date`. It is not drawn again by the probability: a payment has at most one dispute.

## What will be built

### `reference/seed_reader.py` (changed): the reason codes

- `ReasonCode`, a frozen dataclass: `network`, `reason_code`, `reason_category`, `valid_from`, `valid_to` (None when open).
- `SeedReader.get_reason_codes() -> tuple[ReasonCode, ...]`, read from `reason_codes.csv` with the same checks as the other seeds: missing columns, empty cells, bad dates, `valid_to` before `valid_from`, an unknown category (not one of the five).

### `business_rules/dispute_probability.py`: `DisputeProbability`

Works out each eligible sale's dispute probability (SRC-6.4, SRC-B.1, SRC-B.2), for one sale month.

**Constants (decisions C1, A1):**

| Constant | Value |
| --- | --- |
| `SEGMENT_WEIGHTS` | ecommerce 1.2, subscriptions 2.0, restaurants 0.5, retail 0.5 |
| `TIER_WEIGHTS` | low 0.6, medium 1.0, high 1.8 |
| `MERCHANT_FACTOR_SPREAD` | 0.4: each merchant's factor is `e^(0.4 z − 0.08)`, z a standard normal drawn on its `merchant_id`, so the factors average 1 |
| `TREND_START_RATE`, `TREND_END_RATE` | 0.0031 and 0.0046 |
| `TREND_RISE_START`, `TREND_RISE_END` | 2025-10-31 and 2026-10-31: the rate is flat before, rises in a straight line between, flat after |

**What it does,** in `add_dispute_probability(settled_sales, versions, drift_plans, alert_chargeback_count)`. The settled sales carry an `is_eligible` column (decision I1), and only the eligible ones come back:

1. **Target:** each sale's target is the trend on its sale date plus `DISPUTE_DELAY_DAYS`, so the disputes it brings land in the month the target names (M1 counts disputes by the month they are received).
2. **Weight:** segment × tier at the time of the sale (decision B1, from the merchant versions) × merchant factor.
3. **Drifting merchants:** while a merchant's drift plan gives a planned rate on the sale date, that rate is the sale's probability, and its weight doesn't count in step 4.
4. **Calibration (decisions A1, I1):** the other eligible sales' probabilities are their weight × one scale for the month, chosen so the month's expected disputes equal the sum of the targets over all the settled sales: the expected disputes of the drifting merchants and the month's alert chargebacks are taken off first. This costs one aggregation of the month's sales.

The month's scale, the expected disputes and their variance are kept for the report (`get_month_totals`, a `MonthDisputeTotals`). `build_merchant_factor` is public, for its test.

### `business_rules/disputes.py`: `DisputeBuilder`

```python
dispute_builder = DisputeBuilder(scenario, calendar, seed_reader.get_reason_codes())
disputes = dispute_builder.build_disputes(
    payment_paths, refunds, alerts, versions, drift_plans
)
dispute_builder.summarize_disputes(disputes, payment_paths).write_to_log(logger)
```

`payment_paths`, `refunds` and `alerts` are one sale month's (the refunds hold the ordinary and alert refunds, task 21's decision A1); `versions` and `drift_plans` cover the whole history.

**The steps,** each a `DataFrame -> DataFrame` method:

| Step | What it does | Rules |
| --- | --- | --- |
| `_flag_eligible_sales` | The settled payments, flagged `is_eligible` unless fully refunded or alerted (decisions H1, I1) | SRC-6.4 |
| `_pick_disputed_sales` | `DisputeProbability`, then a uniform draw on `payment_id` below the probability | SRC-6.4, SRC-B.1, SRC-B.2 |
| `_add_received_ts` | A delay of 1 to 30 days (60%), 31 to 60 (25%) or 61 to 120 (15%), uniform within its band; the sale's Eastern date plus the delay, at least the day after the settlement date (decision J1), rolled to the next business day, or back to the Friday before if the next would pass 120 days; one of the four batch hours, drawn (decision F1) | SRC-6.5 |
| `_build_alert_chargebacks` | One dispute per alert with a `chargeback_date`, received in the first batch on or after 14:00 UTC that day, or the next business day's first batch; the amount is the alert's | SRC-7.4 |
| `_add_reason` | The category, drawn by segment (decision D1), with the fraud weight × `risk_score` / 0.12 (decision E1); then a code drawn among the network's codes for that category valid on the received date | SRC-6.7, SRC-1.8 |
| `_add_amount` | Partial with a 35% chance for `processing_error` and 3.5% for the other categories (about 8% overall, decision D1); a partial dispute is 10% to 90% of the captured amount, rounded half up to the cent, at least $0.01 | SRC-6.6 |
| `_add_network_reference` | 0.3% of disputes get the reference the sale would have had one business day later: a valid 23-digit reference with a correct check digit that no settlement line carries (decision G1); the others the sale's own | SRC-T.2 |
| `_add_dispute_id` | `dsp_` from the payment's sequence number: a payment has at most one dispute | SRC-C.12 |

The alert chargebacks go through `_add_reason`, `_add_amount` (their amount stays the alert's), `_add_network_reference` and `_add_dispute_id` like the others.

**The disputes table, `DISPUTE_COLUMN_TYPES`:**

| Column | Type | Meaning |
| --- | --- | --- |
| dispute_id | string | `dsp_…` |
| payment_id | string | The disputed sale |
| merchant_id | string | Its merchant |
| acquirer_reference | string | As the network reports it: the sale's, or the unmatched one (SRC-T.2) |
| network | string | The card brand: `visa` or `mastercard` |
| captured_amount | decimal(18,2) | The sale's amount |
| dispute_amount | decimal(18,2) | Full or partial |
| reason_category | string | One of the five |
| reason_code | string | From the seed |
| received_ts | timestamp | The batch time of the `chargeback_opened` notice |
| origin | string | `sale` (drawn by the probability) or `alert` (after an expired alert) |
| is_unmatched_reference | boolean | Hidden: the SRC-T.2 trap |
| sequence_number | bigint | Hidden: the payment's |

**The report** ("disputes report") on one sale month:

```
disputes report
disputes: 58 (54 sale, 4 alert); month's scale 0.94
received within 30 days: 34 (expected 35, range …) ok
received within 60 days: 49 (expected 49, range …) ok
partial disputes: 5 (expected 5, range …) ok
unmatched references: 0 (expected 0, range 0 to 1) ok
sale disputes: 54 (expected 52, range …) ok
alert chargebacks: 4 (expected 4) ok
categories: 20 fraud, 12 merchandise_not_received, …
mean risk score: fraud 0.19, others 0.11
```

(Numbers for illustration; the hand-made month's real ones go in the Result.) The sale disputes are checked against the sum of their probabilities; the alert chargebacks exactly against the alerts with a `chargeback_date`.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| An input lacks a column the builder reads, or it has another type | `KeyError` / `TypeError`, naming the column | `check_column_types` (core) |
| A sale of a segment or tier without a weight | The job stops, naming the segment or tier and the payment | new |
| A sale without a merchant version on its date | The job stops, naming the payment | new |
| No reason code valid for a network and category on the received date | The job stops, naming the three | new |
| The month's drifting merchants and alerts already bring more disputes than its target | `ValueError` naming the month and both numbers | new, in `DisputeProbability` |
| The reason code seed lacks a column, has an empty cell, a bad date or an unknown category | `ValueError` naming the file, row and column | `SeedReader`'s helpers |
| The disputes have two rows for one payment | `ValueError` in the report | `check_count_matches` |

**Moved for reuse:** the versions' tie order, `build_change_order`, moves from `payment_volume.py` to `merchant_changes.py`, as the merchant days and the disputes both read versions as of a time. `refunds.take_share` (rounding a share of an amount to the cent) becomes public for the partial disputes. `MerchantDrift.build_planned_dispute_rate` becomes a static method: it reads only the plan's columns, so the disputes call it without building a planner. `payments.RISK_SCORE_MEAN` (0.1200) is worked out from the Kumaraswamy shapes, for decision E1.

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `draw_normal`, `choose_weighted`); `IdFactory.build_coded_id` and `build_acquirer_reference` (task 16); `BusinessCalendar` (`get_eastern_date`, `add_business_days`, `is_business_day`, `roll_to_business_day`); `is_settled_payment` and `PAYMENT_PATH_COLUMN_TYPES`; `REFUND_COLUMN_TYPES`; `ALERT_COLUMN_TYPES`; `VERSION_COLUMNS` and the tier names; `MerchantDrift.build_planned_dispute_rate`, `DRIFT_PLAN_COLUMN_TYPES` and `DISPUTE_DELAY_DAYS` (task 13c); `CountReport` and its check builders; `SeedReader`'s file and row checks. The network batch hours (14, 16, 18, 20 UTC) get a constant here, `DISPUTE_BATCH_HOURS`, which task 26 passes to `NetworkBatchFiles`, as task 20 did for alerts.

**Not in this task:**

- `respond_by`, the first round's outcome and its timing: task 24.
- Pre-arbitration and arbitration: task 25.
- The notifications and their cardholder name and email: task 26.
- Saving the disputes by sale month: task 29.
- M1 by month, the watch band count and the written-off amount on the full run: task 31, which may tune the weights.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-6.4 Which sales | Eligible sales only, one dispute per payment, the probability's four parts and the month's calibration | — |
| SRC-6.5 When | 1 to 120 days, 60% within 30, 85% within 60; business-day batches only | — |
| SRC-6.6 Amount | 92% full, 8% partial, mostly `processing_error` | — |
| SRC-6.7 Reason category by segment | The category mix by segment; codes from the seed, of the network | — |
| SRC-1.8 Risk score | Fraud disputes have a higher mean risk score | — |
| SRC-7.4 Expired alerts | Each alert with a `chargeback_date` gets one dispute, with the alert's reference | — |
| SRC-T.2 Unmatched references | 0.3% of disputes, with a valid reference no sale line carries | Task 26 (in the files) |
| SRC-B.1 Rising dispute rate | The trend and the month's calibration | Task 31 (M1 by month) |
| SRC-B.2 Drifting merchants | Their disputes follow the planned rate | Task 31 (M5) |
| SRC-C.12 IDs | `dsp_` IDs, unique | — |
| SRC-C.4 Reproducibility | The same inputs give the same disputes | — |

## Tests

The hand-made month (`tests/generator/conftest.py`) has about 14,000 settled sales, so about 55 disputes: enough to check the table's shape, too few for the shares. The shares are tested on hand-made sales, in thousands, as in tasks 21 and 22.

### `tests/generator/business_rules/test_dispute_probability.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestDisputeProbability.test_add_dispute_probability_expected_count_meets_target` | Hand-made sales of one month, 10% not eligible: the eligible sales' probabilities (drifting included) plus the alert disputes add up to the targets of all the settled sales (decision I1); the totals' variance | SRC-B.1, SRC-6.4 |
| `test_add_dispute_probability_trend_flat_then_rising` | The target on sale dates before, during and after the rise, shifted by `DISPUTE_DELAY_DAYS` | SRC-B.1 |
| `test_add_dispute_probability_segment_and_tier_order` | Every segment on a low, a medium and a high merchant: each probability is scale × segment × tier × merchant factor | SRC-6.4 |
| `test_add_dispute_probability_tier_at_sale_time` | A merchant raised from medium to high mid-month: sales after the raise weigh 1.8 times; of two versions at the same time, the later `ChangeKind` holds | SRC-6.4 |
| `test_add_dispute_probability_merchant_factor_mean_one` | 20,000 merchant IDs: factors average about 1 and are the same on every run | SRC-6.4, SRC-C.4 |
| `test_add_dispute_probability_drifting_merchant_follows_plan` | A drifting merchant's sale gets its planned rate; outside its drift, its normal probability | SRC-B.2 |
| `test_add_dispute_probability_target_below_fixed_disputes_raises_error` | Alerts bringing more disputes than the target raise `ValueError` | — |
| `test_add_dispute_probability_negative_alert_count_raises_error` | `alert_chargeback_count` of -1 | — |
| `test_add_dispute_probability_unknown_segment_stops_the_job` | A segment, or a tier, without a weight | — |
| `test_add_dispute_probability_sale_without_version_stops_the_job` | A sale before its merchant's first version | — |
| `test_get_month_totals_before_calibration_raises_error` | Totals asked before any month | — |
| `test_add_dispute_probability_drifting_merchant_counts_all_settled_sales` | 2 of a drifting merchant's 10 sales not eligible: the 8 eligible bring the planned rate × 10 (review finding 2) | SRC-B.2 |
| `test_add_dispute_probability_no_ordinary_sale_for_remaining_target_raises_error` | Target left but every eligible sale drifting (review finding 3) | — |

### `tests/generator/business_rules/test_disputes.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestDisputeBuilder.test_build_disputes_columns_in_order` | `DISPUTE_COLUMN_TYPES`, on the hand-made month | — |
| `test_build_disputes_only_eligible_sales` | On the hand-made month: every sale dispute is of a settled payment, none fully refunded, none with an alert; one dispute per payment | SRC-6.4 |
| `test_add_received_ts_delay_shares` | 20,000 hand-made disputed sales: 1 to 120 days; shares within 30 and 60 days in range; always after the settlement date (decision J1); every `received_ts` a business day at 14, 16, 18 or 20 UTC | SRC-6.5 |
| `test_add_received_ts_weekend_near_window_end_rolls_back` | 40,000 sales of a Friday whose 120th day is a Saturday: none after the window, the Friday before gets about twice Thursday's count | SRC-6.5 |
| `test_add_reason_category_mix_by_segment` | 20,000 hand-made disputes per segment: each category's share in range | SRC-6.7 |
| `test_add_reason_code_of_network_and_category` | Every code is in the seed, of the dispute's network and category, and every seed code is used | SRC-6.7 |
| `test_add_reason_fraud_has_higher_risk_score` | 20,000 hand-made disputes with risk scores from 0.005 to 0.495: fraud's mean risk score above 1.5 times the others' | SRC-1.8 |
| `test_add_amount_partial_amounts` | Hand-made disputes: about 8% partial, most of them `processing_error`; each partial 10% to 90% of the captured amount, at least $0.01, two decimals; alert chargebacks never partial | SRC-6.6 |
| `test_build_disputes_alert_chargebacks` | On the hand-made month: one dispute per alert with a `chargeback_date`, in the first batch on or after that day, with the alert's reference, network and amount, `origin = alert` | SRC-7.4 |
| `test_add_network_reference_unmatched_references` | 20,000 hand-made disputes: about 0.3% flagged; each flagged reference is 23 digits with a valid check digit and matches no sale's reference | SRC-T.2 |
| `test_build_disputes_ids_unique` | `dsp_`, 10-character code, unique | SRC-C.12 |
| `test_build_disputes_same_inputs_same_disputes` | Built again by another builder, with different partitions: identical rows | SRC-C.4 |
| `test_add_reason_no_valid_reason_code_stops_the_job` | A seed with no Mastercard `fraud` code | — |
| `test_build_alert_chargebacks_payment_missing_stops_the_job` | An alert chargeback whose payment is not in the payments | — |
| `test_build_disputes_missing_column_raises_error` | Alerts without `chargeback_date` raise `KeyError` naming it | — |
| `test_create_window_within_second_band_raises_error` | A dispute window of 60 days | — |
| `test_summarize_disputes_counts` | The report's lines on the hand-made month | SRC-6.4 to SRC-6.6, SRC-7.4, SRC-T.2, SRC-B.1 |
| `test_summarize_disputes_two_disputes_on_one_payment_raises_error` | A disputes table with a payment twice raises `ValueError` | — |
| `test_summarize_disputes_unsettled_payment_raises_error` | A dispute on a declined payment | — |
| `test_summarize_disputes_missing_alert_chargebacks_raises_error` | The alert chargebacks left out | — |
| `test_summarize_disputes_before_build_raises_error` | A report from a builder that built nothing | — |

The steps that the shares are tested on (`_add_received_ts`, `_add_reason`, `_add_amount`, `_add_network_reference`) are called directly on hand-made rows: through `build_disputes`, the calibration keeps the disputes near 0.3% of the sales, so 20,000 disputes would need millions of sales.

### `tests/generator/reference/test_seed_reader.py` (changed)

| Test | Cases | Rules |
| --- | --- | --- |
| `TestSeedReader.test_get_reason_codes_reads_the_seed` | The real seed: 20 codes, both networks, every category on each network | SRC-R.1 |
| `test_get_reason_codes_unknown_category_raises_error` | A row with category `billing` | — |
| `test_get_reason_codes_valid_to_before_valid_from_raises_error` | A row whose dates are reversed, or equal | — |
| `test_get_reason_codes_missing_column_raises_error` | A seed without `reason_category` | — |
| `test_get_reason_codes_reads_valid_to` | A row with an end date | — |
| `test_get_reason_codes_malformed_row_raises_error` | An empty network, code or category; a short row; a bad date | — |

## Decisions to make

**A. How the trend is calibrated.** SRC-B.1 gives the portfolio's M1 by month, but the probability is built from weights whose average depends on each month's mix of segments, tiers and merchants, and the drifting merchants and alert chargebacks add disputes of their own.

- **A1 (recommended):** calibrate each sale month on its own sales: one scale per month, so that the expected disputes (ordinary, drifting and alert) equal the month's target. The targets hold by construction, whatever the weights; the cost is one aggregation per month.
- A2: fixed weights normalized to an average of 1 from the spec's mixes, with a constant tuned in task 31 on the full run. No extra Spark job, but the target only holds after tuning, and each change of weights needs a new full run.

**B. Which tier a sale counts with.** SRC-6.4 says "its risk tier".

- **B1 (recommended):** the merchant's tier on the day of the sale, from the merchant versions. Question 16 (dispute rates by tier at the time of the sale) then shows a real link. A merchant has a few versions, so the join is broadcast.
- B2: the merchant's starting tier. Simpler, but the weekly tier reviews (about 1% of merchants a week) then never change a merchant's disputes.

**C. The weights.** The spec only gives their order.

- **C1 (recommended):** segment ecommerce 1.2, subscriptions 2.0, restaurants 0.5, retail 0.5; tier low 0.6, medium 1.0, high 1.8; merchant factor log-normal with spread 0.4 (most merchants between 0.5 and 2 times their segment's rate). With a normal rate near 0.4% and that spread, few ordinary merchants reach the 0.75% watch line on their planned rate, so the M5 watch band is mostly the drifting merchants, as SRC-B.2 intends. Task 31 checks it on the full run.
- C2: a wider merchant factor (spread 0.6). More variety between merchants, but more ordinary merchants near the watch line.

**D. The reason categories and partial amounts.** The spec says "mostly".

- **D1 (recommended):** the category shares by segment below; a partial dispute with a 35% chance for `processing_error` and 3.5% for the others, which gives about 8% partial, about 60% of them `processing_error`.

  | Segment | fraud | merchandise_not_received | not_as_described | subscription_cancelled | processing_error |
  | --- | --- | --- | --- | --- | --- |
  | ecommerce | 45 | 30 | 15 | 5 | 5 |
  | subscriptions | 20 | 5 | 5 | 60 | 10 |
  | restaurants | 35 | 5 | 10 | 0 | 50 |
  | retail | 35 | 10 | 15 | 0 | 40 |

- D2: draw partial first (8%), then force most partial disputes to `processing_error`. Exact 8%, but it bends each segment's category mix.

**E. How the risk score signals fraud (SRC-1.8).**

- **E1 (recommended):** when the category is drawn, the `fraud` weight is multiplied by the sale's risk score ÷ 0.12 (the score's mean), so fraud is picked more often on high scores and as often as D1 says on average. Only the category changes; who is disputed doesn't.
- E2: raise the dispute probability itself with the risk score for every sale. The signal is stronger, but the probability then has a fifth part the spec doesn't list.

**F. Landing on a business day within 120 days.** A delay of 120 days can fall on a weekend, and moving it to Monday would pass the 120-day window.

- **F1 (recommended):** roll a weekend day forward to Monday, unless that passes 120 days after the sale; then back to Friday. The batch hour is drawn among the four. Mondays get a little more, as real Monday batches do.
- F2: draw the delay in business days, then convert. Never on a weekend, but the 30/60/120 shares are then in business days, not the spec's days.

**G. The unmatched reference (SRC-T.2).**

- **G1 (recommended):** decided here, in the disputes table: the reference the sale would have had if cleared one business day later. It looks real (23 digits, valid check digit, a plausible date) and no settlement line carries it, because sequence numbers are unique. Every notice of the dispute then carries it.
- G2: a trap in the notifications source (task 26). Traps there run per notice, so the notices of one dispute could differ, and the hidden flag would not be in the disputes table for the tests and task 24.

**H. Which payments can get an ordinary dispute.**

- **H1 (recommended):** settled, not fully refunded, and without an alert. An alerted payment gets its dispute, if any, from the alert (SRC-7.4), so it can't get a second one; a refunded alert is a full refund anyway.
- H2: exclude only the alerts that became chargebacks. An expired alert without a chargeback could then still be disputed later, which SRC-7.4's 80% would no longer describe.

## Decisions made

Approved on 2026-12-17, all with the recommended option:

- **A1:** each sale month is calibrated on its own sales, with one scale per month.
- **B1:** a sale counts with its merchant's tier on the day of the sale, from the merchant versions.
- **C1:** segment ecommerce 1.2, subscriptions 2.0, restaurants 0.5, retail 0.5; tier low 0.6, medium 1.0, high 1.8; merchant factor spread 0.4.
- **D1:** the category mix by segment in the table above; partial with a 35% chance for `processing_error` and 3.5% for the others.
- **E1:** the `fraud` weight is multiplied by the risk score ÷ 0.12 when the category is drawn.
- **F1:** a weekend day rolls forward to Monday, or back to Friday if Monday would pass 120 days after the sale.
- **G1:** the unmatched reference is decided here, as the reference the sale would have had one business day later.
- **H1:** an ordinary dispute only on a settled payment that is not fully refunded and has no alert.

### Found while coding (approved 2026-12-17)

- **I. Which sales the month's target is summed over.** M1 divides the disputes received by all the sales settled in the month, but the spec summed the targets over the eligible sales only. The fully refunded and alerted sales (about 2.5%) were then left out, and M1 would run about 2.5% under its target.
  - **Chosen (I1):** the targets are summed over all the settled sales; the scale is spread over the eligible ones. `add_dispute_probability` takes the settled sales with an `is_eligible` column instead of the eligible sales alone. It is still one aggregation.
  - Not chosen (I2): the targets over the eligible sales only, with M1 about 2.5% low, inside task 31's ±10% check.
- **J. A dispute drawn before its sale settles.** An e-commerce sale can be captured up to 5 days after its authorization and settles 1 or 2 business days later, so up to about 9 days after the sale. A dispute drawn 1 to 8 days after the sale could then arrive before the network had the sale.
  - **Chosen (J1):** a received date on or before the settlement date moves to the next business day after it. It stays within 1 to 120 days and within 30 days, so the shares barely change.
  - Not chosen (J2): as first specified, with a few disputes before their sale settles.

### Code review

`/code-review` on the branch's changes found three important findings. All three were fixed, with the user's approval on 2026-12-17:

1. **`ruff format --check` would fail CI.** A line of four spaces had come into the imports of `tests/generator/conftest.py`. **Fixed:** formatted with ruff.
2. **Drifting merchants came in about 2.5% under their planned rate.** The planned rate was the probability of a drifting merchant's eligible sales only, while M3 and M5 divide by all its settled sales, the same gap as decision I1 at the merchant level. Risk's reactions, timed from the plan, would come slightly before the data crosses the line. **Fixed:** each drifting sale's rate is multiplied by its merchant's settled sales ÷ eligible sales in its drift that month, so its expected disputes equal the planned rate × all its settled sales. Test: `test_add_dispute_probability_drifting_merchant_counts_all_settled_sales`.
3. **A month's target could be missed with no error.** With no ordinary eligible sale but some target left after the drifting and alert disputes, the scale quietly became 0. **Fixed:** `ValueError` naming the month and the disputes left. Test: `test_add_dispute_probability_no_ordinary_sale_for_remaining_target_raises_error`.

Coverage leaves one line untested: the `none` branch of `_format_mean`, for a month with no fraud dispute or none of the other categories. Left as is: the project has no coverage minimum.

## Result

- **Code:**
  - `DisputeProbability` in `business_rules/dispute_probability.py`: segment × tier at the time of the sale × merchant factor, times one scale per sale month that meets the trend target over all the settled sales (decisions A1, B1, C1, I1). Drifting merchants take their planned rate, raised by their settled ÷ eligible sales (review finding 2).
  - `DisputeBuilder` in `business_rules/disputes.py`: the eligible sales (decision H1), the received time (decisions F1, J1), the alert chargebacks, the reason (decisions D1, E1), the amount, the unmatched reference (decision G1) and the `dsp_` ID; and the "disputes report".
  - `SeedReader.get_reason_codes()`.
  - Moved for reuse: `build_change_order` (to `merchant_changes.py`), `take_share` (public), `MerchantDrift.build_planned_dispute_rate` (static), `payments.RISK_SCORE_MEAN`.
- **Spec:** unchanged. **Plan:** task 23 ticked.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - disputes: 57 (51 sale, 6 alert); month's scale 0.002921
  - month's target: 53.7 disputes over the sales of 2026-03-01 to 2026-03-31
  - categories: 12 fraud, 12 merchandise_not_received, 5 not_as_described, 12 subscription_cancelled, 16 processing_error
  - mean risk score: fraud 0.24, others 0.05
  - received within 30 days: 36 (expected 31, range 17 to 45) ok
  - received within 60 days: 43 (expected 43, range 33 to 54) ok
  - partial disputes: 5 (expected 6, range 0 to 15) ok
  - unmatched references: 0 (expected 0, range 0 to 2) ok
  - sale disputes: 51 (expected 48, range 20 to 75) ok
  - alert chargebacks: 6 (expected 6) ok; the shares are tested on 20,000 hand-made disputes
- **Tests:** 788 pass in CI (lint and unit tests, bundle validate and dbt build), with 99% line coverage; the one untested line is the `none` branch of the report's mean risk score. ruff and mypy are clean. The rule coverage command finds tests for SRC-6.4, SRC-6.5, SRC-6.6, SRC-6.7, SRC-1.8, SRC-7.4, SRC-T.2, SRC-B.1, SRC-B.2, SRC-C.12, SRC-C.4 and SRC-R.1, and there are no unknown IDs.
- **`/code-review`:** three important findings, all fixed (see Code review).
- **Not yet:** `respond_by` and the first round's outcomes (task 24); later rounds (task 25); the notifications with the unmatched references (task 26); saving the disputes (task 29); M1 by month and M5 on the full run (task 31).
