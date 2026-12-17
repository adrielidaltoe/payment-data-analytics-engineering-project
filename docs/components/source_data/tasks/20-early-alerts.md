# Task 20: Early alerts

**Status:** done · **PR:** [#52](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/52) · [Plan](../plan.md)

## Why this task is needed

Before a cardholder files a chargeback, their bank can send an **early alert** through the network: "this cardholder is unhappy with this sale". If the merchant refunds quickly, the case ends there and no dispute follows. Disputes resolved this way don't count in Visa's dispute rate, so alerts are one of Corvella's two levers for prevention (business context, "Early alert").

Business question 14 asks how many disputes were resolved early through alerts, and how many could have been. Metric M16, the early resolution rate, is alerts resolved with a refund ÷ (alerts resolved + disputes received). To answer it, the data needs:

- **The alerts (Source 7, task 21):** each alert's `alert_received` event, then either `alert_refunded` or `alert_expired`.
- **The alert refunds (Source 4, task 21):** the merchant's refund, with `reason = dispute_alert`.
- **The chargebacks after expired alerts (task 23):** an alert that expires often becomes a dispute on the same sale.

This task decides each alert once: which sales get one, when it arrives, how it ends, its refund, and which expired alerts become chargebacks and on what day. The sources only project and deliver these facts (task 21), and disputes build the chargebacks (task 23).

## The rules, from the spec

- **SRC-7.2:** about 4 alerts a day, on sales 1 to 60 days old.
- **SRC-7.3:** 60% are refunded within 24 to 72 hours. The gateway sends a refund with `reason = dispute_alert`, the network sends `alert_refunded`, and no chargeback follows.
- **SRC-7.4:** 40% expire: `alert_expired` 72 hours after the alert. 80% of expired alerts become a chargeback 3 to 20 days later, with the same `acquirer_reference`.
- **SRC-4.5:** refunds triggered by an alert use `reason = dispute_alert`.
- **SRC-4.4:** a payment's refunds together never exceed its captured amount.
- **SRC-7.1** (the columns, written in task 21): `alert_event_id`, `alert_id`, `acquirer_reference`, `network` (`visa` or `mastercard`), `alert_type`, `amount`, `alert_ts`. `alert_ts` is "when the event arrived (the batch time)".
- **SRC-F.1:** alerts arrive in network batches at 02:00, 08:00, 14:00 and 20:00 UTC, every day: one every 6 hours.

The spec doesn't say which sales get alerts, how alerts and ordinary refunds share a payment, when the 1 to 60 days start, whether an alert's time is a batch time, what amount an alert carries, or who decides the chargeback's day. Decisions A to G below propose each.

## Worked example

Two settled sales of `mer_00412` (e-commerce), neither with an ordinary refund:

| payment_id | captured_amount | Sale (Eastern) | settlement_date | Alert draws |
| --- | --- | --- | --- | --- |
| pay_7KQ2M4XW8B | 100.00 | 2026-03-04 | 2026-03-05 | Alerted 18 days after the sale; refunded |
| pay_2H7R5N4M8T | 65.00 | 2026-02-20 | 2026-02-23 | Alerted 18 days after the sale; expired; becomes a chargeback |

The alerts table gets two rows:

| alert_id | payment_id | network | amount | received_ts | outcome | refund_ts | refunded_ts | expired_ts | chargeback_date |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alr_3T6W1K9H2P | pay_7KQ2M4XW8B | visa | 100.00 | 2026-03-22T14:00:00Z | refunded | 2026-03-24T07:12:30Z | 2026-03-24T08:00:00Z | — | — |
| alr_8M2Q4C7N1D | pay_2H7R5N4M8T | mastercard | 65.00 | 2026-03-10T20:00:00Z | expired | — | — | 2026-03-13T20:00:00Z | 2026-03-22 |

- **Received:** 18 days after 4 March is Eastern 22 March. The batch is the second of that Eastern day's four: 08:00, **14:00**, 20:00 UTC, and 02:00 UTC the next day (decision D).
- **Refunded:** the merchant refunds 41 hours 12 minutes 30 seconds after the alert arrives (24 to 72 hours). The network's `alert_refunded` comes in the next batch, 08:00 UTC.
- **Expired:** exactly 72 hours after the alert, which is always a batch time, since batches come every 6 hours. The chargeback is opened 9 days after the Eastern date of the expiry, 13 March (decision F).

The refunded alert also adds a row to the refunds table:

| refund_id | payment_id | refund_ts | refund_amount | reason | batch_id | settlement_date |
| --- | --- | --- | --- | --- | --- | --- |
| ref_5V8N2K4T7Q | pay_7KQ2M4XW8B | 2026-03-24T07:12:30Z | 100.00 | dispute_alert | bat_20260324_00412 | 2026-03-25 |

## What will be built

### `business_rules/alerts.py`: `AlertBuilder`

A new entity table, one row per alert, and the alert refunds in task 19's refunds table format.

```python
alert_builder = AlertBuilder(scenario, calendar)
alerts = alert_builder.build_alerts(payment_paths, refunds)
alert_refunds = alert_builder.build_alert_refunds(alerts)
alert_builder.summarize_alerts(alerts, payment_paths, refunds).write_to_log(logger)
```

**`build_alerts(payment_paths, refunds) -> DataFrame`**

- **Input:** the payments table `build_payment_paths` returns (task 16), and the ordinary refunds `RefundBuilder.build_refunds` returns (task 19), for one sale month.
- **Output:** the columns of `ALERT_COLUMN_TYPES`, in order, one row per alert:

| Column | Type | What it holds |
| --- | --- | --- |
| alert_id | STRING | `alr_` plus a code from the payment's sequence number: a payment has at most one alert |
| payment_id | STRING | The alerted payment |
| merchant_id | STRING | The payment's merchant, for the refund's batch |
| acquirer_reference | STRING | The payment's, the only link the network has (SRC-6.3) |
| network | STRING | The payment's `card_brand`: `visa` or `mastercard` |
| amount | DECIMAL(18,2) | The captured amount (decision E) |
| received_ts | TIMESTAMP | The batch the alert arrives in (decision D) |
| outcome | STRING | `refunded` or `expired` |
| refund_ts | TIMESTAMP | When the merchant refunds; refunded alerts only |
| refunded_ts | TIMESTAMP | The batch of the network's `alert_refunded`, at or after `refund_ts`; refunded alerts only |
| expired_ts | TIMESTAMP | `received_ts` plus 72 hours; expired alerts only |
| chargeback_date | DATE | The Eastern day the chargeback is opened (decision F); the 80% of expired alerts that become one, null otherwise |
| sequence_number | BIGINT | Hidden: the payment's, for the alert refund's ID |

The steps, each a `DataFrame -> DataFrame` function chained with `.transform()`:

1. **Pick the alerted payments:** settled ones without an ordinary refund (decision B), `ALERT_SHARE` of them, a draw keyed on `payment_id` (decision A).
2. **Received:** the Eastern day 1 to 60 days after the sale, at least a day after settlement (decision C), at one of that day's four batches (decision D).
3. **Outcome:** 60% refunded, 40% expired, keyed on `payment_id`.
4. **Refunded:** `refund_ts` 24 to 72 hours after `received_ts`, any second; `refunded_ts` the next batch at or after it.
5. **Expired:** `expired_ts` 72 hours after `received_ts`; 80% get a `chargeback_date` 3 to 20 days after its Eastern date.
6. **ID, network and amount.**

**`build_alert_refunds(alerts) -> DataFrame`**: one refund per refunded alert, in the columns of `REFUND_COLUMN_TYPES` (task 19), so the two can be joined with `unionByName`:

- `refund_amount` is the alert's amount, the whole captured amount; `reason` is `dispute_alert` (SRC-4.5).
- `refund_id` comes from `build_refund_id` with `ALERT_REFUND_SLOT` (task 19, decision D).
- The batch and settlement date follow task 19's decision E: the refund joins its merchant's batch of the day it's issued, and settles with it.

**`summarize_alerts(alerts, payment_paths, refunds) -> CountReport`**: the "alerts report". It runs two Spark jobs, so call it on saved or cached tables.

```
alerts report
alerts per day: 0.4 over 31 days (the spec's 0.4 a day at this scale)
alerts: 12 (expected 12, range 0 to 26) ok
refunded alerts: 7 (expected 7, range 0 to 15) ok
chargebacks after expired alerts: 4 (expected 4, range 0 to 11) ok
```

(Illustrative numbers, on the hand-made month at 0.1% scale: about 13,800 settled sales without an ordinary refund.)

The refunded and chargeback counts are checked as shares of the alerts, and the alerts as a share of the eligible sales. The report also stops the run if an alert is on a payment that didn't settle or that has an ordinary refund. Those are rules that must always hold, not shares that vary.

### Shared, not copied

- **`refunds.py`:** `RefundBuilder._add_batch` (the refund's batch and settlement date) becomes a module function, `add_refund_settlement(refunds, calendar, random_values, id_factory)`, so `RefundBuilder` and `AlertBuilder` settle refunds with the same rule. `RefundBuilder` calls it, with the same result.
- **`refunds.py`, `summarize_refunds`:** it counts the refunded, partial and second refunds on the ordinary refunds only (`reason != dispute_alert`), so its shares stay right when task 29 runs it on the refunds table with the alert refunds joined in. Its two checks (never beyond the captured amount, only settled payments) stay on every refund. On a table of ordinary refunds only, as now, the report is unchanged.

- **`payment_path_format.py`:** a new `is_settled_payment()` (the `captured` path, with a settlement date) replaces the same check written out in `refunds.py`, twice, and in `alerts.py` (review finding 4). `settlement.py` keeps its own check of the path alone, since it runs before `settlement_date` exists.

`alerts.py` imports `refunds.py` and `payment_path_format.py`: a later step importing earlier ones, which the dependency direction allows.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| The payments or refunds lack a column the step reads (`acquirer_reference`, `card_brand`, `payment_id`, …), or it has another type | `KeyError: the table has no acquirer_reference column` / `TypeError` | `check_column_types` (core) |
| An alert on a payment that didn't settle | `ValueError: the alerts table's alerts on unsettled payments: 1, expected 0; ...` | `check_count_matches` (core) |
| An alert on a payment with an ordinary refund | `ValueError: the alerts table's alerts on refunded payments: 1, expected 0; ...` | `check_count_matches` (core) |
| `build_alert_refunds` given a table without `refund_ts` or `amount` | `KeyError` naming it | `check_column_types` (core) |

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`), `IdFactory` (`build_coded_id` with `CodedPrefix.ALERT`, `build_batch_id`), `BusinessCalendar` (`get_eastern_date`), `PAYMENT_PATH_COLUMN_TYPES` and `is_settled_payment`, `REFUND_COLUMN_TYPES`, `build_refund_id` and `ALERT_REFUND_SLOT` (task 19), `get_batch_date` and `draw_settlement_date` (through `add_refund_settlement`), `check_column_types`, `CountReport`, `build_share_count_check`, `build_exact_count_check` and `check_count_matches`.

**Not in this task:**
- The early alerts source (Source 7): one row per event (`alert_received`, then `alert_refunded` or `alert_expired`), with the `ale_` event IDs, in task 21 (decision G). The alert refunds go out through the refunds source, also task 21.
- The chargebacks after expired alerts, built from `chargeback_date` in task 23, which also keeps those payments from getting a second dispute (SRC-6.4).
- Saving the alerts as `landing.generator_alerts`, and joining the alert refunds into `landing.generator_refunds`, in task 29. SRC-7.2 on the whole history, in task 30.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-7.2 Volume | `ALERT_SHARE` of eligible settled sales, alerted 1 to 60 days after the sale | Task 30 (about 4 a day at 1%) |
| SRC-7.3 Refunded | 60% of alerts, refunded 24 to 72 hours after they arrive, with `alert_refunded` in the next batch, no chargeback | Task 21 (the events) |
| SRC-7.4 Expired | 40% of alerts, `expired_ts` 72 hours after; 80% of them get a chargeback day 3 to 20 days later | Task 23 (the chargebacks) |
| SRC-4.5 Alert refunds | Every alert refund has `reason = dispute_alert` | Task 21 |
| SRC-4.4 Several refunds per payment | An alert refund is the only refund of its payment, for its captured amount | Task 30 |
| SRC-4.2 Only settled payments are refunded | Alerts and their refunds are on settled payments only | Task 30 |
| SRC-C.12 IDs | Alert IDs start with `alr_` and are unique; alert refund IDs start with `ref_` and never collide with ordinary ones | Task 21 (`ale_`), task 30 |
| SRC-5.5 Refund lines | An alert refund settles with its merchant's batch of the day it's issued | Task 22 |

## Tests

The hand-made month (`tests/generator/conftest.py`) has about 13,800 settled sales without an ordinary refund, so about 12 alerts: enough for the rules every alert must follow, not for the shares. Hand-made payments cover the exact cases, and a hand-made table of a few thousand eligible payments covers the shares.

### `tests/generator/business_rules/test_alerts.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestAlertBuilder.test_build_alerts_columns_in_order` | The columns of `ALERT_COLUMN_TYPES`, in order, with their types | — |
| `test_build_alerts_only_settled_unrefunded_payments` | On the hand-made month: every alert's payment is on the `captured` path and has no ordinary refund; at most one alert per payment | SRC-4.2, SRC-4.4 |
| `test_build_alerts_received_age` | On the hand-made month: `received_ts` is 1 to 60 Eastern days after the sale, after the settlement date, at 02, 08, 14 or 20 UTC | SRC-7.2 |
| `test_build_alerts_refunded_timing` | On the hand-made month: a refunded alert's `refund_ts` is 24 to 72 hours after `received_ts`; `refunded_ts` is the first batch at or after it; `expired_ts` and `chargeback_date` are null | SRC-7.3 |
| `test_build_alerts_expired_timing` | On the hand-made month: `expired_ts` is exactly 72 hours after `received_ts`; `chargeback_date`, when set, is 3 to 20 days after its Eastern date; the refund columns are null | SRC-7.4 |
| `test_build_alerts_shares` | Hand-made: 200,000 eligible payments give about 180 alerts (`ALERT_SHARE`), about 60% of them refunded, and about 80% of the expired ones with a chargeback, each within 4 standard deviations | SRC-7.2, SRC-7.3, SRC-7.4 |
| `test_build_alerts_batch_times_match_network_batch_files` (review) | On the hand-made month: `received_ts`, `refunded_ts` and `expired_ts` are the times `NetworkBatchFiles` gives with `ALERT_BATCH_HOURS` | SRC-7.3, SRC-7.4, SRC-F.1 |
| `test_build_alerts_settled_too_late_raises_error` (review) | 20,000 hand-made payments settled 61 days after the sale: the about 18 alerted stop the job, naming the payment | SRC-7.2 |
| `test_build_alerts_network_amount_reference` | On the hand-made month: `network` is the payment's card brand, `amount` its captured amount, `acquirer_reference` its own | SRC-7.1 |
| `test_build_alerts_ids_unique` | On the hand-made month: every `alert_id` starts with `alr_` and is unique | SRC-C.12 |
| `test_build_alerts_missing_column_raises_error` | Payments without `acquirer_reference` raise `KeyError` naming it | — |
| `test_build_alert_refunds_columns_and_values` | On the hand-made month: one refund per refunded alert, in the columns of `REFUND_COLUMN_TYPES`; the alert's amount and `refund_ts`; `reason = dispute_alert`; IDs `ref_`, unique, and none equal to an ordinary refund's ID | SRC-4.5, SRC-C.12 |
| `test_build_alert_refunds_missing_column_raises_error` (review) | Alerts without `refund_ts` raise `KeyError` naming it | — |
| `test_build_alert_refunds_settles_with_merchant_batch` | On the hand-made month: each alert refund's batch follows the 23:00 Eastern close, and it settles 1 or 2 business days later | SRC-5.5 |
| `test_summarize_alerts_counts` | On the hand-made month: the alerts, refunded alerts and chargebacks are in their ranges, with the daily rate as an information line | SRC-7.2, SRC-7.3, SRC-7.4 |
| `test_summarize_alerts_unsettled_payment_raises_error` | A hand-made alert on an expired payment raises `ValueError` with the counts | SRC-4.2 |
| `test_summarize_alerts_refunded_payment_raises_error` | A hand-made alert on a payment with an ordinary refund raises `ValueError` with the counts | SRC-4.4 |

The hand-made month has too few alerts for the shares, so `test_build_alerts_shares` runs `build_alerts` on 200,000 hand-made eligible payments: only the columns the step reads, built in Spark with `spark.range`, so the test stays fast.

### `tests/generator/business_rules/test_refunds.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `test_summarize_refunds_ignores_alert_refunds_in_shares` (new) | On the hand-made month's ordinary refunds joined with a hand-made `dispute_alert` refund: the refunded, partial and second counts are those of the ordinary refunds alone | SRC-4.3, SRC-4.4 |

### Unchanged

- **`test_refunds.py`:** every existing test still passes: `add_refund_settlement` gives the same batches and settlement dates, and the report on ordinary refunds alone is the same.

## Decisions to make

**A. Which settled sales get an alert, and how many.** About 4 a day at 1% scale. The hand-made month has about 458 settled sales a day at 0.1%, so about 4,580 at 1%, and about 4,440 once the 3% with an ordinary refund are left out (decision B): 4 a day is about 0.09% of them.

- **A1 (recommended):** `ALERT_SHARE = 0.0009` of the eligible sales, every sale equally likely. The volume is right and question 14 needs counts, not a mix by segment.
- A2: weighted by segment, more alerts on subscriptions and e-commerce, as disputes are (SRC-6.7). More realistic, but the weights would be new numbers, and the dispute probabilities that should drive them come later, in task 23, which this task can't import.

**B. Alerts and ordinary refunds on the same payment.** Both are money going back, and together they must never exceed the captured amount (SRC-4.4).

- **B1 (recommended):** only payments without an ordinary refund get an alert, and the alert refund gives back the whole captured amount. A cardholder whose money was already returned has no reason to complain, and the cap holds by construction.
- B2: partly refunded payments can get an alert too, refunded for what is left. Then an ordinary refund drawn after the alert could break the cap, so task 19's refunds would have to be redrawn around alerts.

**C. When the 1 to 60 days start.** The network knows a sale by its `acquirer_reference`, which exists only once the sale settles. A sale can settle up to about 10 days after it is made (an e-commerce capture up to 5 days later, then a weekend batch).

- **C1 (recommended):** the alert's Eastern day is 1 to 60 days after the sale's Eastern day, drawn evenly from the days after the settlement date. Every alert is then on a sale 1 to 60 days old, as the spec says, and after the network knows it.
- C2: 1 to 60 days after the settlement date. Simpler, but alerts on e-commerce sales could then be up to about 70 days after the sale.

**D. The alert's time.** `alert_ts` is "when the event arrived (the batch time)", and batches come every 6 hours.

- **D1 (recommended):** `received_ts` is one of the four batches of the alert's Eastern day: 08:00, 14:00 and 20:00 UTC that day, and 02:00 UTC the next, each equally likely. Then the merchant's 24 to 72 hours count from when the alert really arrives, and `expired_ts`, 72 hours later, is itself a batch time. `refunded_ts` is the first batch at or after the refund. The batch hours become a constant in `alerts.py`, `ALERT_BATCH_HOURS`, which the source in task 21 passes to `NetworkBatchFiles`, so the two can't disagree.
- D2: `received_ts` is any second, and the source rounds every event up to its batch in task 21. No batch hours in the business rules, but the refund's 24 to 72 hours would count from before the alert arrives, so some refunds would come 18 hours after it.

**E. The alert's amount.**

- **E1 (recommended):** the captured amount, and the alert refund gives it all back. An alert warns of a chargeback, and 92% of chargebacks are for the full amount (SRC-6.6).
- E2: 8% partial, as disputes are. Then a refunded alert leaves part of the sale, which could still be disputed: a case the spec doesn't describe.

**F. Who decides the chargeback's day.** SRC-7.4 says 3 to 20 days after the expiry; task 23 builds the dispute.

- **F1 (recommended):** this task draws which expired alerts become chargebacks and `chargeback_date`, the Eastern day 3 to 20 days after the expiry. Task 23 opens the dispute in the first business day batch on or after that day (notices arrive on business days only, SRC-6.5) and gives it its reason, amount and outcome. Each alert fact is decided once, here.
- F2: this task draws only which ones; task 23 draws the day. Then one alert rule (SRC-7.4) is split across two tasks.

**G. Alerts or alert events.** The source has one row per event (SRC-7.1).

- **G1 (recommended):** one row per alert here, with each event's time in its own column; task 21 turns each row into its two events and builds the `ale_` event IDs (adding `CodedPrefix.ALERT_EVENT`). The business table holds the facts; the source decides the file's shape, as with captures and voids.
- G2: one row per event here, with their IDs. The table would then repeat the alert's facts on each row, and task 23 would have to find the expired event to read the chargeback day.

## Decisions made

- **A1:** `ALERT_SHARE = 0.0009` of the eligible settled sales, every sale equally likely.
- **B1:** only payments without an ordinary refund get an alert, found with a left anti join on the refunds table (kept over reusing task 19's draw, so alerts follow the refunds actually built); the alert refund gives back the whole captured amount.
- **C1:** the alert's Eastern day is 1 to 60 days after the sale's, drawn evenly from the days after the settlement date.
- **D1:** `received_ts` is one of the four batches of the alert's Eastern day; `ALERT_BATCH_HOURS` in `alerts.py`, reused by the task 21 source.
- **E1:** the alert's amount is the captured amount.
- **F1:** this task draws which expired alerts become chargebacks and their `chargeback_date`; task 23 builds the disputes.
- **G1:** one row per alert; task 21 builds the events and their `ale_` IDs.

### Found while writing the code (approved 2026-12-16)

- **`summarize_refunds` now reads `reason`.** To count shares on ordinary refunds only, it needs the column, so the refunds it is given must have it (`build_refunds`' output always does). Two existing summary tests in `test_refunds.py` changed accordingly: their column list adds `reason`, and their hand-made refunds get `reason = goodwill`. Their checks and messages are unchanged.
- **`build_alerts` and `summarize_alerts` read `reason` too,** and keep only the ordinary refunds, so they give the same result whether or not alert refunds are already joined in.
- **The next batch after a refund** is worked out by a private function, `_get_next_alert_batch_ts`, from `ALERT_BATCH_HOURS`, which must stay evenly spaced (6 hours apart).
- **`test_build_alert_refunds_settles_with_merchant_batch`** checks the 23:00 batch rule and that each alert refund settles on a business day 1 or 2 business days after its batch, not "the same date as the batch's sales": the hand-made month has about 8 alert refunds, too few to land in a batch with sales reliably. Task 19's test already checks the shared rule against sales, through the same `add_refund_settlement`.
- **The report's numbers** on the hand-made month: 15 alerts (expected 12), 8 refunded (expected 9), 6 chargebacks (expected 6).

### Code review

`/code-review` on the branch's changes found no correctness bug, and five nits, all fixed with the user's approval:

1. The "settled too late for an alert" check had no test. **Fixed:** `test_build_alerts_settled_too_late_raises_error`.
2. `build_alert_refunds`' column check had no test. **Fixed:** `test_build_alert_refunds_missing_column_raises_error`.
3. `_get_next_alert_batch_ts` repeats `NetworkBatchFiles.get_batch_time`'s rounding. **Kept, with the reason recorded:** `NetworkBatchFiles` is a delivery class, built for one source with its scenario and file name, and the business rules don't depend on delivery. `test_build_alerts_batch_times_match_network_batch_files` checks that the two give the same times.
4. The settled-payment check was written out three times. **Fixed:** one `is_settled_payment()` in `payment_path_format.py`, used by refunds and alerts.
5. The worked example said 17 days for an 18-day gap, and Reuses named `build_utc_timestamp`, which `alerts.py` doesn't call. **Fixed.**

## Result

- **Code:** `AlertBuilder`, `ALERT_COLUMN_TYPES`, `ALERT_BATCH_HOURS`, `build_alert_refunds` and `summarize_alerts` in `business_rules/alerts.py` (decisions A1 to G1). Alert refunds settle through `add_refund_settlement`, now shared with `RefundBuilder`; `is_settled_payment()` in `payment_path_format.py` replaces three copies of the settled check.
- **Refunds unchanged:** `summarize_refunds` counts its shares on ordinary refunds only; its checks still cover every refund, and its report on the hand-made month is unchanged.
- **Spec:** unchanged. **Plan:** task 20 ticked.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - alerts per day: 0.5 over 31 days (the spec's 0.4 a day at this scale)
  - alerts: 15 (expected 12, range 0 to 27) ok
  - refunded alerts: 8 (expected 9, range 1 to 17) ok
  - chargebacks after expired alerts: 6 (expected 6, range 1 to 10) ok
- **Tests:** 694 pass in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff and mypy are clean. The rule coverage command finds tests for SRC-7.2 to SRC-7.4, SRC-4.2, SRC-4.4, SRC-4.5, SRC-C.12 and SRC-5.5, and no unknown IDs.
- **`/code-review`:** no correctness bug; five nits, four fixed and one kept with its reason recorded and a test (see Code review).
- **Not yet:** the early alerts and refunds sources (task 21), the chargebacks after expired alerts (task 23), saving the alerts and joining the alert refunds into the refunds table (task 29), SRC-7.2 on the whole history (task 30).
