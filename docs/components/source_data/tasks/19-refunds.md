# Task 19: Refunds

**Status:** done · **PR:** [#51](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/51) · [Plan](../plan.md)

## Why this task is needed

A merchant can give money back on a settled sale: a customer returns the goods, a subscription is cancelled, a charge was taken twice. The money goes back as a **refund**, a new movement in the other direction, never a cancellation of the sale (SRC-4.2). The fees on the sale are not returned.

Refunds matter for the disputes project for three reasons:

- **The refunds source (Source 4, task 21)** writes them, and silver needs them to know how much of each payment the merchant has already given back.
- **Disputes (task 23):** a fully refunded payment is never disputed (SRC-6.4), so disputes need to know which payments are fully refunded.
- **Balances (task 28):** refunds are debits on the merchant's balance (SRC-10.4), on the day they settle.

This task decides the **ordinary refunds**, those the merchant issues on its own. Refunds after an early alert (`reason = dispute_alert`, SRC-4.5) come in task 20.

## The rules, from the spec

- **SRC-4.2:** only settled payments are refunded: the `captured` path, with a `settlement_date`.
- **SRC-4.3:** 3% of settled sales get a refund 1 to 30 days after their settlement date, 30% of them partial.
- **SRC-4.4:** 10% of partially refunded payments get a second refund 1 to 30 days after the first. A payment's refunds together never exceed its captured amount.
- **SRC-4.1** (the columns, written in task 21): `refund_id`, `payment_id`, `event_ts`, `refund_amount`, `reason`. The ordinary reasons are `customer_return`, `duplicate_charge`, `service_cancelled` and `goodwill`.
- **SRC-G.4:** amounts are always positive.

The spec doesn't say how much a partial refund is, how the reasons are spread, at what time of day a refund happens, how a second refund gets its own ID, or when a refund settles. Decisions A to E below propose each.

## Worked example

Three settled sales of `mer_00412` (e-commerce) from the hand-made month:

| payment_id | captured_amount | settlement_date | Refund draws |
| --- | --- | --- | --- |
| pay_3DDAMRTXA9 | 80.00 | 2026-03-10 | Not refunded (97%) |
| pay_7KQ2M4XW8B | 120.00 | 2026-03-11 | Refunded in full, 12 days after settlement |
| pay_2H7R5N4M8T | 65.00 | 2026-03-12 | Refunded in part, 5 days after; then a second refund 9 days after the first |

The refunds table gets three rows:

| refund_id | payment_id | refund_ts | refund_amount | reason | batch_id | settlement_date |
| --- | --- | --- | --- | --- | --- | --- |
| ref_9M4T6B2H8D | pay_7KQ2M4XW8B | 2026-03-23T19:14:05Z | 120.00 | customer_return | bat_20260323_00412 | 2026-03-24 |
| ref_4K8W2N6C1P | pay_2H7R5N4M8T | 2026-03-17T13:40:51Z | 26.00 | goodwill | bat_20260317_00412 | 2026-03-18 |
| ref_7B3Q9R5T2X | pay_2H7R5N4M8T | 2026-03-26T22:02:17Z | 18.33 | service_cancelled | bat_20260326_00412 | 2026-03-30 |

- **Full refund:** the captured amount, $120.00.
- **Partial refund:** 40% of $65.00, so $26.00 (decision A).
- **Second refund:** 47% of the $39.00 left, so $18.33. Together the two make $44.33, below the $65.00 captured (SRC-4.4).
- **Settlement:** each refund joins its merchant's batch of that day and settles with it (decision E). The batch of 26 March, a Thursday, settles on the second business day: Monday 30 March.

## What will be built

### `business_rules/refunds.py`: `RefundBuilder`

A new entity table, one row per refund. A payment can have two refunds now, and an alert refund in task 20, so refunds can't be columns of the payments table as voids are.

```python
refund_builder = RefundBuilder(scenario, calendar)
refunds = refund_builder.build_refunds(payment_paths)
refund_builder.summarize_refunds(refunds, payment_paths).write_to_log(logger)
```

**`build_refunds(payment_paths) -> DataFrame`**

- **Input:** the payments table `build_payment_paths` returns (task 16), one sale month.
- **Output:** the columns of `REFUND_COLUMN_TYPES`, in order, one row per refund:

| Column | Type | What it holds |
| --- | --- | --- |
| refund_id | STRING | `ref_` plus a code (decision D) |
| payment_id | STRING | The refunded payment |
| merchant_id | STRING | The payment's merchant, for the batch and the balances |
| refund_ts | TIMESTAMP | When the merchant issued it (decision C); the source renames it to `event_ts` |
| refund_amount | DECIMAL(18,2) | Positive, full or partial (decision A) |
| reason | STRING | One of the four ordinary reasons (decision B) |
| batch_id | STRING | The merchant's batch of the refund's day (decision E) |
| settlement_date | DATE | The day the refund's money moves (decision E) |

The steps, each a `DataFrame -> DataFrame` function chained with `.transform()`:

1. **Pick the refunded payments:** of the settled ones, 3% (draw keyed on `payment_id`). Of those, 30% are partial; of the partial ones, 10% get a second refund.
2. **First refund:** settlement date plus 1 to 30 days, at a time of that Eastern day; the full captured amount, or a share of it.
3. **Second refund:** the first refund's Eastern date plus 1 to 30 days; a share of what is left.
4. **ID, reason, batch and settlement date** of each refund.

The two refunds are built as two tables and joined with `unionByName`, so no step runs per row.

**`summarize_refunds(refunds, payment_paths) -> CountReport`**: the "refunds report". It runs two Spark jobs, so call it on a saved or cached table.

```
refunds report
refunds per day: 13.9 over 31 days (the spec's 140 a day at 1% scale, alert refunds included: 14.0 at this scale)
refunded payments: 428 (expected 426, range 344 to 508) ok
partial refunds: 131 (expected 128, range 83 to 173) ok
second refunds: 12 (expected 13, range 0 to 27) ok
```

(Illustrative numbers, on the hand-made month, about 14,200 settled sales.)

It also checks, and stops the run if wrong, that no payment's refunds exceed its captured amount and that every refund is of a settled payment. Those are rules that must always hold, not shares that vary.

### The refund's own settlement date (decision E)

The refunded payments, their amounts and their dates all come from the payments table: a refund is picked among the settled payments and dated from the payment's `settlement_date`. The payments table is also what the authorizations, captures and voids sources (tasks 17 and 18) are built from, so refunds follow the same payment story without reading those sources.

What the payments table doesn't have is the day the **refund's** money moves. The payment's `settlement_date` is when the sale settled; the refund is a new movement 1 to 30 days later, and settles on a day of its own. Balances (task 28) debit it on that day, and the settlement files (task 22) put its line in that day's file.

A refund settles as a sale does:

1. **Batch date:** it joins its merchant's batch of the Eastern day it's issued; at or after 23:00 Eastern, the next day's batch (SRC-G.3).
2. **Settlement date:** the batch settles 1 or 2 business days later, drawn once per `batch_id` (SRC-5.2). A refund therefore settles on the same day as its merchant's sales of that batch.

Both rules already exist, as private methods that read a capture's columns. Rather than copy them, the task moves each into a shared function in the module that owns the rule:

- **`captures.py`:** `_add_batch_date` becomes `get_batch_date(calendar, event_ts)`, which takes any event's timestamp: the capture's or the refund's. `CaptureBuilder` calls it, with the same result.
- **`settlement.py`:** `_add_settlement_date` becomes `draw_settlement_date(random_values, calendar, batch_id, batch_date)`. `SettlementBuilder` calls it, with the same result.

`refunds.py` imports both. That is a later step importing earlier ones, which the dependency direction allows. Payments must generate the same data as before; the existing tests check that.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| The payments lack a column the step reads (`settlement_date`, `captured_amount`, …), or it has another type | `KeyError: the table has no settlement_date column` / `TypeError` | `check_column_types` (core) |
| A payment's refunds add up to more than its captured amount | `ValueError: the refunds table's payments refunded beyond their captured amount: 1, expected 0; ...` | `check_count_matches` (core) |
| A refund of a payment that didn't settle | `ValueError: the refunds table's refunds of unsettled payments: 1, expected 0; ...` | `check_count_matches` (core) |
| A summary of a table without `refund_amount` or `payment_id` | `KeyError` naming it | `check_column_types` (core) |

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `choose_weighted`), `IdFactory` (`build_coded_id` with `CodedPrefix.REFUND`, `build_batch_id`), `BusinessCalendar` (`get_eastern_date`, `build_utc_timestamp`, `add_business_days`), `PAYMENT_PATH_COLUMN_TYPES` and `PaymentPath`, `SETTLEMENT_DAY_SHARES`, `check_column_types`, `CountReport`, `build_share_count_check`, `build_exact_count_check` and `check_count_matches`. Captures' batch date and settlement's date draw move into shared functions (above).

**Not in this task:**
- Alert refunds (`reason = dispute_alert`, SRC-4.5), in task 20. They go into the same table format, and must also keep each payment's refunds within its captured amount.
- The refunds source (Source 4) and the refund lines of the settlement files (SRC-5.5), in tasks 21 and 22.
- Saving the refunds as `landing.generator_refunds`, in task 29. SRC-4.4 on the whole history, in task 30.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-4.1 Columns | The four ordinary reasons, never `dispute_alert` | Task 20 (`dispute_alert`), task 21 (the source's columns) |
| SRC-4.2 Only settled payments are refunded | Every refund is of a payment on the `captured` path, after its settlement date | Task 30 |
| SRC-4.3 Volume and timing | 3% of settled sales, 1 to 30 days after settlement, 30% partial | Task 30 |
| SRC-4.4 Several refunds per payment | 10% of partial refunds get a second, 1 to 30 days after the first; never more than captured in total | Task 20 (alert refunds), task 30 |
| SRC-G.1 Payment paths | A captured payment's refunds come after it settles | Task 30 |
| SRC-G.4 Amounts | Every refund amount is positive | Task 30 |
| SRC-C.12 IDs | Refund IDs start with `ref_`, unique, the second refund's too | Task 30 |
| SRC-G.3 Batches | A refund joins its merchant's batch of the day it's issued; at 23:00 Eastern or later, the next day's | Task 30 |
| SRC-5.2 Settlement date | A refund's batch settles 1 or 2 business days later, on the same date as that batch's sales | Task 22 |
| SRC-5.5 Refund lines | Each refund's settlement date (decision E, with its spec change) | Task 22 |

## Tests

The hand-made month (task 17, `tests/generator/conftest.py`) has about 14,200 settled sales, so about 430 refunds. Hand-made payments cover the exact cases.

### `tests/generator/business_rules/test_refunds.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestRefundBuilder.test_build_refunds_columns_in_order` | The columns of `REFUND_COLUMN_TYPES`, in order, with their types | — |
| `test_build_refunds_only_settled_payments` | On the hand-made month: every refund's payment is on the `captured` path; no declined, expired or voided payment has one | SRC-4.2 |
| `test_build_refunds_after_settlement` | On the hand-made month: each first refund is 1 to 30 Eastern days after its payment's settlement date; each second refund 1 to 30 days after the first | SRC-4.3, SRC-4.4, SRC-G.1 |
| `test_build_refunds_amounts_within_captured` | On the hand-made month: a full refund is the captured amount; a partial one 10% to 90% of it; a second refund 10% to 100% of what the first left; a payment's refunds add up to at most the captured amount; every amount is positive | SRC-4.4, SRC-G.4 |
| `test_build_refunds_ids_unique` | On the hand-made month: every `refund_id` starts with `ref_` and is unique, the second refunds' included | SRC-C.12 |
| `test_build_refunds_ordinary_reasons` | On the hand-made month: each reason is one of the four ordinary ones, never `dispute_alert` | SRC-4.1 |
| `test_build_refunds_settles_with_merchant_batch` | On the hand-made month: every refund's batch follows the 23:00 Eastern close; refunds in a batch with sales settle on the same date as those sales | SRC-5.5, SRC-G.3, SRC-5.2 |
| `test_build_refunds_missing_column_raises_error` | Payments without `settlement_date` raise `KeyError` naming it | — |
| `test_summarize_refunds_counts` | On the hand-made month: the refunded payments, partial and second refunds are in their ranges, with the daily rate as an information line | SRC-4.3, SRC-4.4 |
| `test_summarize_refunds_beyond_captured_raises_error` | Hand-made refunds adding up to more than the captured amount raise `ValueError` with the counts | SRC-4.4 |
| `test_summarize_refunds_unsettled_payment_raises_error` | A hand-made refund of an expired payment raises `ValueError` with the counts | SRC-4.2 |

### `tests/generator/business_rules/test_captures.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestGetBatchDate.test_get_batch_date_closes_at_23_eastern` (new) | An event at 22:59:59 Eastern joins that day's batch, one at 23:00 the next day's | SRC-G.3, SRC-5.5 |

### Unchanged

- **`test_captures.py`:** `test_build_captures_batch_closes_at_23_eastern` stays and still covers the batch date rule through `CaptureBuilder`.
- **`test_settlement.py`:** `test_build_settlement_date` stays and still covers the date draw through `SettlementBuilder`.

The existing payment path tests must pass unchanged: the move doesn't change what is generated.

## Decisions to make

**A. How much a partial refund is.** The spec says 30% of refunds are partial, not how much.

- **A1 (recommended):** a first partial refund is 10% to 90% of the captured amount, drawn evenly and rounded to the cent, the same range as a partial capture (SRC-2.4). A second refund is 10% to 100% of what is left, so the two never exceed the captured amount. Each amount is rounded to the cent and is at least $0.01: a second refund of 10% of a $0.01 remainder would otherwise round to $0.00.
- A2: a second refund always gives back the rest, so every payment with two refunds ends fully refunded. Simpler, but then no payment is left partly refunded after two refunds.

**B. How the four reasons are spread.**

- **B1 (recommended):** equally likely, keyed on the refund, as for the void reasons (task 16, decision G). No business question splits refunds by reason.
- B2: by segment: subscriptions mostly `service_cancelled`, retail and e-commerce mostly `customer_return`. More realistic, but more numbers to invent and test, for no metric.

**C. The time of day of a refund.**

- **C1 (recommended):** any second of the Eastern day, drawn evenly. Refunds come from online systems and store tills alike, any day of the week.
- C2: within working hours (08:00 to 20:00 Eastern) on business days only. Closer to a back-office process, but then a refund date that falls on a weekend has to move.

**D. The refund IDs.** A payment can have two ordinary refunds, and an alert refund from task 20, so the payment's sequence number alone can't give each its own ID.

- **D1 (recommended):** each refund's sequence number is its payment's times 3, plus the refund's slot: 0 for the first refund, 1 for the second, 2 for the alert refund in task 20. Different payments or slots never give the same number, and task 20 adds its refunds without renumbering these. The numbers stay below the 2**50 the codes hold until the year 3000.
- D2: `IdFactory.add_sequence_numbers` over the month's refunds, sorted by payment and refund. It needs one more sort, and task 20 would have to number its alert refunds in the same pass, which changes these IDs.

**E. When a refund settles.** The spec says refund lines carry the refund amount (SRC-5.5), but not on which day. Balances (task 28) and the settlement files (task 22) both need it, so this task decides it once.

- **E1 (recommended):** a refund joins its merchant's batch of the day it's issued (after 23:00 Eastern, the next day's), and settles with it, 1 or 2 business days later (SRC-G.3, SRC-5.2). It shares the settlement date of that day's sales, as acquirers net a merchant's sales and refunds. Captures' batch date and settlement's date draw move to shared functions (above). **Spec change**, SRC-5.5 adds: "A refund joins its merchant's batch of the day it is issued and settles with it (SRC-G.3, SRC-5.2)."
- E2: a refund settles on the next business day after it's issued. Simpler, no shared functions, but a refund and that day's sales of the same merchant may settle on different days. Same spec change, with this rule.
- E3: leave it to task 22. But balances (task 28) need the same date, and the business rules decide each fact once, so task 22 would have to add it as a business rule anyway.

## Decisions made

- **A1:** a first partial refund is 10% to 90% of the captured amount; a second refund is 10% to 100% of what is left. Each is rounded to the cent and at least $0.01.
- **B1:** the four ordinary reasons are equally likely, keyed on the refund.
- **C1:** a refund happens at any second of the Eastern day, drawn evenly, any day of the week.
- **D1:** a refund's sequence number is its payment's times 3 plus its slot (0 first refund, 1 second, 2 alert refund in task 20).
- **E1:** a refund joins its merchant's batch of the day it's issued and settles with it. Captures' batch date and settlement's date draw move into shared functions. Spec change to SRC-5.5: "A refund joins its merchant's batch of the day it is issued and settles with it (SRC-G.3, SRC-5.2)."

### Found while writing the code (approved 2026-12-16)

- **`draw_settlement_date` takes the batch ID column's name**, `draw_settlement_date(random_values, calendar, batch_id_column, batch_date)`: the random draw is keyed on a column name, not a column expression.
- **The batch test is split in two.** `RefundBuilder` draws each refund's time, so a hand-made refund at 22:59 can't be fed to it. `test_build_refunds_settles_with_merchant_batch` checks, on the hand-made month, that every refund's batch follows the 23:00 rule and that refunds in a batch with sales settle on the same date as those sales. A new `TestGetBatchDate.test_get_batch_date_closes_at_23_eastern`, in `test_captures.py`, checks the 22:59:59 and 23:00 boundaries through `get_batch_date` (moved there after review finding 1).
- **`build_refund_id(id_factory, payment_sequence_number, refund_slot)`** is a module function, with the slot constants `FIRST_REFUND_SLOT`, `SECOND_REFUND_SLOT` and `ALERT_REFUND_SLOT`, so task 20 builds its alert refund IDs the same way.
- **The report's first line is shorter:** `refunds per day: 13.2 over 31 days (the spec's 14.0 a day at this scale, alert refunds included)`, in the voids report's style.

### Code review

`/code-review` on the branch's diff found no correctness bug, and four nits, all fixed with the user's approval:

1. The 23:00 boundary test called only `get_batch_date`, but sat in `TestRefundBuilder`. **Fixed:** moved to `test_captures.py` as `TestGetBatchDate.test_get_batch_date_closes_at_23_eastern`.
2. No test checked that a second refund is 10% to 100% of what the first left (decision A1). **Fixed:** `test_build_refunds_amounts_within_captured` checks it.
3. The task file still listed the approved code changes as waiting for approval. **Fixed:** marked approved.
4. The Rules covered and Tests tables missed SRC-4.1, SRC-G.3, SRC-5.2 and the new batch test. **Fixed:** added.

## Result

- **Code:** `RefundBuilder` in `business_rules/refunds.py`, with `REFUND_COLUMN_TYPES` and `build_refund_id` (decisions A1 to D1). A refund settles with its merchant's batch of the day it's issued (decision E1), through `get_batch_date` (moved out of `CaptureBuilder`) and `draw_settlement_date` (moved out of `SettlementBuilder`).
- **Payments unchanged:** the existing capture and settlement tests pass with their exact counts, so the move generates the same data.
- **Spec:** SRC-5.5 says when a refund settles (decision E1). **Plan:** task 19 ticked.
- **The hand-made month (40 merchants, March 2026, scale 0.001):**
  - refunds per day: 13.2 over 31 days (the spec's 14.0 a day at this scale, alert refunds included)
  - refunded payments: 403 (expected 426, range 345 to 507) ok
  - partial refunds: 123 (expected 128, range 83 to 173) ok
  - second refunds: 7 (expected 13, range 0 to 27) ok
- **Tests:** 676 pass in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff and mypy are clean. The rule coverage command finds tests for SRC-4.1 to SRC-4.4, SRC-G.1, SRC-G.3, SRC-G.4, SRC-5.2, SRC-5.5 and SRC-C.12, and no unknown IDs.
- **`/code-review`:** no correctness bug; four nits, all fixed (see Code review).
- **Not yet:** alert refunds (task 20), the refunds source (task 21), the refund lines of the settlement files (task 22), SRC-4.2 to SRC-4.4 on the whole history (task 30).
