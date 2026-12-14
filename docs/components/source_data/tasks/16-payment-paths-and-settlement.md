# Task 16: Payment paths and settlement

**Status:** done · **PR:** [#48](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/48) · [Plan](../plan.md)

## Why this task is needed

Task 15 stops at the authorization. An approved payment only becomes a sale once it is captured, batched and settled. The settlement line is the only record that carries both the `payment_id` and the network's `acquirer_reference`, so every refund (task 19), alert (20) and dispute (23) needs a settled payment to hang off.

This task decides, for each approved payment of a sale month, which path it takes (SRC-G.1) and every fact of that path:

- **Captured:** when and for how much it is captured, and its end-of-day batch (SRC-2.2 to SRC-2.4, SRC-G.3).
- **Voided:** before capture, or after capture but before the batch is sent (SRC-3.2 to SRC-3.5).
- **Expired:** no further event (SRC-1.9).
- **Settled:** the settlement date, the acquirer reference and the fees of every captured payment that was not voided (SRC-5.2 to SRC-5.4, SRC-L.1).

Like task 15, the result is a business-rules table, not files. Task 18 projects it into the capture and void files, and task 22 into the settlement files (with the adjustment and late-file traps).

## Worked example

**An e-commerce sale.** A $85.00 credit-card payment is approved on Monday 2026-08-10 at 21:00 Eastern.

1. **Path.** One draw puts 0.5% of approved payments on the expired path and 1% of approved e-commerce and restaurant payments on the voided-before-capture path. This payment lands on neither, so it is captured.
2. **Capture.** E-commerce captures when the order ships, 0 to 5 days later (SRC-2.3). This payment's delay is 2 days, 9 hours and 36 minutes, so it is captured on Thursday 2026-08-13 at 06:36 Eastern. 3% of e-commerce captures are partial; this one is `full`, for $85.00 (SRC-2.4).
3. **Batch.** The capture comes before Thursday's 23:00 Eastern close, so it is in Thursday's batch, `bat_20260813_00413` (SRC-G.3).
4. **Settlement.** The batch settles on the next business day (80%) or the one after (20%). This one settles on Friday 2026-08-14 (SRC-5.2).
5. **Acquirer reference.** 23 digits: `2`, the acquirer's BIN `469216`, the clearing date `6226` (14 August 2026 is day 226), the last 11 digits of the payment's sequence number and a Luhn check digit (SRC-L.1, decision I).
6. **Fees (SRC-5.4)**, each rounded half up to the cent:
   - interchange: 2.00% + $0.10 for credit, so $1.80;
   - network: 0.14%, so $0.119 rounds to $0.12;
   - acquirer: 0.20%, so $0.17;
   - net: $85.00 − $2.09 = $82.91.

**Two restaurant sales on Friday 2026-08-14.** Both are $45.00, captured within 6 hours with a tip of 0% to 25% (SRC-2.3, SRC-2.4).

- **Captured before the close.** Authorized at 20:30, captured at 22:10 with an 18% tip, for $53.10. It goes in Friday's batch, which settles on Monday 2026-08-17 (or on Tuesday).
- **Captured after the close.** Authorized at 21:50, captured at 23:40. That is after Friday's 23:00 close, so it goes in Saturday's batch, `bat_20260815_…`. A weekend batch also settles on Monday or Tuesday: "Monday's file holds Friday's, Saturday's and Sunday's batches" (SRC-5.2).

## What will be built

Six modules in `business_rules/`, one job each (decision A). Four steps each add columns to the payments table, one row per payment, declined ones included (decision B). `payment_lifecycle.py` runs them in order. The steps share only `payment_path_format.py`, never import each other, and each checks its input columns against the shared types, so a step run out of order stops at once, naming the missing column.

```mermaid
---
title: The payment path modules
---
flowchart LR
    payments["<b>payments.py</b><br/>PaymentBuilder<br/>(task 15)"]
    format["<b>payment_path_format.py</b><br/>PaymentPath, column types,<br/>BATCH_CLOSE_SECONDS"]
    lifecycle["<b>payment_lifecycle.py</b><br/>build_payment_paths"]

    subgraph steps["the four steps, run in this order"]
        direction LR
        paths["<b>payment_paths.py</b><br/>PaymentPathAssigner<br/>path"]
        captures["<b>captures.py</b><br/>CaptureBuilder<br/>capture, batch"]
        voids["<b>voids.py</b><br/>VoidBuilder<br/>void"]
        settlement["<b>settlement.py</b><br/>SettlementBuilder<br/>date, reference, fees"]
        paths --> captures --> voids --> settlement
    end

    payments -- payments table --> lifecycle
    lifecycle -. runs .-> steps
    steps -. import .-> format
    lifecycle -. imports .-> format
```

Solid arrows are the table flowing; dotted arrows are imports or calls. Every step also imports `PAYMENT_COLUMN_TYPES` from `payments.py`, an earlier step.

```python
payments_with_paths = build_payment_paths(payments, scenario, calendar)
for report in summarize_payment_paths(payments_with_paths, scenario):
    report.write_to_log(logger)
```

### `business_rules/payment_path_format.py`: the shared format

Like `merchant_changes.py` for the merchants: only what the steps agree on, no logic.

| Item | Content | Read by |
| --- | --- | --- |
| `PaymentPath` (StrEnum) | `declined`, `expired`, `voided_before_capture`, `voided_after_capture`, `captured` | all four steps, the lifecycle |
| `PATH_COLUMN_TYPES` | `path` | the assigner writes it; the others check it |
| `CAPTURE_COLUMN_TYPES` | `capture_ts`, `capture_id`, `captured_amount`, `capture_type`, `batch_id`, and the hidden `capture_due_ts` and `batch_date` | captures writes them; voids and settlement check them |
| `VOID_COLUMN_TYPES` | `void_id`, `void_ts`, `void_amount`, `void_reason` | voids writes them; the lifecycle checks them |
| `SETTLEMENT_COLUMN_TYPES` | `settlement_date`, `acquirer_reference`, `interchange_fee`, `network_fee`, `acquirer_fee`, `net_amount` | settlement writes them; the lifecycle checks them |
| `HIDDEN_PATH_COLUMNS` | `capture_due_ts`, `batch_date` | the lifecycle drops them at the end |
| `PAYMENT_PATH_COLUMN_TYPES` | the payments columns, then all of the above but the hidden ones, in order | the lifecycle's output, task 29 |
| `BATCH_CLOSE_SECONDS` | 23 × 3600 (SRC-G.3) | captures (the batch date) and voids (the limit after capture) |

Constants used by one step stay in that step's module.

### `business_rules/payment_paths.py`: `PaymentPathAssigner`

`assign_paths(payments)` adds `path`, from one uniform draw per approved payment, split into bands that don't overlap. The bands give each share exactly, among the payments it applies to:

| Band | Path | Applies to | Share of those |
| --- | --- | --- | --- |
| 0 to 0.005 | `expired` | every approved payment | 0.5% (SRC-1.9, decision F) |
| 0.005 to 0.015 | `voided_before_capture` | e-commerce and restaurants | 1% (SRC-3.2) |
| 0.015 to 0.020 | `voided_after_capture` | card-present | 0.5% (SRC-3.3) |
| any other | `captured` | | |

Declined payments get `declined` (SRC-G.1). A card-present restaurant payment can take either void band, as both rules include it.

Constants: `EXPIRED_SHARE` 0.005, `VOID_BEFORE_CAPTURE_SHARE` 0.01, `VOID_AFTER_CAPTURE_SHARE` 0.005.

`summarize_paths(payments_with_paths)` returns the "payment paths report": the three share checks.

### `business_rules/captures.py`: `CaptureBuilder`

`build_captures(payments_with_paths)` chains:

| Step | Adds | Rule |
| --- | --- | --- |
| `_add_capture_ts` | `capture_due_ts` (hidden) for the captured paths and `voided_before_capture`: the authorization's time plus the segment's delay, 0 for subscriptions and retail, 1 second to 5 days for e-commerce, 1 second to 6 hours for restaurants. `capture_ts` is the same time, for the captured paths only | SRC-2.3, decisions D, E, G |
| `_add_capture_id` | `capture_id` (`cap_`), from the payment's sequence number | SRC-2.2, SRC-C.12, decision C |
| `_add_captured_amount` | `captured_amount` and `capture_type`: e-commerce 3% `partial` at 10% to 90% of the amount; restaurants `full` with a 0% to 25% tip; everyone else `full`, the amount | SRC-2.4, SRC-C.7 |
| `_add_batch_date` | `batch_date` (hidden): the Eastern date of the capture, or the next day if captured at 23:00 Eastern or later | SRC-G.3 |
| `_add_batch_id` | `batch_id`, from `build_batch_id(batch_date, merchant_id)` | SRC-C.12 |

Constants: `MAX_CAPTURE_DELAY_SECONDS_BY_SEGMENT`, `PARTIAL_CAPTURE_SHARE` 0.03, `LOWEST_PARTIAL_SHARE` 0.10, `HIGHEST_PARTIAL_SHARE` 0.90, `HIGHEST_TIP_SHARE` 0.25.

`summarize_captures(payments_with_paths)` returns the "captures report": captures per day as an information line, and the partial captures' share check.

### `business_rules/voids.py`: `VoidBuilder`

`build_voids(payments_with_paths)` chains:

| Step | Adds | Rule |
| --- | --- | --- |
| `_add_void_id` | `void_id` (`void_`), from the payment's sequence number, on both void paths | SRC-C.12 |
| `_add_void_ts` | Before capture: between the authorization and `capture_due_ts`. After capture: between `capture_ts` and the earlier of its batch's 23:00 Eastern close and the end of the capture's Eastern day (decision P). An empty window stops the job (decision R) | SRC-3.2, SRC-3.3, SRC-G.3 |
| `_add_void_amount` | The authorized amount before capture, the captured amount after | SRC-3.4 |
| `_add_void_reason` | `out_of_stock` or `order_cancelled` before capture; `wrong_amount` or `duplicate_charge` after; 50/50 | SRC-3.2, SRC-3.3, decision G |

Constants: `REASONS_BEFORE_CAPTURE`, `REASONS_AFTER_CAPTURE`.

`summarize_voids(payments_with_paths)` returns the "voids report": voids per day as an information line.

### `business_rules/settlement.py`: `SettlementBuilder`

`build_settlement(payments_with_paths)` chains, for the `captured` path only:

| Step | Adds | Rule |
| --- | --- | --- |
| `_add_settlement_date` | `settlement_date`: the batch date plus 1 business day (80%) or 2 (20%), drawn per batch, so a batch settles whole (decision Q) | SRC-5.2 |
| `_add_acquirer_reference` | `acquirer_reference`, with the settlement date as the clearing date | SRC-5.3, SRC-L.1, decision I |
| `_add_fees` | `interchange_fee`, `network_fee`, `acquirer_fee` and `net_amount`, on `captured_amount`, each rounded half up to the cent | SRC-5.4 |

Constants: `SETTLEMENT_DAY_SHARES` (1: 80, 2: 20), `INTERCHANGE_BY_CARD_TYPE` (credit 2.00% + $0.10, debit 0.80% + $0.15, prepaid 1.50% + $0.15), `NETWORK_FEE_RATE` 0.0014, `ACQUIRER_FEE_RATE` 0.0020. The rates are `Decimal`, so the fees are computed in DECIMAL and never pass through a float (SRC-C.7).

`summarize_settlement(payments_with_paths)` returns the "settlement report": the share of batches settled on the second business day (decision Q).

### `business_rules/payment_lifecycle.py`: the chain

- `build_payment_paths(payments, scenario, calendar)`: runs the assigner, captures, voids and settlement in order, drops `HIDDEN_PATH_COLUMNS`, and selects `PAYMENT_PATH_COLUMN_TYPES` in order.
- `summarize_payment_paths(payments_with_paths, scenario)`: first the exact check that the settled payments are the captured payments minus those voided after capture, which spans the steps; then the four steps' reports, in order (decision K).

It imports the four step modules and the format; nothing imports it.

**Input:** task 15's payments (`PAYMENT_COLUMN_TYPES`), which now keep the sequence number (decision C).

**Output (`PAYMENT_PATH_COLUMN_TYPES`):** the payments columns, then:

| Column | Type | Null when |
| --- | --- | --- |
| path | string | never |
| capture_id, capture_ts, captured_amount, capture_type, batch_id | string, timestamp, decimal(18,2), string, string | declined, expired or voided before capture |
| void_id, void_ts, void_amount, void_reason | string, timestamp, decimal(18,2), string | not voided |
| settlement_date, acquirer_reference | date, string | not on the `captured` path |
| interchange_fee, network_fee, acquirer_fee, net_amount | decimal(18,2) each | not on the `captured` path |

#### Output table

**`build_payment_paths` → payments with paths:** the three sales of the worked example, plus a voided one. The table is shown turned on its side: each column is a row here. The payments columns from task 15 are left out, except `amount`.

| Column | E-commerce, captured | Restaurant, before the close | Restaurant, after the close | E-commerce, voided before capture |
| --- | --- | --- | --- | --- |
| amount | 85.00 | 45.00 | 45.00 | 120.00 |
| path | captured | captured | captured | voided_before_capture |
| capture_id | cap_7RM2K9TQ4D | cap_P3X8N1HV6C | cap_Z9KD4Q2WRT | null |
| capture_ts | 2026-08-13T10:36:12Z | 2026-08-15T02:10:44Z | 2026-08-15T03:40:05Z | null |
| captured_amount | 85.00 | 53.10 | 49.95 | null |
| capture_type | full | full | full | null |
| batch_id | bat_20260813_00413 | bat_20260814_00412 | bat_20260815_00412 | null |
| void_id | null | null | null | void_5C1W8P3K7N |
| void_ts | null | null | null | 2026-08-11T15:02:51Z |
| void_amount | null | null | null | 120.00 |
| void_reason | null | null | null | order_cancelled |
| settlement_date | 2026-08-14 | 2026-08-17 | 2026-08-18 | null |
| acquirer_reference | 24692166226000… (23 digits) | 24692166229000… | 24692166230000… | null |
| interchange_fee | 1.80 | 1.16 | 1.10 | null |
| network_fee | 0.12 | 0.07 | 0.07 | null |
| acquirer_fee | 0.17 | 0.11 | 0.10 | null |
| net_amount | 82.91 | 51.76 | 48.68 | null |

The restaurant captured at 23:40 Eastern on Friday is in Saturday's batch, which settles on Tuesday here (the 20% case). Times are stored in UTC, so 22:10 Eastern on Friday is 02:10Z on Saturday.

**`summarize_payment_paths` → four reports** (`CountReport`s, written to the job log; illustrative numbers). Before them, an exact check stops the job if the settled payments are not the captured payments minus those voided after capture.

```
payment paths report
expired: 72 (expected 72, range 38 to 106) ok
voided before capture: 86 (expected 86, range …) ok
voided after capture: 26 (expected 26, range …) ok

captures report
captures per day: 455 (the spec's 4,530 at 1% is 453 at this scale)
partial captures: 175 (expected 173, range …) ok

voids report
voids per day: 3.6 (decision J: the spec's 36 at 1% is 3.6 at this scale)

settlement report
batches settled the second business day: 242 (expected 259, range …) ok
```

### `business_rules/payments.py` (changed): keep the sequence number (decision C)

`build_payments` keeps `sequence_number` as a hidden column after `segment`. `PAYMENT_COLUMN_TYPES` gets it, and the columns test changes with it. The capture and void IDs use the payment's number with their own prefix, as `auth_` already does, and the acquirer reference uses its last 11 digits.

### `docs/components/source_data/spec.md` (changed, decision J)

The Volumes table gives voids as about 36 a day and 26,000 over 24 months, instead of 50 and 35,000.

### `docs/components/source_data/plan.md` (changed)

The code layout gets the five modules:

```
│   ├── payments.py          PaymentBuilder: each payment's authorization
│   ├── payment_path_format.py  the payment path format shared by the steps below
│   ├── payment_paths.py     PaymentPathAssigner: the path of each payment
│   ├── captures.py          CaptureBuilder: capture and end-of-day batch
│   ├── voids.py             VoidBuilder: voids before and after capture
│   ├── settlement.py        SettlementBuilder: settlement date, acquirer reference, fees
│   ├── payment_lifecycle.py build_payment_paths: runs the four steps in order
```

Task 16's line in the task list links to this file and names the modules.

### Checks

| Mistake | Error | Existing check? |
| --- | --- | --- |
| A step's input lacks a column, or has another type (for example, voids run before captures) | `KeyError` / `TypeError`, naming the column | `check_column_types`, with the shared format's types |
| A status other than `approved` or `declined` | The job stops, naming the status and the payment | New, in `PaymentPathAssigner.assign_paths` (decision N) |
| A segment without a capture rule | The job stops, naming the segment | New, in `CaptureBuilder._add_capture_ts` |
| A malformed batch ID read back by the settlement report | The job stops, naming the ID | New, `IdFactory.read_batch_date` (decision L) |
| A voided payment with no time left to be voided (never, with the rules above) | The job stops, naming the payment and its window | New, in `VoidBuilder._add_void_ts` (decision R) |
| A card type without an interchange rate | The job stops, naming the card type | New, in `SettlementBuilder._add_fees` |
| A merchant ID not in the `mer_` format, or a null batch date | The job stops | `IdFactory.build_batch_id` |
| A null or out-of-range sequence number | The job stops | `IdFactory.build_coded_id`, `build_acquirer_reference` |
| Settled payments that are not the captured payments minus those voided after capture | `ValueError` naming both counts | `check_count_matches`, in `summarize_payment_paths` |

**Reuses:** `RandomValueGenerator` (`draw_uniform`, `draw_integer`, `choose_weighted`), `IdFactory` (`build_coded_id`, `build_batch_id`, `build_acquirer_reference`, and the new `read_batch_date`, decision L), `BusinessCalendar` (`get_eastern_date`, `get_eastern_seconds_after_midnight`, `build_utc_timestamp`, `add_business_days`, which already sends weekend batches to Monday), `check_column_types`, `CountReport`, `build_share_count_check`, `build_exact_count_check`, `check_count_matches`, the shared-format pattern of `merchant_changes.py`, and `PAYMENT_COLUMN_TYPES`, `CARD_PRESENT_SEGMENTS` and the segment names from task 15. No new calendar helper is needed.

**Not in this task:**

- The capture and void files (SRC-2.1 and SRC-3.1 as file columns), in task 18.
- Refund lines (SRC-5.5), in task 19 (refunds) and task 22 (their settlement lines).
- Adjustments (SRC-5.6, SRC-T.3), file names and line numbers, and the late file (SRC-T.4), in task 22.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-G.1 Payment paths | Each approved payment takes exactly one path; declined payments none | Task 30 |
| SRC-G.3 Batches | One batch per merchant per Eastern day, closed at 23:00; voids only before it | Task 18: the batch IDs in the files |
| SRC-G.4 Amounts | Captured, void and settled amounts are positive | Tasks 18, 22 |
| SRC-1.9 Expired authorizations | 0.5% of approved payments, no event | — |
| SRC-2.2 One capture per payment | At most one `capture_id` per payment | Task 30 |
| SRC-2.3 Timing by segment | As above (decisions D, E) | — |
| SRC-2.4 Amount | Partial e-commerce captures, restaurant tips | — |
| SRC-3.2 Before capture | 1% of approved e-commerce and restaurant payments | — |
| SRC-3.3 After capture | 0.5% of card-present payments, before the batch close | — |
| SRC-3.4 No partial voids | The void amount is the full amount | — |
| SRC-3.5 Voided payments never settle | No settlement date, reference or fees | Task 22 |
| SRC-5.2 Settlement date | Next business day 80%, the one after 20% | — |
| SRC-5.3 Acquirer reference | One per settled sale, unique | Task 22: refund and adjustment lines |
| SRC-5.4 Fees on sales | By card type, rounded half up | — |
| SRC-L.1 Acquirer reference | 23 digits, clearing date, Luhn check digit | — |
| SRC-C.4 Reproducibility | Same seed, same paths | Task 30 |
| SRC-C.12 IDs | `cap_`, `void_` and batch IDs | Task 30 |

## Tests

One test file per module. Each step is tested on hand-made input that already has the earlier steps' columns, so its tests don't run the other steps. Shares and invariants use the same hand-made month as task 15 (40 merchants, March 2026, scale 0.001, about 14,400 approved payments), run through the whole chain once, in a fixture in `tests/generator/business_rules/conftest.py` that the five test files share. Hand-made payments cover the exact cases: batch edges, the daylight-saving change, fees.

### `test_payment_paths.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestPaymentPathAssigner.test_assign_paths_declined_get_declined` | Every declined payment gets `declined`, every approved one another path | SRC-G.1 |
| `test_assign_paths_shares` | Expired 0.5% of approved; voided before capture 1% of approved e-commerce and restaurants; voided after capture 0.5% of approved card-present; all within 4 standard deviations | SRC-1.9, SRC-3.2, SRC-3.3 |
| `test_assign_paths_void_paths_only_where_allowed` | No subscription or retail payment voided before capture; no card-not-present payment voided after | SRC-3.2, SRC-3.3 |
| `test_summarize_paths_counts` | The report's lines on the hand-made month | — |
| `test_assign_paths_missing_column_raises_error` | Payments without `status` | — |
| `test_assign_paths_unknown_status_raises_error` | A payment with status `pending` | — |

### `test_captures.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestCaptureBuilder.test_build_captures_columns_follow_path` | Capture columns filled on `captured` and `voided_after_capture` only; `capture_due_ts` also on `voided_before_capture` | SRC-G.1, SRC-2.2 |
| `test_build_captures_timing_by_segment` | Subscriptions and retail captured in the authorization's second; e-commerce 1 second to 5 days later; restaurants 1 second to 6 hours later | SRC-2.3 |
| `test_build_captures_amounts` | E-commerce: about 3% partial, from 10% to 90% of the amount; restaurants: `full`, from the amount to 125% of it; others equal to the amount; all with two decimals and positive | SRC-2.4, SRC-G.4, SRC-C.7 |
| `test_build_captures_batch_closes_at_23_eastern` | Captures at 22:59:59 and 23:00:00 Eastern, in summer and winter time: the same day's batch, then the next day's; `batch_id` formatted | SRC-G.3, SRC-C.12 |
| `test_build_captures_ids_unique_and_formatted` | `cap_` plus 10 characters, unique | SRC-C.12 |
| `test_summarize_captures_counts` | The report's lines on the hand-made month | — |
| `test_summarize_captures_no_days_reports_zero` | An empty table covering 0 days: 0 captures a day, no division by zero | — |
| `test_build_captures_missing_column_raises_error` | Payments without `path` (the assigner hasn't run) | — |
| `test_build_captures_unknown_segment_raises_error` | An approved payment of a segment with no capture rule | — |

### `test_voids.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestVoidBuilder.test_build_voids_columns_follow_path` | Void columns filled on the two void paths only | SRC-G.1 |
| `test_build_voids_before_capture` | Between the authorization and `capture_due_ts`; the authorized amount; `out_of_stock` or `order_cancelled` | SRC-3.2, SRC-3.4 |
| `test_build_voids_after_capture` | From the capture to before its batch's 23:00 Eastern close, on the capture's Eastern day; the captured amount; `wrong_amount` or `duplicate_charge` | SRC-3.3, SRC-3.4, SRC-G.3 |
| `test_build_voids_after_capture_same_day_before_batch_close` | Hand-made: a capture at 23:40 Eastern, in the next day's batch, is voided before midnight Eastern; one at 22:59:59 in its own second | SRC-3.3, SRC-G.3 |
| `test_build_voids_empty_window_raises_error` | A void before capture whose capture was due in the authorization's second | — |
| `test_build_voids_ids_unique_and_formatted` | `void_` plus 10 characters, unique | SRC-C.12 |
| `test_summarize_voids_counts` | The report's line on the hand-made month | — |
| `test_summarize_voids_no_days_reports_zero` | An empty table covering 0 days: 0 voids a day | — |
| `test_build_voids_missing_column_raises_error` | Payments without the hidden capture columns (captures haven't run) | — |

### `test_settlement.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestSettlementBuilder.test_build_settlement_only_captured_path` | Settlement columns filled on `captured` only; none on voided payments | SRC-3.5 |
| `test_build_settlement_date` | Batches on a Friday, Saturday and Sunday settle on Monday or Tuesday; every payment of a batch shares its date; 80% of batches on the first business day | SRC-5.2 |
| `test_build_settlement_acquirer_reference` | 23 digits, a valid Luhn check digit, the settlement date's digits, unique | SRC-5.3, SRC-L.1 |
| `test_build_settlement_fees` | $100.00 credit gives 2.10, 0.14, 0.20 and 97.56; a debit and a prepaid case; $25.00 gives a network fee of 0.035, rounded to 0.04; a $0.10 debit sale nets −0.05 (decision O) | SRC-5.4 |
| `test_summarize_settlement_counts` | The report's lines on the hand-made month | — |
| `test_build_settlement_missing_column_raises_error` | Payments without `captured_amount` | — |
| `test_build_settlement_unknown_card_type_raises_error` | A captured payment with card type `corporate` | — |

### `test_payment_lifecycle.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestBuildPaymentPaths.test_build_payment_paths_columns_in_order` | `PAYMENT_PATH_COLUMN_TYPES`, in order; no hidden column left | — |
| `test_build_payment_paths_each_path_has_its_events` | Each path has exactly its columns filled: capture on `captured` and `voided_after_capture`, void on both void paths, settlement only on `captured`, nothing on `declined` or `expired` | SRC-G.1, SRC-2.2, SRC-3.5 |
| `test_build_payment_paths_same_seed_same_rows` | Two builds with seed 42 are equal; seed 43 differs | SRC-C.4 |
| `TestSummarizePaymentPaths.test_summarize_payment_paths_reports_in_order` | The four reports, in step order | — |
| `test_summarize_payment_paths_settled_mismatch_raises_error` | A table with one settlement removed | — |
| `test_summarize_payment_paths_missing_column_raises_error` | A table without `path` | — |

### `test_payment_path_format.py`

| Test | Cases | Rules |
| --- | --- | --- |
| `TestPaymentPathColumnTypes.test_payment_path_column_types_payments_then_steps` | The payments columns, then the four steps' columns, without the hidden ones | — |

### `tests/generator/core/test_identifiers.py` (decision L)

| Test | Cases | Rules |
| --- | --- | --- |
| `TestIdFactory.test_read_batch_date_reads_built_id` | `bat_20260815_00412` gives 2026-08-15; a null ID gives null | SRC-C.12 |
| `test_read_batch_date_invalid_batch_id_raises_error` | `bat_2026_00412` stops the job, naming it | SRC-C.12 |

### `test_payments.py` (changed)

| Test | Change |
| --- | --- |
| `test_build_payments_columns_in_order` | Expects `sequence_number` (bigint) after `segment` |
| `payment_month` fixture | Reads the shared month from `conftest.py` instead of building its own (decision N) |

## Decisions to make

**B. The shape of the output.**

- **B1 (recommended):** one wide table, one row per payment, which task 29 saves as `generator_payments`. Each payment has at most one capture, one void and one sale line (SRC-2.2, SRC-3.4, SRC-5.3), so nothing repeats. Refunds and disputes read one table, and the sources filter it (for example, captures are the rows with a `capture_id`). The hidden `path` column names the path, for the tests and later tasks.
- B2: separate tables for captures, voids and settled sales. Closer to the files, but each later task would need joins to get back to the payment.

**C. The numbers behind the new IDs and the acquirer reference.** The `cap_` and `void_` IDs and the reference are built from a sequence number. Task 15 computed one per payment and dropped it.

- **C1 (recommended):** `build_payments` keeps `sequence_number` as a hidden column, and this task reuses it. That costs no second sort. The ID factory's prefix shuffle keeps `cap_`, `void_` and `auth_` codes apart. The reference takes the number's last 11 digits; with the clearing date in it, the reference stays unique.
- C2: number the payments again in this task with `add_sequence_numbers`. Task 15 is unchanged, but this needs a second sort of the month.

**D. Restaurants paid by card in person.** SRC-2.3 says card-present payments are captured in the same second, and also that restaurants capture within 6 hours. Most restaurant payments are both.

- **D1 (recommended):** the segment rule wins: every restaurant payment is captured within 6 hours. This fits SRC-2.4 (a tip is added at capture) and SRC-3.2, which counts restaurants among "the ones not captured at authorization".
- D2: card-present restaurant payments are captured in the same second, so only the 10% online ones take up to 6 hours. Their tip would then be added in the same second as the authorization.

**E. Retail paid online.** SRC-2.3 doesn't cover the 10% of retail payments that are card-not-present.

- **E1 (recommended):** captured in the same second, like card-present retail. SRC-3.2 names only e-commerce and restaurants as the payments captured later.
- E2: like e-commerce, 0 to 5 days later. This would conflict with SRC-3.2's list.

**F. Which payments expire.** SRC-1.9 says 0.5% of approved payments. Card-present and subscription payments are captured in the same second, so an expiry is odd for them.

- **F1 (recommended):** 0.5% of every approved payment, as the rule reads: the merchant's system never sent the capture. SRC-2.3 then gives the timing of the captures that do happen.
- F2: only e-commerce and restaurant payments expire, at about 1.1%, so the total is still 0.5%.

**G. The shapes the spec doesn't give.**

- **G1 (recommended):** uniform draws everywhere:
  - capture delays to the second, over the segment's range;
  - the partial share between 10% and 90%;
  - the tip between 0% and 25%, rounded half up to the cent;
  - each void's time between its two limits;
  - the two reasons of each void type, 50/50.
- G2: shapes closer to real data: e-commerce ships in warehouse hours, tips cluster at 15% to 20%, and so on. More constants, for no metric that uses them.

**H. Captures after the merchant closes, and after the window.** An e-commerce sale on a merchant's last day can be captured up to 5 days after it closes. A capture or settlement can also fall after `end_date`.

- **H1 (recommended):** keep both. The authorization was made while the merchant sold, and a closed merchant's pending orders still ship. The sources drop anything that arrives after `end_date` (SRC-C.1), as task 15 does for the last evening.
- H2: expire or void the payments still open when the merchant closes. That needs the versions in this task.

**I. The clearing date in the acquirer reference.** SRC-L.1 says the reference carries the clearing date, and its example (`…6229…`, 17 August) sits on a settlement line dated 17 August, for a capture batched on the 15th.

- **I1 (recommended):** the settlement date, as in the spec's example.
- I2: the batch date, when the batch is sent for clearing. This would not match the example.

**J. The void volume doesn't add up.** The Volumes table says about 50 voids a day (35,000 over 24 months). SRC-3.2 and SRC-3.3 give fewer. Out of about 4,600 approved payments a day, with the segment mix 40/20/20/20 (SRC-9.3):

- before capture: 1% of e-commerce and restaurants (60%) = 27.6;
- after capture: 0.5% of card-present (40% × 90% = 36%) = 8.3;
- total: about 36 a day, about 26,000 over 24 months: 25% under the table, outside SRC-V.1's ±10%.

The other totals agree:

- captures: 4,600 − 23 expired − 27.6 voided before capture = about 4,550, against the table's 4,530;
- sale lines: about 3.3 million over 24 months, plus about 100,000 refunds, against 3.4 million.

Options:

- **J1 (recommended):** change the Volumes table to "about 36" a day and "about 26,000" over 24 months, in this PR. The rates are the stated rules, and the table is derived from them.
- J2: keep the table and raise the rates. For example, voiding 1.5% before capture gives about 50 a day, but SRC-3.2 says 1%.

**K. The reports.**

- **K1 (recommended):** one report per step, each on what that step decides (above): the paths' three shares; captures per day and the partial share; voids per day; the second-day settlement share. Before them, the lifecycle's exact settled check.
- K2: only the exact settled check.

## Decisions made

- **A. Where the code goes (2026-12-14).** One module per job, in `business_rules/`, so that no file holds classes that do different things and no class does several jobs:
  - `payment_paths.py`, `PaymentPathAssigner`: the path of each payment.
  - `captures.py`, `CaptureBuilder`: the capture and its batch.
  - `voids.py`, `VoidBuilder`: the voids.
  - `settlement.py`, `SettlementBuilder`: the settlement date, the acquirer reference and the fees.
  - `payment_path_format.py`: what the four steps share (path names, column types, the batch close), as `merchant_changes.py` does for the merchants. The steps import it and never each other.
  - `payment_lifecycle.py`: runs the four steps in order; nothing imports it.

  Chosen over one class for every step, two classes (gateway and settlement), several classes in one file, and one strategy class per path (the captured and voided-after-capture paths share the whole capture step). The batch and settlement steps are split so that each method adds what its name says: `_add_batch_date` and `_add_batch_id`, `_add_settlement_date` and `_add_acquirer_reference`.

- **L. Reading the batch date back (2026-12-14).** Found while writing the code: the settlement report checks the second-business-day share, which needs each batch's date, but the hidden `batch_date` is dropped before the reports run. `IdFactory.read_batch_date(batch_id)`, next to `build_batch_id`, reads it back from the batch ID and stops the job on a malformed ID. Chosen over keeping `batch_date` as an output column and over dropping the check. This replaces the spec's "no new ID helper".
- **M. Spark's code-generation fallback (2026-12-14).** Found while running the hand-made month: Spark logs `ERROR CodeGenerator: ... Code grows beyond 64 KB` once per payments job. The generated Java for the payments stage is too large to compile, so Spark falls back to interpreted execution on its own; the results are the same. It starts with decision C (task 15's code, which dropped `sequence_number` in `_add_ids`, compiles). Accepted and documented: task 31 checks the job log when the generator first runs on Databricks, where Photon may not use this path. Chosen over reworking the payments plan now and over reverting decision C.
- **N. Small additions while coding (2026-12-14).** `PaymentPathAssigner` stops the job on a status other than `approved` or `declined`, instead of treating it as approved. `payments.py` gets `CARD_PRESENT_CHANNEL`, which the path step reads. The hand-made month moved from `test_payments.py` to `tests/generator/business_rules/conftest.py`, so the payment and path tests share one build per session.
- **O. Negative net amounts (2026-12-14, `/code-review` finding 4).** A partial capture can be smaller than the fixed interchange fee: a $0.10 debit capture pays $0.15, so its net amount is −$0.05. Allowed, as acquirers do deduct fees beyond the amount on tiny sales; SRC-G.4 covers the gateway amounts, which stay positive. Chosen over a $1.00 floor on partial captures.
- **P. A void after capture comes the same day (2026-12-14, `/code-review` finding 3).** A restaurant payment captured at 23:00 Eastern or later is in the next day's batch, so its void could come almost a day later. The void now falls between the capture and the earlier of its batch's close and the end of the capture's Eastern day, so both parts of SRC-3.3 hold. Chosen over reading "the same day" as the batch day.
- **Q. A batch settles whole (2026-12-14, `/code-review` findings 1 and 2).** The 1-or-2 business-day draw was keyed on the payment, so one merchant-day batch could be split across two settlement dates; SRC-5.2 settles a batch. The draw is now keyed on `batch_id`, the settlement step reads `batch_id`, and the settlement report counts distinct batches.
- **R. `/code-review` nits (2026-12-14).** A voided payment with an empty window stops the job (finding 6). The two `read_batch_date` tests name SRC-C.12 (finding 7). E-commerce captures still start 1 second after the authorization (finding 5), as decision G1 and this spec say, so a void before capture always has room.
- **B–K (2026-12-14):** all approved as recommended: B1, C1, D1, E1, F1, G1, H1, I1, J1, K1. The method names of `CaptureBuilder` and `VoidBuilder` are approved: one method per column, or per pair of columns that belong together.

## Result

- **Code:** `payment_path_format.py`, `payment_paths.py` (`PaymentPathAssigner`), `captures.py` (`CaptureBuilder`), `voids.py` (`VoidBuilder`), `settlement.py` (`SettlementBuilder`) and `payment_lifecycle.py` (`build_payment_paths`, `summarize_payment_paths`) in `business_rules/`. `payments.py` keeps `sequence_number` (decision C), and `IdFactory` reads batch dates back (decision L).
- **Spec:** the Volumes table gives voids as about 36 a day and 26,000 over 24 months (decision J).
- **The hand-made month (40 merchants, March 2026, scale 0.001):** the reports read
  - payment paths report: expired 70 (expected 72, range 38 to 106) ok; voided before capture 76 (expected 72, range 38 to 105) ok; voided after capture 27 (expected 32, range 10 to 55) ok
  - captures report: captures per day 459 over 31 days (the spec's 453 a day at this scale); partial captures 103 (expected 107, range 66 to 147) ok
  - voids report: voids per day 3.3 over 31 days (the spec's 3.6 a day at this scale)
  - settlement report: batches settled the second business day 242 (expected 259, range 201 to 317) ok
- **Tests:** 625 pass locally and in CI (lint and unit tests, bundle validate and dbt build), with 100% line coverage; ruff and mypy are clean. The rule coverage command now finds tests for SRC-G.1, SRC-G.3, SRC-G.4, SRC-1.9, SRC-2.2 to SRC-2.4, SRC-3.2 to SRC-3.5, SRC-5.2 to SRC-5.4 and SRC-L.1, and no unknown IDs. SRC-2.1, SRC-3.1, SRC-5.1, SRC-5.5 and SRC-5.6 stay for tasks 18, 19 and 22.
- **`/code-review`:** findings 1 and 2 fixed as decision Q, finding 3 as decision P, finding 4 kept as decision O, nits 6 and 7 fixed and nit 5 kept (decision R).
- **Not yet:** the run on the spec run's full months (task 29).
