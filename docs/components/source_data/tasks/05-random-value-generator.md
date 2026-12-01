# Task 5: Random value generator

**Status:** done · **PR:** [#32](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/32) · [Plan](../plan.md)

## Why this task is needed

Generating synthetic data is mostly a long series of random choices. For each payment: is it approved, what is its amount, is it refunded, is it disputed? For each dispute: which reason code, how many days after the sale, is it won or lost? This task builds the one class that makes those choices. The business rules (tasks 12 to 28) build the tables and fill every column. When a value has to be random, they ask this class for a number and turn it into the column's value.

The spec puts two conditions on those choices (SRC-C.4):

- **Running the generator twice with the same settings gives identical files.** Every choice must come out the same on every run.
- **The result doesn't depend on how Spark splits the data.** Spark spreads a table over several **partitions** (pieces processed in parallel), and their number can change between runs. Spark's own random function, `rand()`, gives each partition its own sequence of numbers, so the same payment can get a different value when the data is split into 8 pieces instead of 4. That rules out `rand()`.

### Example: which columns of a source use the class

Take Source 6, [dispute notifications](../spec.md#source-6-dispute-notifications). Only some of its columns are random. The others are copied, worked out by a fixed rule, or generated as IDs:

| Column | Where its value comes from | Uses the class? |
| --- | --- | --- |
| `notification_id`, `dispute_id` | Generated IDs (task 6) | No |
| `acquirer_reference` | Copied from the payment's settlement (task 16) | No, except to pick the few disputes that get the "unmatched acquirer reference" trap |
| `network` | Copied from the payment's card, which was drawn earlier (task 15) | No |
| `reason_code` | First the reason category by the merchant's segment (SRC-6.7), then a code in that category | **Yes:** two weighted choices |
| `amount` on `chargeback_opened` | Full sale amount in 92% of disputes, part of it in 8% (SRC-6.6) | **Yes:** a chance, then a share of the amount, rounded to cents |
| `amount` on `dispute_won`, `dispute_lost` | Fixed rule: the amount returned on a win, 0 on a loss | No |
| `received_ts` | Days after the sale (SRC-6.5), then moved to a business day (task 7) and to the batch time (task 9) | **Yes:** a weighted choice of the period, then a whole number of days |
| `notification_type` | Which notices a dispute gets, from its outcome (below) | **Yes** |
| `respond_by` | Fixed rule: received date + 30 days (SRC-6.8) | No |
| `cardholder_name`, `cardholder_email` | Copied from the payment | No |

Draws also decide how many notices a dispute gets:

1. Is the sale disputed? A chance, from the dispute probability (SRC-6.4). If not, it has no notices.
2. Every disputed sale gets a `chargeback_opened` notice.
3. First round outcome: under $25 it is auto-accepted (a fixed rule, not chance); otherwise a weighted choice between accepted, expired and fought (SRC-6.9). Accepted and expired disputes get no more notices.
4. A fought dispute is won or lost: a chance, from the win rate of its reason category (SRC-6.10). It adds a `dispute_won` or `dispute_lost` notice.
5. A won dispute may go to pre-arbitration: a 15% chance (SRC-6.11), and so on for later rounds.

## How a random value is made

Each value is worked out from three inputs:

- **The seed** of the run, such as `42`, from the scenario (task 4). A different seed gives different data.
- **The key**: the column (or columns) that identifies the record, such as `payment_id`.
- **The salt**: a short label naming the choice, such as `"refund"` or `"void"`.

Spark's built-in **hash function**, `xxhash64`, turns these three inputs into a large whole number that looks random. The same inputs always give the same number, on any machine and in any partition. Change one character and the number is completely different. The class then scales that number to a value between 0 and 1, and shapes it into what the business rule asked for.

**Why the salt is needed.** One payment faces many choices. If only the seed and `payment_id` were hashed, every choice about a payment would get the same number. The payments picked for a refund would then be the same ones picked for a void and for a dispute. The salt gives each choice its own number:

| Seed | Key | Salt | Value between 0 and 1 |
| --- | --- | --- | --- |
| 42 | pay_001 | `"refund"` | 0.9302 |
| 42 | pay_001 | `"void"` | 0.9305 |

### Independent draws, exclusive events

Each draw is independent of the others, so on its own nothing stops one payment from getting a `void` draw that says "voided" and a `refund` draw that says "refunded". With a 1% void rate and a 3% refund rate, about 3 payments in 10,000 would. The class doesn't prevent this, and shouldn't: it only knows numbers, not the payment lifecycle.

The business rules prevent it, by following the lifecycle in order. Each rule draws only on the records still eligible for its event, so an event that excludes another removes the record before the later rule runs:

1. **Voids** (task 16) draw on approved payments (SRC-3.2, SRC-3.3).
2. **Settlement** (task 16): voided payments never settle (SRC-3.5).
3. **Refunds** (task 19) draw only on settled payments (SRC-4.2). A voided payment is not in the table the refund rule works on, so its refund draw is never made.
4. **Disputes** (task 23) draw only on settled sales that are not fully refunded (SRC-6.4).

This also gives the rates the spec asks for: SRC-4.3 says 3% *of settled sales*, so the refund rule compares the draw with 0.03 on settled sales only.

When the outcomes of one choice exclude each other within the same records, a single `choose_weighted` makes the choice, so a record always gets exactly one outcome. Example: a dispute's first round is accepted, expired or fought (SRC-6.9), never two of them.

The acceptance check "every payment follows one of the gateway paths" (spec, [Acceptance checks](../spec.md#acceptance-checks)) confirms on the generated history that no payment is both voided and refunded.

## What will be built

**`RandomValueGenerator`** in `src/corvella/generator/core/random_value_generator.py`, plus `src/corvella/generator/core/__init__.py` with the package docstring. It is created with the scenario, and takes the seed from it:

```python
random_values = RandomValueGenerator(scenario)
```

It has three methods. Each takes the key (one column name, or a list of names) and the salt.

### What each method returns

The methods don't compute anything when they are called. Spark works in two steps: first the code describes the columns to add, then Spark computes them when the data is written or counted. So each method returns a **column expression**: the description "for each row, hash the key with the seed and the salt, and shape the result". The business rule adds it to its table with `withColumn`, and Spark fills in a value for every row.

| Method | Returns | What a business rule does with it |
| --- | --- | --- |
| `draw_uniform(key, salt)` | A number from 0 up to, but not including, 1. Every value in the range is equally likely (that is what "uniform" means). | Turns it into yes or no by comparing it with a chance. For a 3% refund rate: `refund_draw < 0.03`. None of the five payments in the example below is below 0.03, so none is refunded. |
| `draw_uniform(key, salt, low, high)` | The same, but a number from `low` up to, but not including, `high`. | Uses it as a value in a range. A partial capture takes 10% to 90% of the amount: `low=0.10, high=0.90`. |
| `draw_integer(key, salt, low, high)` | A whole number from `low` to `high`, both included, each equally likely. | Uses it as a count or a delay: a refund 1 to 30 days after settlement. |
| `choose_weighted(key, salt, weights)` | One of the keys of `weights`, picked in proportion to its weight. | Uses it as a category: decline reason `51` in half the cases, `05` in 30%, `91` in 20%. |

Example, on five payments:

```python
result = (
    payments.withColumn("refund_draw", random_values.draw_uniform("payment_id", "refund"))
    .withColumn("void_draw", random_values.draw_uniform("payment_id", "void"))
    .withColumn(
        "capture_share",
        random_values.draw_uniform("payment_id", "capture_share", low=0.10, high=0.90),
    )
    .withColumn(
        "refund_delay_days",
        random_values.draw_integer("payment_id", "refund_delay", low=1, high=30),
    )
    .withColumn(
        "decline_reason",
        random_values.choose_weighted(
            "payment_id", "decline_reason", {"51": 50, "05": 30, "91": 20}
        ),
    )
)
```

| payment_id | refund_draw | void_draw | capture_share | refund_delay_days | decline_reason |
| --- | --- | --- | --- | --- | --- |
| pay_001 | 0.9302 | 0.9305 | 0.5050 | 4 | 51 |
| pay_002 | 0.8140 | 0.7165 | 0.2684 | 29 | 05 |
| pay_003 | 0.3819 | 0.8177 | 0.3194 | 29 | 51 |
| pay_004 | 0.2980 | 0.9245 | 0.4933 | 1 | 05 |
| pay_005 | 0.7238 | 0.1260 | 0.8669 | 15 | 51 |

(Real output of `RandomValueGenerator` with seed 42.)

On 100,000 payments, the class gave 3.07% below 0.03 (for 3%) and decline reasons of 49.9%, 30.0% and 20.0% (for 50%, 30% and 20%). The same payments split into 8 partitions got exactly the same values.

### Errors

Mistakes in how a method is called are caught as soon as the method is called, before Spark processes any data. The method raises an error that names the wrong value:

| Mistake | Error |
| --- | --- |
| The key is neither a column name nor a list, such as `7`. | `TypeError: key must be a column name or a list of them, got 7` |
| The key is an empty list. | `ValueError: key must name at least one column, got []` |
| A key column name is not text. | `TypeError: key column names must be strings, got 7` |
| The salt is not text. | `TypeError: salt must be a string, got 7` |
| The salt is empty. | `ValueError: salt must not be empty` |
| `draw_uniform`: `low` or `high` is NaN or infinite. | `ValueError: low and high must be finite, got low=0.0, high=nan` |
| `draw_uniform`: `low` is not below `high`. | `ValueError: low must be below high, got low=2.0, high=1.0` |
| `draw_integer`: `low` or `high` is not a whole number (`True` and `False` are rejected too). | `TypeError: low and high must be whole numbers, got low=1.5, high=30` |
| `draw_integer`: `low` is above `high`. | `ValueError: low must be at most high, got low=31, high=30` |
| `choose_weighted`: no weights. | `ValueError: weights must have at least one choice, got {}` |
| `choose_weighted`: a choice is not text. | `TypeError: every choice must be a string, got 51` |
| `choose_weighted`: a weight is not a number (`True` and `False` are rejected too). | `TypeError: every weight must be a number, got '05': True` |
| `choose_weighted`: a weight is NaN or infinite. | `ValueError: every weight must be finite, got '05': nan` |
| `choose_weighted`: a weight is 0 or less. | `ValueError: every weight must be above 0, got '05': 0` |

One mistake can only be seen when Spark reads the rows: **a row whose key is null** (empty). Spark hashes every null key to the same number, so without a check all those rows would silently get the same "random" value. Instead, Spark stops the job, and Python receives `pyspark.errors.exceptions.captured.SparkRuntimeException` with the message `key column payment_id is null for salt 'refund'`.

## How it will be built

One private method does the shared work: it hashes the seed, the salt and the key columns with `xxhash64`, and keeps 53 of the 64 bits of the result. That is exactly the precision a decimal number in Spark (`double`) can hold, so the scaled value is always below 1. The three methods then shape it:

- **`draw_uniform`** stretches the number from 0–1 to `low`–`high`.
- **`draw_integer`** takes the hash's remainder after dividing by the number of values (`high - low + 1`), then adds `low`. It works only with whole numbers, so it can never fall outside the range because of rounding.
- **`choose_weighted`** sorts the choices, lines up their shares between 0 and 1, and picks the one the number falls in. The last choice takes everything left over, so a row always gets a choice. Sorting means that `{"51": 50, "05": 30}` and `{"05": 30, "51": 50}` pick the same way.

The values are decimal numbers (`double`), which suits chances and shares. Money is never drawn directly: a business rule that turns a draw into an amount rounds it to `DECIMAL(18,2)`.

Key columns should be text, as every ID in the generator is. The hash of the number `1` differs from the hash of the text `"1"`, so changing a key column's type would change every value drawn from it.

**Not in this task:**

- A draw from a normal (bell-shaped) distribution, needed for the log-normal ticket size (SRC-1.6). It will be added in task 15, where the ticket size is built.
- IDs: task 6 builds them.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.4 Reproducibility | Values come from a hash of the key and the seed, not `rand()`; the same inputs give the same values however the data is partitioned | Two full runs give identical files: task 30 |

## Tests

`tests/generator/core/test_random_value_generator.py`, class `TestRandomValueGenerator`. The tests use the local SparkSession, on a table of 10,000 payment IDs. Because the values come from a fixed seed, a test always gets the same numbers: it can't pass one day and fail the next.

Tests marked "each method" run once for each of the three methods.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_draw_same_inputs_give_same_values_whatever_the_partitioning` | Each method: the same IDs in 1 partition and in 8 give the same value for every ID | SRC-C.4 |
| `test_draw_key_of_two_columns_gives_same_values_whatever_the_partitioning` | Key `["merchant_id", "on_date"]`: same values in 1 and 8 partitions, and different from the values of either column alone | SRC-C.4 |
| `test_draw_different_seed_gives_different_values` | Each method with seed 42 and seed 43: at least 99% of `draw_uniform` values differ (fewer for the other two, which have few possible values: at least 90% for 30 integers, at least 40% for 3 choices) | SRC-C.4 |
| `test_draw_different_salt_gives_different_values` | Salt `"refund"` and `"void"`, same thresholds as the seed test | — |
| `test_draw_uniform_stays_in_range_and_spreads_evenly` | 0 to 1, and 10 to 90: every value in range, and each tenth of the range holds 10% ± 1 point of the values | — |
| `test_draw_integer_covers_every_value_in_range` | 1 to 30: only those values, every one present, each in 1/30 of the rows ± 1 point | — |
| `test_choose_weighted_shares_follow_weights` | Weights 60/30/10: shares within 2 points of 60%, 30% and 10%; no row without a choice | — |
| `test_choose_weighted_weight_order_does_not_change_picks` | The same weights written in two orders give the same pick for every ID | — |
| `test_draw_null_key_raises_error` | Each method, on a row with a null `payment_id`: `SparkRuntimeException` naming the column and the salt | — |
| `test_draw_invalid_key_or_salt_raises_error` | Each method: key `[]` (`ValueError`); key `7`, key `[7]` and salt `7` (`TypeError`); salt `""` (`ValueError`) | — |
| `test_draw_uniform_low_or_high_not_finite_raises_error` | high NaN; low NaN; high infinite; low minus infinite | — |
| `test_draw_uniform_low_not_below_high_raises_error` | low 1.0 and high 1.0; low 2.0 and high 1.0 | — |
| `test_draw_integer_low_or_high_not_whole_number_raises_error` | low 1.5; high 30.0; low `True` | — |
| `test_draw_integer_low_above_high_raises_error` | low 31, high 30 | — |
| `test_choose_weighted_invalid_weights_raises_error` | `{}`; a weight of 0; a weight of -1; a NaN weight; an infinite weight | — |
| `test_choose_weighted_choice_or_weight_of_wrong_type_raises_error` | choice `51`; weight `True`; weight `"30"` | — |
| `test_choose_weighted_single_choice_picks_it_for_every_row` | Weights `{"51": 1}`: every row gets `51` | — |
| `test_choose_weighted_single_choice_null_key_raises_error` | Weights `{"51": 1}` on a row with a null `payment_id` | — |

Each error test checks the exception type and that the message names the wrong value.

## Decisions made

1. **Class name:** `RandomValueGenerator`, in `core/random_value_generator.py`.
2. **Created with the scenario, not a bare seed:** `RandomValueGenerator(scenario)` reads `scenario.seed`. The seed is checked once, when the scenario is created, as task 4 decided; the tests share one small scenario.
3. **A key can be one column name or a list of names.** `draw_uniform("payment_id", ...)` and `draw_uniform(["merchant_id", "on_date"], ...)` both work.
4. **Null keys stop the job** with an error naming the column and the salt.
5. **No normal distribution yet:** `draw_normal` is added in task 15, where the ticket size is built.
6. **Voids, refunds and disputes stay exclusive through the business rules, not the draws** (see [Independent draws, exclusive events](#independent-draws-exclusive-events)), answering the user's question about a payment drawn for both.
7. **Tolerance of the integer spread: ± 1 point, not ± 0.5.** On 10,000 rows a value's share varies by chance by about 0.18 points, so ± 0.5 failed for one of the 30 values with seed 42 (3.85% against 3.33%), although on 1,000,000 rows every value is within 0.04 points. ± 1 point is 5.6 times that variation and keeps the test on the same 10,000 IDs.
8. **Two checks added during the code:** a key that is neither a column name nor a list raises `TypeError`, and `draw_integer` rejects a `low` or `high` that is not a whole number, which would otherwise give decimal "integers".
9. **Checks added after the code review:** a NaN or infinite bound in `draw_uniform`, or weight in `choose_weighted`, raises `ValueError` (NaN fails every comparison, so it passed the existing checks and gave NaN draws or always the last choice). A choice that is not text, or a weight that is not a number, raises `TypeError` naming the entry. The extra null check in `choose_weighted` is kept only for a single choice, where no comparison reads the hash.

## Result

- 53 pytest tests in `test_random_value_generator.py` pass locally and in CI (94 in the suite), with 100% line coverage of `random_value_generator.py`. They name SRC-C.4; two full runs giving identical files is left to task 30.
- On 100,000 payments, 3.07% of `draw_uniform` values fall below 0.03, and the 50/30/20 weights give 49.9%, 30.0% and 20.0%.
- Ruff passes, including the formatting of the code examples in this file. No dbt changes, so CI only validated the bundle.
