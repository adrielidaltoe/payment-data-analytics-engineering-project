# Task 6: Identifiers

**Status:** done · **PR:** [#34](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/34) · [Plan](../plan.md)

## Why this task is needed

Every row the generator writes carries IDs: a payment has a `payment_id`, its authorization an `authorization_id`, its dispute a `dispute_id`, and so on. The silver and gold models join the sources on these IDs, and the dbt tests check that they are unique. So the IDs must:

- **Never collide** (SRC-C.12). Two payments must never share an ID, even when they are generated in different sale months.
- **Come out the same on every run** (SRC-C.4). The random value generator (task 5) draws a payment's values from its `payment_id`, so a payment that got a different ID would also get different values.
- **Look like the spec's examples:** a prefix and a 10-character code (`pay_8F3K2Q7A1B`), a plain number for merchants, account managers and analysts (`mer_00412`, `acm_014`, `ops_007`), and the exceptions: the capture batch ID (`bat_20260815_00412`) and the 23-digit acquirer reference with its check digit (SRC-L.1).

This task builds the class that makes all of them. The business rules that create the rows (payments in task 15, disputes in task 23, …) call it.

## How a unique ID is made

An ID starts from a **sequence number**, a whole number given to each row. Different rows get different numbers, so they get different IDs. The code is a fixed function of the number: the same number always gives the same code, and two different numbers never give the same code.

**Where the numbers come from.** The business rules generate one sale month at a time (see the plan), and each month must be able to run on its own. So the number combines the month and the row's position in the month:

```
sequence number = month number × 10,000,000,000 + row number in the month
```

The month number counts months from year 0 (`year × 12 + month - 1`; August 2026 is 24,319). The row number is 1, 2, 3, … after sorting the month's rows by columns that identify each row, such as the merchant and the authorization time. Sorting, not Spark's partitions, sets the numbers, so they are the same on every run. A month has room for 10 billion rows; at 1% scale it has about 500,000 payments.

| Sale month | Row in the month | Sequence number |
| --- | --- | --- |
| August 2026 | 1 | 243,190,000,000,001 |
| August 2026 | 2 | 243,190,000,000,002 |
| September 2026 | 1 | 243,200,000,000,001 |

**From number to code.** The sequence number becomes the 10-character code in two steps.

*Step 1: shuffle the number.* Consecutive payments have consecutive numbers (…001, …002, …003). Written directly, their codes would differ only in the last character, and the IDs would look like a counter. So the number is first replaced by another one, worked out by a fixed formula:

```
shuffled = (number × A + B) mod 2⁵⁰
```

`mod 2⁵⁰` keeps the remainder after dividing by 2⁵⁰, so the result always stays below 2⁵⁰. A and B are two fixed numbers written in the code. The formula doesn't create collisions: as long as A is odd, two different numbers always give two different results, so the shuffle only reorders the numbers. A small version of the same formula shows it, with 16 instead of 2⁵⁰, A = 5 and B = 3:

| Number | 1 | 2 | 3 | 4 | 5 | … |
| --- | --- | --- | --- | --- | --- | --- |
| (number × 5 + 3) mod 16 | 8 | 13 | 2 | 7 | 12 | … |

Neighbors land far apart, and going through 0 to 15, every result from 0 to 15 appears exactly once.

B is different for each prefix. A payment and its authorization share a sequence number, so without this they would get the same code (`pay_3DDAMRTXA9` and `auth_3DDAMRTXA9`). With it, they get unrelated codes.

*Step 2: write the shuffled number with 32 characters.* Decimal numbers use 10 characters (0 to 9); here 32 are used, so each character holds more and 10 characters are enough for any number below 2⁵⁰, about a million billion. The 32 characters are the digits and the letters except E, I, O and U. Leaving out I and O avoids confusion with 1 and 0, and leaving out vowels makes codes that spell words rare. The spec's examples use only these characters.

## What will be built

**`IdFactory`** in `src/corvella/generator/core/identifiers.py`. The same module defines the two enums naming the prefixes, so everything about the IDs' format lives in one file. A business rule imports what it needs from there: `from corvella.generator.core.identifiers import CodedPrefix, IdFactory`.

- **`CodedPrefix`**: the IDs with a 10-character code. `PAYMENT` (`pay`), `AUTHORIZATION` (`auth`), `CAPTURE` (`cap`), `VOID` (`void`), `REFUND` (`ref`), `DISPUTE` (`dsp`), `NOTIFICATION` (`ntf`), `ALERT` (`alr`), `ALERT_EVENT` (`ale`), `CASE_ACTION` (`act`).
- **`NumberedPrefix`**: the IDs with a zero-padded number. `MERCHANT` (`mer`, 5 digits), `ACCOUNT_MANAGER` (`acm`, 3 digits), `ANALYST` (`ops`, 3 digits).

The enums make a mistyped prefix impossible: `CodedPrefix.PAYMNT` fails as soon as Python reads it.

`IdFactory` holds no settings, so it is created with no arguments. Like the random value generator, each method that builds an ID returns a **column expression**, which Spark computes for every row.

| Method | Takes | Returns |
| --- | --- | --- |
| `add_sequence_numbers(table, sale_month, order_columns)` | A DataFrame, the `SaleMonth` (task 4) its rows belong to, and the columns that identify each row, in sort order | The DataFrame with a new `sequence_number` column (`bigint`) |
| `build_coded_id(prefix, sequence_number)` | A `CodedPrefix` and a column of sequence numbers | `pay_3DDAMRTXA9` |
| `build_numbered_id(prefix, number)` | A `NumberedPrefix` and a column of numbers, from 1 up to the largest the width holds (99,999 for merchants) | `mer_00412` |
| `build_batch_id(batch_date, merchant_id)` | A column of batch dates (US Eastern) and a column of merchant IDs | `bat_20260815_00412` |
| `build_acquirer_reference(clearing_date, sequence_number)` | A column of clearing dates and the payment's sequence number | `24692166229900000000016` |

Example, on the first payments of August 2026:

```python
id_factory = IdFactory()
payments = id_factory.add_sequence_numbers(
    payments, sale_month, ["merchant_id", "authorized_ts", "payment_index"]
)
payments = payments.withColumn(
    "payment_id", id_factory.build_coded_id(CodedPrefix.PAYMENT, F.col("sequence_number"))
).withColumn(
    "authorization_id",
    id_factory.build_coded_id(CodedPrefix.AUTHORIZATION, F.col("sequence_number")),
)
```

| sequence_number | payment_id | authorization_id |
| --- | --- | --- |
| 243190000000001 | pay_3DDAMRTXA9 | auth_42G5RFAWQW |
| 243190000000002 | pay_P1S7SA4V0P | auth_PPV2WZMTF9 |
| 243190000000003 | pay_8P54XVFRQ3 | auth_9B701HYR4P |

(Real output of a prototype of the formula above.)

### The acquirer reference

The 23 digits of SRC-L.1, built from the clearing date and the payment's sequence number:

| Part | Digits | Example | Where it comes from |
| --- | --- | --- | --- |
| Format code | 1 | `2` | Fixed |
| Acquirer's BIN | 6 | `469216` | Fixed: Corvella's acquirer |
| Clearing date | 4 | `6229` | Last digit of the year, then the day of the year (Aug 17, 2026 is day 229) |
| Sequence | 11 | `90000000001` | The last 11 digits of the payment's sequence number: the month number's last digit, then the row number |
| Check digit | 1 | `6` | The Luhn (mod 10) check digit of the 22 digits before it, the algorithm card numbers and ARNs use |

The reference is unique per sale: two sales with the same clearing date have different sequences. The 11 digits drop all but the last digit of the month number, but sales cleared on the same day come from the same month or the one before, whose last digits differ.

### The capture batch ID

`bat_`, the batch date as `yyyyMMdd`, `_`, and the merchant's number (the digits of its `merchant_id`): `bat_20260815_00412`. One batch per merchant per day (SRC-G.3), so the date and the merchant make it unique.

### Errors

Mistakes in how a method is called raise an error at the call, before Spark reads any data:

| Mistake | Error |
| --- | --- |
| `build_coded_id` gets a prefix that is not a `CodedPrefix`, such as `"pay"` or `NumberedPrefix.MERCHANT`. | `TypeError: prefix must be a CodedPrefix, got 'pay'` |
| `build_numbered_id` gets a prefix that is not a `NumberedPrefix`. | `TypeError: prefix must be a NumberedPrefix, got 'mer'` |
| `add_sequence_numbers`: no order columns. | `ValueError: order_columns must name at least one column, got []` |
| `add_sequence_numbers`: an order column is not in the table. | `KeyError: order column 'authorized_ts' is not in the table; its columns are ['merchant_id', ...]` |
| `add_sequence_numbers`: the table already has a `sequence_number` column. | `ValueError: the table already has a sequence_number column` |

Some mistakes can only be seen when Spark reads the rows. Spark then stops the job, and Python receives a `SparkRuntimeException` naming the problem:

| Mistake | Message |
| --- | --- |
| Two rows of a month have the same values in all the order columns, so their order (and their numbers) could change between runs. | `order columns ['merchant_id', 'authorized_ts'] don't identify each row: two rows have ["mer_00412","2026-08-03 14:02:11"]` |
| A value used to build an ID is null. | `sequence_number is null for prefix 'pay'` (and likewise for the other inputs) |
| `build_coded_id`, `build_acquirer_reference`: a sequence number below 0 or from 2⁵⁰ up. Such a number would wrap around in the shuffle and could share a code with another one. | `sequence_number for prefix 'pay' must be from 0 to 1125899906842623, got -1` |
| A month has 10¹⁰ rows or more, so its numbers would run into the next month's. | `sale month 2026-08 has more than 9999999999 rows` |
| A sequence number or number is not whole, such as `1.5`. It would be rounded, and two numbers could share an ID. | `sequence_number for prefix 'pay' must be whole numbers, got 1.5` |
| `build_numbered_id`: a number below 1 or too large for the width. | `mer numbers must be from 1 to 99999, got 100000` |
| `build_batch_id`: a merchant ID that is not `mer_` and 5 digits. | `merchant_id must be mer_ and 5 digits, got 'm412'` |

## How it will be built

- **Sequence numbers:** Spark's `row_number()` over the order columns, plus the month's base. Sorting a whole month needs all its rows in one place, which is fine at about 500,000 rows. The duplicate check compares each row with the one before it in the same sort, so it adds no extra pass over the data.
- **Coded IDs:** the shuffle multiplies two numbers below 2⁵⁰, whose product doesn't fit in a 64-bit `bigint`. Spark runs in ANSI mode (as Databricks does), where an overflow stops the job, so the product is computed as a `DECIMAL(38,0)`, which holds it exactly. Spark's `conv` writes the result in base 32 (digits `0`–`9`, letters `A`–`V`); `translate` maps those to the 32 characters above, and `lpad` makes it 10 characters. B, per prefix, is taken from a SHA-256 hash of the prefix, so it is fixed in code and not chosen by hand.
- **Check digit:** Luhn over the 22 digits, written with Spark's array functions (`sequence` and `aggregate`), so it runs in Spark like the rest.
- **The IDs don't depend on the seed.** Two runs with different seeds give the same IDs to the same rows, and different values. See [Decisions made](#decisions-made).

**Not in this task:**

- Choosing the order columns of each entity: the business rule that creates its rows (task 15 for payments, and so on).
- The "unmatched acquirer reference" trap (SRC-T.2): task 23.
- Checking that every ID column of the generated history is unique: the acceptance tests, task 30.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.12 IDs | The prefixes, the code and number formats, the batch ID; different sequence numbers give different IDs, also across months | Every ID column unique in the generated history: task 30 |
| SRC-L.1 Acquirer reference | The 23 digits: format code, BIN, clearing date, sequence and check digit | The clearing date of each sale: task 16 |
| SRC-5.3 Acquirer reference | Unique per sale, also for sales of two months cleared on the same day | One per sale line, carried by the refund and adjustment lines: task 22 |
| SRC-C.4 Reproducibility | The same rows get the same sequence numbers in 1 and 8 partitions | Two full runs give identical files: task 30 |

## Tests

`tests/generator/core/test_identifiers.py`, with one class per tested class: `TestCodedPrefix`, `TestNumberedPrefix` and `TestIdFactory`.

| Test | Cases | Rules |
| --- | --- | --- |
| `TestCodedPrefix.test_values_match_spec_prefixes` | Every coded prefix, compared with the spec's list | SRC-C.12 |
| `TestNumberedPrefix.test_values_match_spec_prefixes_and_widths` | Every numbered prefix and its width, compared with the spec's list and examples | SRC-C.12 |
| `test_build_coded_id_has_prefix_and_ten_allowed_characters` | Every `CodedPrefix`, on 10,000 sequence numbers: `<prefix>_` then 10 characters from the 32 allowed | SRC-C.12 |
| `test_build_coded_id_different_numbers_give_different_ids` | 1,000,000 consecutive numbers of one month, plus the last numbers of one month and the first of the next: no two IDs equal | SRC-C.12 |
| `test_build_coded_id_matches_reference_values` | Three sequence numbers, compared with codes worked out in plain Python with the same formula | SRC-C.12 |
| `test_build_coded_id_same_number_differs_by_prefix` | Sequence numbers with `PAYMENT` and `AUTHORIZATION`: the codes differ | SRC-C.12 |
| `test_add_sequence_numbers_follow_month_and_order` | Rows of August 2026 in a known order: numbers 243,190,000,000,001, …002, …003 in that order | SRC-C.12 |
| `test_add_sequence_numbers_same_whatever_the_partitioning` | The same rows in 1 and 8 partitions get the same numbers | SRC-C.4 |
| `test_add_sequence_numbers_two_months_never_overlap` | August and September 2026: no number in common | SRC-C.12 |
| `test_add_sequence_numbers_duplicate_order_key_raises_error` | Two rows with the same order values: `SparkRuntimeException` naming the columns and the values | — |
| `test_add_sequence_numbers_too_many_rows_raises_error` | The row limit lowered to 3 for the test, on 3 rows: `SparkRuntimeException` naming the month | — |
| `test_add_sequence_numbers_invalid_order_columns_raises_error` | `[]` (`ValueError`); a column not in the table (`KeyError`); a table with `sequence_number` already (`ValueError`) | — |
| `test_build_numbered_id_pads_number_to_width` | `mer` 412 → `mer_00412`; `acm` 14 → `acm_014`; `ops` 7 → `ops_007` | SRC-C.12 |
| `test_build_numbered_id_out_of_range_raises_error` | `mer` 0 and 100,000; `acm` 1,000 | — |
| `test_build_batch_id_has_date_and_merchant_number` | 2026-08-15 and `mer_00412` → `bat_20260815_00412` | SRC-C.12 |
| `test_build_batch_id_invalid_merchant_id_raises_error` | `m412`, `mer_412` | — |
| `test_build_acquirer_reference_matches_spec_example` | Clearing date 2026-08-17 and sequence ending in `00001234567`: the spec's example, `24692166229000012345671` | SRC-L.1 |
| `test_build_acquirer_reference_has_valid_check_digit` | 10,000 references: 23 digits, and each passes a Luhn check written in plain Python | SRC-L.1 |
| `test_build_acquirer_reference_unique_across_months_same_day` | Row 1 of July and row 1 of August 2026, both cleared on Aug 1: different references | SRC-5.3 |
| `test_build_null_input_raises_error` | Each input of each builder (sequence number, number, batch date, merchant ID, clearing date), null: `SparkRuntimeException` naming the input | — |
| `test_build_sequence_number_out_of_range_raises_error` | `build_coded_id` with -1 and 2⁵⁰; `build_acquirer_reference` with 2⁵⁰ | — |
| `test_build_not_whole_number_raises_error` | `build_coded_id` with 1.5; `build_acquirer_reference` with 2.5; `build_numbered_id` with 412.5 | — |
| `test_build_numbered_id_whole_decimal_has_no_decimals` | `mer` with 412.0 → `mer_00412` | — |
| `test_build_invalid_prefix_raises_error` | `build_coded_id` with `"pay"` and with `NumberedPrefix.MERCHANT`; `build_numbered_id` with `"mer"` and with `CodedPrefix.PAYMENT` | — |

Each error test checks the exception type and that the message names the wrong value.

## Decisions made

1. **Shuffled base-32 codes**, as in the spec's examples, not plain numbers.
2. **Sequence numbers per month:** month number × 10¹⁰ plus the row number in the month, so each month runs and reruns on its own.
3. **Spec fixed:** the acquirer reference example is now `24692166229000012345671` (its Luhn check digit is `1`, not `8`) in SRC-L.1, SRC-5.1, SRC-6.1 and SRC-7.1; SRC-L.1 names the Luhn algorithm; SRC-C.12 states the code's 10 characters and their alphabet.
4. **IDs don't depend on the seed:** a row's ID depends only on its month and position.
5. **Check added during the code:** `build_coded_id` and `build_acquirer_reference` stop the job on a sequence number below 0 or from 2⁵⁰ up. The shuffle works modulo 2⁵⁰, so such a number would wrap around and could give the same code as another one, breaking SRC-C.12.
6. **Checks added after the code review:** a month with 10¹⁰ rows or more stops the job, since its numbers would run into the next month's. A sequence number or number that is not whole (`1.5`) stops the job instead of being rounded; a whole decimal (`412.0`) is used as the whole number. The numbered prefixes got their own test class, `TestNumberedPrefix`.
7. **Batch date in US Eastern, checked in task 16.** `build_batch_id` can't see whether it was given a date or a timestamp, and would read a UTC timestamp's date. Task 16, which works out each capture's batch date in US Eastern (SRC-G.3), tests it there.

## Result

- 52 pytest tests in `test_identifiers.py` pass locally and in CI (146 in the suite), with 100% line coverage of `identifiers.py`. They name SRC-C.12, SRC-L.1, SRC-5.3 and SRC-C.4; checking that every ID column of the generated history is unique is left to task 30.
- The codes and check digits equal plain-Python versions of the formulas, and a million sequence numbers of one month plus the next month's give no duplicate ID.
- The spec's acquirer reference example is corrected (`…671`), and SRC-L.1 and SRC-C.12 describe the check digit and the code alphabet.
- Ruff passes. No dbt changes, so CI only validated the bundle.
