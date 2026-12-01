# Task 7: Business calendar

**Status:** done · **PR:** [#35](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/35) · [Plan](../plan.md)

## Why this task is needed

All timestamps are stored in UTC, but the business runs on US Eastern time (SRC-C.5): batches close at 23:00 Eastern, analysts work from 8:00 to 20:00 Eastern, and the ledger closes each Eastern day. Business days are Monday to Friday, with no bank holidays (SRC-C.6). Many business rules need these:

| Rule | What it needs |
| --- | --- |
| SRC-G.3 Batches (task 16) | The Eastern day of a capture, and the UTC time of 23:00 Eastern on that day |
| SRC-5.2 Settlement date (task 16) | The next business day after the batch, or the one after: Friday's, Saturday's and Sunday's batches settle on Monday |
| SRC-5.6 Adjustments (task 22) | 1 to 10 business days after the sale's settlement |
| SRC-6.5 Notices (task 23) | A notice only arrives on a business day |
| SRC-8.4 to SRC-8.8 Case actions (task 27) | 0 to 10 business days after an event, at a time between 8:00 and 20:00 Eastern (SRC-8.10) |
| SRC-10.1 Balances (task 28) | The ledger day: the Eastern day of each money movement |

Converting between UTC and Eastern is where mistakes hide. Eastern is 5 hours behind UTC in winter and 4 hours behind in summer (daylight saving time), and the change happens on a Sunday in March and a Sunday in November. Analysts start at 8:00 Eastern, which is 13:00 UTC in winter but 12:00 UTC in summer. Writing the conversion once, in one class with tests on the days of the change, keeps every rule right.

## What will be built

**`BusinessCalendar`** in `src/corvella/generator/core/calendar.py`. Like the classes of tasks 5 and 6, its methods return column expressions, computed by Spark for every row ("All objects work on whole DataFrames" in the plan).

It is created with the Spark session, to check one setting (see [Decisions made](#decisions-made)):

```python
calendar = BusinessCalendar(spark)
```

| Method | Takes | Returns | Example |
| --- | --- | --- | --- |
| `get_eastern_date(timestamp)` | A UTC timestamp | The US Eastern date of that moment. This is the ledger day and the day a capture is made on | `2026-03-09 03:30 UTC` → `2026-03-08` (23:30 Eastern the evening before) |
| `build_utc_timestamp(eastern_date, seconds_after_midnight)` | A date and an Eastern time of day in seconds (0 to 86,399) | The UTC timestamp of that Eastern time on that date | `2026-03-06` (winter), 23:00 → `2026-03-07 04:00 UTC`; `2026-03-09` (summer), 23:00 → `2026-03-10 03:00 UTC` |
| `is_business_day(on_date)` | A date | `true` from Monday to Friday | `2026-08-15` (Saturday) → `false` |
| `roll_to_business_day(on_date)` | A date | The date itself if it is a business day, otherwise the next Monday | Saturday `2026-08-15` → Monday `2026-08-17` |
| `add_business_days(on_date, day_count)` | A date and a count, 0 or more (a number or a column) | The `day_count`-th business day after the date. 0 gives `roll_to_business_day` | Friday, Saturday or Sunday + 1 → Monday; Friday + 5 → the next Friday |
| `place_in_working_hours(on_date, day_share)` | A business day and a share of the working day, from 0 up to, but not including, 1 (a `draw_uniform` from task 5) | The UTC timestamp at 8:00 Eastern plus that share of the 12 working hours, to the second | `2026-08-17`, 0.25 → 11:00 Eastern → `2026-08-17 15:00 UTC` |
| `is_in_working_hours(timestamp)` | A UTC timestamp | `true` if it falls on a business day between 8:00 and 20:00 Eastern | Used by the acceptance tests (task 30) to check SRC-8.10 |

Example, a case action 0 to 3 business days after the case opened (SRC-8.4), at a time within working hours:

```python
notified_on = calendar.add_business_days(
    calendar.get_eastern_date(F.col("opened_ts")),
    random_values.draw_integer("dispute_id", "notify_delay", low=0, high=3),
)
cases = cases.withColumn(
    "notified_ts",
    calendar.place_in_working_hours(
        notified_on, random_values.draw_uniform("dispute_id", "notify_time")
    ),
)
```

### What "n business days after" means

Counting starts on the day after the given date and counts only Monday to Friday. A weekend date counts like the Friday before it, so all three of Friday, Saturday and Sunday + 1 give Monday. That is the settlement rule of SRC-5.2: "Monday's file therefore holds Friday's, Saturday's and Sunday's batches."

| Date | + 0 | + 1 | + 2 | + 5 |
| --- | --- | --- | --- | --- |
| Thu 2026-08-13 | Thu 08-13 | Fri 08-14 | Mon 08-17 | Thu 08-20 |
| Fri 2026-08-14 | Fri 08-14 | Mon 08-17 | Tue 08-18 | Fri 08-21 |
| Sat 2026-08-15 | Mon 08-17 | Mon 08-17 | Tue 08-18 | Fri 08-21 |
| Sun 2026-08-16 | Mon 08-17 | Mon 08-17 | Tue 08-18 | Fri 08-21 |

+ 0 means "the same day, or the next business day if it is a weekend", which is what a delay of "0 to 3 business days" needs: a case opened on a Saturday is handled on Monday at the earliest.

### Errors

Mistakes in how a method is called raise an error at the call:

| Mistake | Error |
| --- | --- |
| The Spark session's time zone is not UTC (when the calendar is created). | `ValueError: the Spark session time zone must be UTC, got 'America/Sao_Paulo'` |
| `add_business_days`: a `day_count` number below 0. | `ValueError: day_count must be 0 or more, got -1` |
| `add_business_days`: a `day_count` that is neither a whole number nor a column. | `TypeError: day_count must be a whole number or a column, got 1.5` |
| `build_utc_timestamp`: a `seconds_after_midnight` number outside 0 to 86,399. | `ValueError: seconds_after_midnight must be from 0 to 86399, got 86400` |
| `build_utc_timestamp`: a `seconds_after_midnight` that is neither a whole number nor a column. | `TypeError: seconds_after_midnight must be a whole number or a column, got '23:00'` |

When the value comes from a column, the mistake can only be seen when Spark reads the rows. Spark then stops the job with a `SparkRuntimeException` naming the problem:

| Mistake | Message |
| --- | --- |
| A null input. | `on_date is null in add_business_days` (and likewise for the other inputs and methods) |
| `add_business_days`: a `day_count` below 0. | `day_count must be 0 or more, got -1` |
| `add_business_days`, `build_utc_timestamp`: a column of decimal values, such as `1.7` days. | `day_count must be whole numbers, got 1.7` |
| `build_utc_timestamp`: seconds outside 0 to 86,399. | `seconds_after_midnight must be from 0 to 86399, got 86400` |
| `place_in_working_hours`: a share outside 0 to 1. | `day_share must be from 0 up to 1, got 1.0` |
| `place_in_working_hours`: a date that is not a business day. | `place_in_working_hours needs a business day, got 2026-08-15` |

## How it will be built

- **Time zone conversions** use Spark's `from_utc_timestamp` and `to_utc_timestamp` with the zone `America/New_York`. Spark knows the daylight saving rules of each year, so the code never adds 4 or 5 hours by hand.
- **Business days** are worked out from the day of the week with plain arithmetic: whole weeks (5 business days = 7 days), then the remaining days, plus 2 when they cross a weekend. No loop and no table of dates. A prototype gave the same result as a plain-Python day-by-day count for every start day of a week and every count from 0 to 22.
- **Times in the daylight saving change.** On the Sunday in March, Eastern clocks jump from 2:00 to 3:00, so 2:30 doesn't exist; on the Sunday in November, 1:00 to 2:00 happens twice. Spark moves a missing time forward and takes the first of a repeated one. No rule uses those hours (working hours start at 8:00, batches close at 23:00), so the calendar doesn't check them; the docstring of `build_utc_timestamp` says so.
- **Tests build timestamps from UTC-aware Python datetimes** (`datetime(..., tzinfo=UTC)`). PySpark reads a datetime without a time zone in the computer's local time zone, so a test written with naive datetimes would pass or fail depending on where it runs. The prototype showed this: on this machine, naive datetimes came out 3 hours off.

**Not in this task:**

- When a batch closes and which captures it holds (before or after 23:00): task 16, using `get_eastern_date` and `build_utc_timestamp`.
- The arrival times of the files (hourly, business-day and network batches): task 9.
- Bank holidays: ignored by the spec (SRC-C.6).

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.5 Time zone | Eastern dates and times converted to and from UTC, including both daylight saving changes | Timestamps written as ISO 8601 with `Z`: task 8 |
| SRC-C.6 Business days | Monday to Friday, no holidays; counting business days | Used by each rule that counts them |
| SRC-8.10 Working hours | `place_in_working_hours` and `is_in_working_hours`: 8:00 to 20:00 Eastern on business days | The case actions placed in working hours: task 27 |
| SRC-5.2 Settlement date | Friday, Saturday and Sunday + 1 business day give Monday | The 80/20 split and the settlement date of each batch: task 16 |

## Tests

`tests/generator/core/test_calendar.py`, class `TestBusinessCalendar`. The daylight saving dates of 2026 are March 8 and November 1.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_create_session_time_zone_not_utc_raises_error` | A session set to `America/Sao_Paulo` (set back to UTC after the test) | — |
| `test_get_eastern_date_follows_daylight_saving` | 23:30 Eastern the evening before each change and the evening after, and the edges of Eastern midnight: 04:59/05:00 UTC in winter, 03:59/04:00 UTC in summer | SRC-C.5 |
| `test_build_utc_timestamp_follows_daylight_saving` | 8:00 and 23:00 Eastern on the Friday and Monday around each change, and on the Sundays of the change | SRC-C.5 |
| `test_build_utc_timestamp_round_trips_with_get_eastern_date` | Every day of 2026 at 23:00 Eastern: the Eastern date of the result is the date given | SRC-C.5 |
| `test_is_business_day_monday_to_friday` | One week, Monday to Sunday | SRC-C.6 |
| `test_roll_to_business_day_moves_weekend_to_monday` | Friday stays; Saturday and Sunday give Monday | SRC-C.6 |
| `test_add_business_days_matches_day_by_day_count` | Every start day over three weeks, counts 0 to 22, compared with a plain-Python day-by-day count | SRC-C.6 |
| `test_add_business_days_weekend_batches_settle_monday` | Friday, Saturday and Sunday + 1 give the same Monday | SRC-5.2 |
| `test_place_in_working_hours_spans_eight_to_twenty_eastern` | Shares 0, 0.25, 0.5 and just below 1, on a winter and a summer Monday: 8:00, 11:00, 14:00 and 19:59:59 Eastern | SRC-8.10 |
| `test_is_in_working_hours_only_eight_to_twenty_eastern_on_business_days` | 7:59:59, 8:00, 19:59:59 and 20:00 Eastern on a business day, in winter and summer; 12:00 on a Saturday | SRC-8.10 |
| `test_add_business_days_invalid_count_raises_error` | Number -1 (`ValueError`); 1.5, `True` and `"1"` (`TypeError`) | — |
| `test_add_business_days_negative_count_column_raises_error` | A column holding -1 (`SparkRuntimeException`) | — |
| `test_build_utc_timestamp_invalid_seconds_raises_error` | Numbers -1 and 86,400 (`ValueError`); `"23:00"` (`TypeError`) | — |
| `test_build_utc_timestamp_out_of_range_column_raises_error` | A column holding 86,400 (`SparkRuntimeException`) | — |
| `test_place_in_working_hours_invalid_input_raises_error` | Share -0.1 and 1.0; a Saturday | — |
| `test_decimal_column_raises_error` | `day_count` 1.7; `seconds_after_midnight` 3600.5 | — |
| `test_null_input_raises_error` | Each input of each method, null | — |

Each error test checks the exception type and that the message names the wrong value.

## Decisions made

1. **A weekend date counts like the Friday before it:** Saturday + 1 business day is Monday, and + 0 rolls to the next business day, as SRC-5.2 needs.
2. **The calendar checks that the Spark session runs in UTC:** `BusinessCalendar(spark)` raises `ValueError` otherwise.
3. **`is_in_working_hours` is built here,** next to `place_in_working_hours`, so working hours are defined in one place.
4. **Changes after the code review:** a column of decimal values for `day_count` or `seconds_after_midnight` stops the job instead of being cut to a whole number. The docstring says the UTC check runs only when the calendar is created. Test helpers and one test were renamed to follow the naming rules. Left as they are: a huge `day_count` (Spark's ANSI mode already stops on the overflow) and other names for UTC such as `GMT` (Databricks uses `Etc/UTC`).

## Result

- 59 pytest tests in `test_calendar.py` pass locally and in CI (205 in the suite), with 100% line coverage of `calendar.py`. They name SRC-C.5, SRC-C.6, SRC-8.10 and SRC-5.2.
- Both daylight saving changes of 2026 are tested, and `add_business_days` equals a day-by-day count in plain Python for every start day over three weeks and every count from 0 to 22.
- Ruff passes. No dbt changes, so CI only validated the bundle.
