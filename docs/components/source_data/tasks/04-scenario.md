# Task 4: Scenario

**Status:** done · **PR:** [#30](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/30) · [Plan](../plan.md)

## Why this task is needed

Before it creates any data, the generator needs a few settings:

- **Which period to generate:** 2024-11-01 to 2026-10-31.
- **How much data:** 1% of Corvella's real volume (`scale = 0.01`).
- **Which seed for the random values:** `42`. The same seed always gives the same data.
- **How long a dispute can open after the sale:** 120 days, from Corvella's policy.

Almost every later task needs some of these. Instead of each task taking its own copies and checking them, this task puts them in one object that is checked once, when it is created. The entry point (task 29) creates it and passes it to the parts that need it.

The scenario reads no files. The values above come from outside it: the run settings from a config file and the dispute window from the `policy_thresholds` seed (both read in [task 3](03-settings-and-reference-data.md)).

It also works out two values the rest of the generator depends on:

- **The day payments start:** one dispute window (120 days) before the window. Without this warm-up, the first months would have too few disputes.
- **The list of months** the generator works through, one at a time.

This task creates no data.

## What will be built

One file, `src/corvella/generator/scenario.py`, plus `src/corvella/generator/__init__.py` with the package docstring.

**`GenerationScenario`**: the settings of one run. It can't be changed after it's created.

| Setting | Type | Full run | Rule |
| --- | --- | --- | --- |
| `start_date` | `date` | 2024-11-01 | SRC-C.1 |
| `end_date` | `date` | 2026-10-31 | SRC-C.1 |
| `scale` | `float` | 0.01 | SRC-C.3 |
| `seed` | `int` | 42 | SRC-C.4 |
| `dispute_window_days` | `int` | 120 | SRC-C.2 |

Every setting must be passed in: there are no defaults, so each value lives in one place (the config file or the seed).

Creating it first checks the type of each setting, and raises `TypeError`, naming the setting, the expected type and the value received, when:

- `start_date` or `end_date` is not a date (a date with a time is rejected too);
- `scale` is not a number (`True` and `False` are rejected);
- `seed` or `dispute_window_days` is not a whole number.

Then it raises `ValueError`, naming the wrong values, when:

- `start_date` is not before `end_date`;
- `start_date` is not the 1st of a month, or `end_date` is not the last day of a month (the generator works month by month);
- `scale` is not above 0 and at most 1 (0 generates nothing; above 1 is more than Corvella's whole volume);
- `seed` is negative;
- `dispute_window_days` is not above 0.

It also gives:

- **`payments_start`** → `date`: `start_date` minus `dispute_window_days`. 2024-07-04 for the full run (SRC-C.2).
- **`sale_months()`** → `list[SaleMonth]`: the months from `payments_start` to `end_date`. The first is 2024-07-04 to 2024-07-31; the others are whole calendar months. 28 months for the full run.

**`SaleMonth`**: one month to generate, with `first_day` and `last_day`. It can't be changed either.

How later tasks use it:

```python
scenario = GenerationScenario(
    start_date=date(2024, 11, 1),
    end_date=date(2026, 10, 31),
    scale=0.01,
    seed=42,
    dispute_window_days=120,
)
scenario.payments_start  # date(2024, 7, 4)
for month in scenario.sale_months():  # 28 months
    ...
GenerationScenario(..., scale=5)  # ValueError: scale must be above 0 and at most 1, got 5
```

**Not in this task:**

- Reading the settings from the config file and the dispute window from the seed: task 3.
- Creating the scenario from those values: the entry point, task 29.
- Where files and tables are written (catalog, paths): the entry point, task 29.

## How it will be built

`GenerationScenario` and `SaleMonth` are frozen dataclasses: Python writes the constructor from the list of fields, and `frozen=True` makes any change after creation raise an error. The checks go in `__post_init__`, which Python runs right after the constructor.

This gives two advantages:

- **Settings are passed in, not read from a shared place.** The entry point (task 29) creates one scenario and passes it to each class that needs it, usually in the constructor: `PaymentRules(scenario, ...)`. Each class shows in its signature what it depends on, and tests can pass a scenario of their own.
- **Validation happens in one place.** The checks run once, when the scenario is created, so a scenario with wrong settings can't exist. Since it can't be changed afterwards, it can't become wrong later either. A class that receives a scenario can trust it without checking again.

The config file and the seed are read once, outside the scenario, and the values are passed to `GenerationScenario`. If the settings later also come from job parameters, only that reading step changes.

## Rules covered

The rule coverage command counts a rule as tested once any test names it. This table shows which part of each rule is still open after this task.

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.1 History window | The sale months end at `end_date` | The 2024-11-01 to 2026-10-31 values in the config file: task 3. Nothing arrives after `end_date`: tasks 9 and 30 |
| SRC-C.2 Warm-up | `payments_start` and the first sale month | The 120 days in the seed: task 3. Payments generated from that day: task 15 |
| SRC-C.3 Scale | Not tested here; only its range is checked | The 0.01 value in the config file: task 3. Volumes multiplied by it: tasks 12 and 15, checked in task 31 |
| SRC-C.4 Reproducibility | Not tested here; only its type and sign are checked | The 42 value in the config file: task 3. Same seed gives identical files: tasks 5 and 30 |

## Tests

`tests/generator/test_scenario.py`, all in `TestGenerationScenario`. No Spark needed. Each test creates a scenario from the full run's settings and changes only the value it checks. Each error test checks the exception type (`TypeError` or `ValueError`) and that the message names the wrong value.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_payments_start_is_dispute_window_before_window` | full run → 2024-07-04; another start date; a 30-day window | SRC-C.2 |
| `test_create_start_not_before_end_raises_error` | start after end; start equal to end | — |
| `test_create_window_not_whole_months_raises_error` | start on the 2nd; end on the 30th of a 31-day month | — |
| `test_create_scale_out_of_range_raises_error` | 0, -0.01, 1.5 | — |
| `test_create_negative_seed_raises_error` | -1 | — |
| `test_create_dispute_window_not_positive_raises_error` | 0, -1 | — |
| `test_create_wrong_type_raises_error` | seed 1.5; seed "42"; scale `True`; start_date with a time; dispute window 120.0 | — |
| `test_change_after_creation_raises_error` | assigning `seed` | — |
| `test_sale_months_start_at_payments_start` | first month is 2024-07-04 to 2024-07-31 | SRC-C.2 |
| `test_sale_months_end_at_end_date` | last month is 2026-10-01 to 2026-10-31; 28 months; no gaps or overlaps | SRC-C.1 |

## Decisions made

- **2026-11-26, no builder.** Four settings and a fixed 120-day warm-up don't need a builder: an object that checks itself when created does the same with less code. The plan's code layout, pattern table and task 3 line were updated.
- **2026-11-26, whole months only.** The window must start on the 1st and end on the last day of a month, to keep month-by-month generation simple.
- **2026-11-26, `seed >= 0`.** Keeps seeds simple to read in logs.
- **2026-11-26, no `ScenarioPresets` class.** A class only grouped two functions and made the intent harder to see. The two ready-made scenarios first became constants, then moved to a config file (see below).
- **2026-11-26, type checks.** Found in the code review: Python doesn't check a dataclass's types, so `seed=1.5` and `scale=True` were accepted, and `seed="42"` failed with an unclear message. Each setting's type is now checked first and raises `TypeError`.
- **2026-11-28, dispute window from the seed, not the code.** The 120 days was a hardcoded constant. It becomes the setting `dispute_window_days`, whose value is a new row in the `policy_thresholds` seed, so the generator and dbt share it.
- **2026-11-28, no defaults; settings in a config file.** Keeping defaults in the dataclass and a config file would put the same values in two places. `GenerationScenario` has no defaults, and the full run and the test run are defined in a config file. The constants `FULL_HISTORY` and `TEST_RUN` were removed.
- **2026-11-28, new order.** Reading the settings and the seeds (old task 7) becomes task 3, so it is settled where every value comes from before the scenario is finished; this task becomes task 4.
- **2026-11-28, helper names start with a verb.** `_last_day_of_month` became `_get_last_day_of_month` and `_wrong_type_message` became `_build_wrong_type_message`; the date parameter is `date_in_month`, not `day`. This follows the naming convention in CLAUDE.md.
- **2026-11-28, `python-dateutil` for month arithmetic.** `_get_last_day_of_month` uses `relativedelta(day=31)`. `python-dateutil` became a declared runtime dependency (it was only installed through other packages), with a range rather than a pin because Databricks serverless already provides it. It will also serve later date arithmetic, such as adding months.

## Result

- 20 pytest tests in `test_scenario.py` pass locally and in CI (41 in the suite), with 100% line coverage of `scenario.py`. They name SRC-C.1 and SRC-C.2; SRC-C.3 and SRC-C.4 are named by task 3's tests of the config file.
- Ruff passes, including the PEP 8 naming rules. No dbt changes, so CI only validated the bundle.
- `python-dateutil` is now a declared runtime dependency.
