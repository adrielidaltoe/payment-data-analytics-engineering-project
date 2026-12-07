# Task 11: Source generator base and factory

**Status:** done · **PR:** [#40](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/40) · [Plan](../plan.md)

## Why this task is needed

Tasks 8 to 10 built the three delivery parts, each on its own:

| Part | Task | What it does |
| --- | --- | --- |
| File writer | 8 | Writes one JSON Lines or CSV file per arrival hour, in `arrival_date=` folders |
| Arrival policy | 9 | Adds each row's `arrival_ts` from the source's schedule, makes some files late |
| Data quality traps | 10 | Add defects on purpose, such as an event sent twice |

Ten sources (tasks 14 to 28) will each use these parts in the same order: pick the source's columns from the generator's tables, add the arrival time, apply the traps, write the files. If each source wired that up itself, the order could differ between sources, and a mistake (traps run before the arrival time, a missing column, a file written twice) would have to be caught ten times.

This task builds that shared sequence once:

- **`SourceGenerator`** (`sources/base.py`): runs the four steps in a fixed order (Template Method), in two calls: `build_source_table` does steps 1 to 3 and `write_files` does step 4. Each source only says which columns it writes and how it picks them from the tables.
- **`SourceGeneratorFactory`** (`sources/factory.py`): given a source name, builds its generator with the right policy, traps and writer (Factory). The settings of each source (hourly files, 0.5% late, 0.1% duplicates, JSON) live there, in one place.

The real sources come in later tasks; here the tests run a small fake source through the steps.

## Worked example

A fake source `test_events` with three columns. The generator's `events` table holds:

| event_id | event_ts | amount | merchant_secret |
| --- | --- | --- | --- |
| evt_1 | 2026-08-31 22:10:00 | 10.00 | x |
| evt_2 | 2026-08-31 23:40:00 | 20.00 | y |
| evt_3 | 2026-09-01 08:15:00 | 30.00 | z |

The IDs (`evt_1`, …) already exist in the table: the business rules made them. The source's files carry three of the table's columns as they are, `event_id`, `event_ts` and `amount`, and leave out `merchant_secret`, a hidden fact.

The factory gives each source the delivery parts of its own schedule (SRC-F.1): settlement, for example, gets business-day files and the CSV writer. This fake source gets hourly files as its arrival policy (task 9), the duplicate trap (task 10) and the JSON Lines writer (task 8). The orchestrator (task 29) first asks it to build the rows of the whole history, once:

1. **Select columns:** `event_id, event_ts, amount`. The base checks every column is there with the declared type.
2. **Assign arrival:** evt_1 → 2026-08-31 23:05, evt_2 → 2026-09-01 00:05, evt_3 → 2026-09-01 09:05.
3. **Apply traps:** say evt_1 is resent 3 hours later; its copy arrives 2026-09-01 02:05.

Then it writes the files one arrival month at a time, from those rows:

4. **Write the August arrivals only:** one file, `arrival_date=2026-08-31/test_events_20260831T23.json`, with evt_1. The September call writes evt_2, evt_1's copy and evt_3, each in its September file.

Each file is written by exactly one month, so the writer never finds a file already there.

## What will be built

### `sources/base.py`: `SourceGenerator`

Each source is a subclass that gives:

| Member | What it says | Example (gateway authorizations, task 17) |
| --- | --- | --- |
| `source_name` | The inbox folder, also the name in salts and messages | `gateway_authorizations` |
| `file_prefix` | Start of each file name | `gateway_authorizations` (settlement: `settlement`) |
| `columns` | The columns written, in order, with their Spark types: the spec's Columns table | `authorization_id STRING, …, amount DECIMAL(18,2), …` |
| `order_columns` | Columns that sort the rows inside each file and identify each row of it (a tuple) | `("authorization_id",)` |
| `input_entities` | The generator tables it reads | `("payments",)` |
| `_select_source_table(generator_tables)` | Picks the rows and columns from those tables | `tables["payments"].select(...)` |

The factory passes in the delivery parts: `arrival_policy`, `traps` (a list, run in order, may be empty) and `writer`.

```python
generator = factory.create("gateway_authorizations")
source_table = generator.build_source_table(
    {"payments": payments}
)  # steps 1 to 3, a lazy DataFrame
written = generator.write_files(  # step 4, one arrival month
    source_table,
    output_folder=Path("/Volumes/.../source_history"),
    first_arrival_date=date(2026, 8, 1),
    last_arrival_date=date(2026, 8, 31),
)  # the paths of the files written, sorted
```

**`build_source_table(generator_tables) -> DataFrame`** does steps 1 to 3 on the whole history:

1. Checks `tables` has every entity of `input_entities`, then calls `_select_source_table(generator_tables)` and checks the result has every column of `columns` with its type. Extra columns are allowed (decision C1).
2. `arrival_policy.assign_arrival(...)`.
3. Each trap's `apply(...)`, in order. After each trap, checks the columns are the same as before it.

It then selects exactly `columns` plus `arrival_ts`, in that order, so extra columns are dropped. Nothing is computed yet: Spark runs the plan when the rows are written.

**`write_files(source_table, output_folder, first_arrival_date, last_arrival_date) -> list[Path]`** does step 4. The two dates are the period whose files this call writes, such as August 1 to 31. It checks the dates and that `source_table` has `columns` plus `arrival_ts` with their types (the table may come back from a table in task 29), keeps the rows whose `arrival_ts` falls on a UTC date in the period, and calls `writer.write(...)` into `<output_folder>/<source_name>/`, sorted by `order_columns`. It returns the writer's list of files.

How the source table is kept between the two calls is task 29's choice (decision B3): Spark runs the whole plan again on every write unless the table is cached or saved, so task 29 checks whether `cache()` works on Free Edition's serverless compute, and otherwise saves it to a staging table and reads one month at a time.

### `sources/factory.py`: `SourceGeneratorFactory`

```python
factory = SourceGeneratorFactory(scenario, calendar)
factory.get_source_names()  # ["gateway_authorizations", ...], sorted
factory.create("merchants")  # the Source 9 generator, wired
```

The factory holds a registry: a dict from source name to a builder function `(scenario, calendar) -> SourceGenerator`. Each builder creates the source's policy, traps and writer with the spec's settings. In this task the registry is **empty**: tasks 14 to 28 each add their source's builder. Tests pass their own registry with a fake source (the constructor takes an optional `builders` argument, defaulting to the real registry).

### Checks

Mistakes raise an error before Spark writes anything. The last column says whether the check already exists; I searched `src/` for each one.

| Mistake | Error | Existing check? |
| --- | --- | --- |
| `first_arrival_date` or `last_arrival_date` is not a `date` | `TypeError: first_arrival_date must be a date, got '2026-08-01' of type str` | Yes, inside `GenerationScenario._check_types` (start and end dates). Moved to `core/checks.py` as `check_date`, used by both. |
| `first_arrival_date` is after `last_arrival_date` | `ValueError: first_arrival_date 2026-09-01 is after last_arrival_date 2026-08-31` | Similar, inside `GenerationScenario._check_values`, but stricter: the scenario's dates can't be equal, while a one-day arrival period is fine. See decision E1. |
| `source_table` given to `write_files` lacks a column or `arrival_ts`, or has another type | Same errors as the two rows below | Yes: `check_column_type`. |
| `generator_tables` lacks an entity the source reads | `KeyError: test_events needs the tables ['events'], missing ['events']; got ['payments']` | No. Its message follows the style of `SeedReader`'s missing columns. |
| The selection lacks a column of `columns` | `KeyError: the table has no amount column; its columns are [...]` | Yes: `check_column_type`. |
| A selected column has another type, such as `amount` as a double | `TypeError: amount must be a decimal(18,2), got double` | Yes: `check_column_type`, extended to compare a full type (see Reuses). |
| A trap changes the columns' names or types | `ValueError: trap DuplicateResend changed the columns of test_events: ['event_id string', …] became [...]` | No. |
| A builder returns something other than a generator | `TypeError: the builder for 'merchants' returned NoneType, not a SourceGenerator` | No. |
| A builder's generator has another name than its registry key | `ValueError: the builder for 'gateway_captures' made a generator named 'gateway_voids'` | No. |
| `create` gets a name not in the registry | `KeyError: source 'gateway_auth' is not in the registry; its sources are [...]` | No; same message style as `read_run_settings` and `SeedReader` for a name not found. |

The policy, traps and writer keep their own checks (UTC session, nulls, a file already there).

## How it will be built

- `columns` is a `StructType`; the type check compares each field's full type (so `DECIMAL(18,2)`, not just "a decimal"). Nullability is not checked: Spark's null flags are often wrong after a `select`. Each source's tests check its nulls.
- The arrival-date filter runs in `write_files`, after `build_source_table` has added `arrival_ts` (step 2) and the traps' copies with their own `arrival_ts` (step 3). The filter keeps the rows where `F.to_date(arrival_ts)` is from `first_arrival_date` to `last_arrival_date`. The session is in UTC (checked by the policy), so this is the UTC arrival date, the same date as the `arrival_date=` folder.
- The base keeps no state between calls: `build_source_table` returns the source table and `write_files` takes it, so the orchestrator decides how it is kept (decision B3).

**Reuses:**

- `ArrivalPolicy.assign_arrival` (task 9), `DataQualityTrap.apply` (task 10), `FileWriter.write` (task 8), `ARRIVAL_COLUMN`.
- `core/checks.py`: `check_column_type` for the presence and type of each column, `check_lowercase_name` for `source_name` and `file_prefix`.
- `check_date(value, setting_name)` and `check_date_order(first_date, last_date, first_name, last_name)`, moved out of `GenerationScenario` into `core/checks.py` (decision E1); the scenario calls them.
- One change to `check_column_type`: today it takes a type class (`DecimalType`), which accepts any precision. It will also take a full type (`DecimalType(18, 2)`), compared exactly. Existing calls are unchanged; no second check is added.

**Not in this task:**

- Creating IDs: the business rules (tasks 12 to 28) make every ID with `IdFactory` (task 6) and store it in the generator's tables. Sources only copy those IDs into their files and never create one, so the same payment has the same `payment_id` in every source.
- The real sources and their builders: tasks 14, 17, 18, 21, 22, 26, 27, 28.
- Reading the `landing.generator_*` tables, keeping the source table between `build_source_table` and `write_files` (cache or staging table, decision B3), and which arrival periods to run (the warm-up's files go with the first one, SRC-C.2): task 29.

## Rules covered

The base enforces no business rule on its own; it makes the sources follow the delivery rules in the same order.

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-F.3 Folder layout | A copy moved into the next month by a trap is written by that month's `write_files`, in its arrival date's folder | Each source's tests |
| SRC-T.1 Duplicate events | Traps run after the arrival is set, so a copy lands in a later file, even across months | Tasks 17, 18, 21, 26 |
| SRC-C.4 Reproducibility | Two months' `write_files` on the same rows write each row once, with no file written twice | Task 30 |
| Columns rules (SRC-1.1, SRC-2.1, …) | The check that makes them hold | Each source's task |

## Tests

There is one table per test file, as each module has its own tests.

### `tests/generator/sources/test_base.py`

`TestSourceGenerator`. The fake source `FakeEventSource` (three columns, reads `events`, hourly files with no late files) is defined in the test file. Files are written to `tmp_path` and read back.

| Test | Cases | Rules |
| --- | --- | --- |
| `test_build_source_table_returns_declared_columns_and_arrival` | The worked example: `event_id, event_ts, amount, arrival_ts` in that order, no `merchant_secret`, the arrival times of step 2 | — |
| `test_build_source_table_keeps_declared_order` | The selection lists the columns in another order, with an extra column: the result follows `columns`, without the extra | — |
| `test_build_source_table_applies_traps_after_arrival_in_order` | Two recording traps: both see `arrival_ts`, the first runs before the second | — |
| `test_build_source_table_with_no_trap_keeps_every_row` | An empty trap list | — |
| `test_build_source_table_missing_input_table_raises_error` | `generator_tables` without `events` | — |
| `test_build_source_table_selected_table_missing_column_raises_error` | The selection lacks `amount` | — |
| `test_build_source_table_selected_table_wrong_type_raises_error` | `amount` as a double; as `DECIMAL(10,2)` | — |
| `test_build_source_table_trap_changing_columns_raises_error` | A trap that adds a column; one that casts `amount` to a double | — |
| `test_create_invalid_name_raises_error` | A `source_name` with capitals and a dash; a `file_prefix` with a space | — |
| `test_write_files_writes_period_by_arrival_hour` | The worked example's August call: one file, its rows and columns, no `arrival_ts` column in the file | SRC-F.3 |
| `test_write_files_writes_copy_crossing_month_in_next_month` | Duplicate trap with share 1: the August call doesn't write the copy arriving in September; the September call does, in its folder | SRC-F.3, SRC-T.1 |
| `test_write_files_consecutive_months_write_each_row_once` | August then September on the same rows: no error, every row in exactly one file | SRC-C.4 |
| `test_write_files_no_rows_in_period_writes_no_file` | A period with no arrival: returns `[]` | — |
| `test_write_files_invalid_period_raises_error` | First date after last; a string first date; a string last date | — |
| `test_write_files_source_table_missing_column_raises_error` | A source table without `arrival_ts`; one without `amount` | — |
| `test_write_files_source_table_wrong_type_raises_error` | `amount` as a double; `arrival_ts` as a string | — |

### `tests/generator/sources/test_factory.py`

`TestSourceGeneratorFactory`:

| Test | Cases |
| --- | --- |
| `test_create_known_source_returns_wired_generator` | The fake registry: the generator has its name, policy, traps and writer |
| `test_create_unknown_source_raises_error` | A name not in the registry |
| `test_create_builder_with_wrong_name_raises_error` | A builder whose generator has another name |
| `test_create_builder_returning_other_type_raises_error` | A builder returning `None` |
| `test_get_source_names_returns_sorted_names` | Two fake sources |
| `test_default_registry_is_empty` | The real registry, until task 14 |

### `tests/generator/core/test_checks.py` and `tests/generator/test_scenario.py`

- `TestCheckColumnType`: a full type passes when equal; another decimal precision raises `TypeError` naming both types.
- `TestCheckDate`: a date passes; a string, a `datetime` and `None` raise `TypeError`.
- `TestCheckDateOrder`: first before last and equal dates pass; first after last raises `ValueError` naming both.
- `test_scenario.py`: its date tests stay, with the messages of the shared checks (decision E1 says which change).

## Decisions made

1. **A1:** `build_source_table` takes `generator_tables`, a dict from entity name to DataFrame. The orchestrator builds it from the `landing.generator_*` tables (task 29); sources never read storage.
2. **D1:** sources are registered in an explicit dict in `sources/factory.py`, one builder per source. A config file was considered and rejected: the settings are spec rules, the same in every run, and a file would need its own reader and checks.
3. **B3:** the generator has two public methods: `build_source_table(generator_tables)` (steps 1 to 3) and `write_files(source_table, output_folder, first_arrival_date, last_arrival_date)` (step 4). Re-running steps 1 to 3 for each of the ~28 arrival months would process about 300M rows instead of 11M. A Spark DataFrame is a plan, so a loop over months on the same DataFrame recomputes it each time; task 29 checks whether `cache()` works on Free Edition's serverless compute, and otherwise saves the rows to a staging table and reads one month at a time.
4. **C1:** the selection must hold every declared column with its type and may carry extra columns for the arrival policy (such as merchants' `extract_date`). The base then selects exactly the declared columns plus `arrival_ts`, in declared order, so extras never reach a file.
5. **E1:** `check_date_order` in `core/checks.py` rejects only a first date after the last. The scenario uses it; equal scenario dates are still rejected by the whole-months checks, and its message changes to `… is after …`.
6. **During the code:** two small additions to the spec. `file_prefix` defaults to `source_name`, so only a source with another prefix (settlement) overrides it. The generator exposes its `arrival_policy`, `traps` and `writer` as read-only properties, which the factory test checks.
7. **After review of the code:** `build_rows` renamed `build_source_table` and its DataFrame parameter of `write_files` named `source_table`; `tables` named `generator_tables`. `build_source_table` calls three named private steps (`_check_input_tables`, `_check_column_types`, `_apply_traps`), all instance methods, no static method. `order_columns` is a tuple, like `input_entities`; `FileWriter.write` takes any `Sequence[str]` for it. No existing check verifies a whole declared schema, so `_check_column_types` loops over `check_column_type`. `_select_columns` renamed `_select_source_table`, and each variable is named for what it holds: `source_table`, `source_table_with_arrival_ts`, `source_table_with_traps`, `source_table_in_period`.
8. **Code review:** fixed findings 2 to 6 (tests for the constructor's name checks and for every `write_files` check, traps compared by column name and type, the factory checks a builder returns a `SourceGenerator`, a docstring typo). Finding 1 (full-type comparison also compares nested null flags) left as is: the writers take only string, decimal, timestamp, date, int and bigint, which have no nested null flags.

## Result

- 29 pytest tests in `tests/generator/sources/` pass locally and in CI (393 in the suite), with 100% line coverage of `sources/base.py`, `sources/factory.py` and `src/`. They name SRC-F.3, SRC-T.1 and SRC-C.4; the rule coverage command lists no unknown ID.
- A fake source runs through the four delivery steps: `build_source_table` (select, arrival, traps) once, then `write_files` for August and September. A copy resent across the month boundary is written by September's call, and every row lands in exactly one file.
- `core/checks.py` gained `check_date` and `check_date_order` (moved from the scenario), and `check_column_type` takes a full type such as `DecimalType(18, 2)`, with their tests. `FileWriter.write` takes any sequence of order columns.
- Ruff, ruff format (including the code in Markdown files) and mypy pass. No dbt changes, so CI only validated the bundle.
