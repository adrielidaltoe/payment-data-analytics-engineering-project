# Task 3: Settings and reference data

**Status:** done · **PR:** [#29](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/29) · [Plan](../plan.md)

## Why this task is needed

The scenario (task 4) receives every setting of a run and reads no files. Something has to read those values and hand them over. They live in two places:

- **The run settings** (history window, scale and seed) for the two runs we use: the full 24-month run and a short run for tests. They go in a config file, so changing a run means editing one file, not the code.
- **Corvella's policy values**, such as the 120-day dispute window and the $25 auto-accept limit. They are already in the `policy_thresholds` seed, which dbt uses too, so the generator and the reports always use the same values. The dispute window is not there yet: this task adds it.

This task builds the two readers. It creates no data and doesn't create the scenario.

## What will be built

**A config file, `config/generator_runs.toml`**, with one section per run:

```toml
[full_history]
start_date = 2024-11-01
end_date = 2026-10-31
scale = 0.01
seed = 42

[test_run]
start_date = 2026-09-01
end_date = 2026-10-31
scale = 0.001
seed = 42
```

TOML has real dates, so `start_date` is read as a `date`, not as text. Python reads TOML with its built-in `tomllib`, so no new tool is needed.

**`read_run_settings(config_path, run_name)`** in `src/corvella/generator/run_settings.py`. It returns the settings of one run as a dictionary, such as `{"start_date": date(2024, 11, 1), "end_date": ..., "scale": 0.01, "seed": 42}`. It raises `KeyError`, naming the run and the runs that exist, when the run is not in the file, and `KeyError` naming the entry when it is a single setting rather than a run section. It doesn't check the settings themselves: the scenario does that when it is created, and a missing or unknown setting already fails there with its name.

**A new seed row**, `dispute_window_days,120,2020-01-01,` in `dbt/seeds/policy_thresholds.csv`. `_seeds.yml` and the spec's seed table list it with the other five.

**`SeedReader`** in `src/corvella/generator/reference/seed_reader.py`. It is created with the seeds folder (`dbt/seeds/`). It reads and checks the seed once, when it is created, so a broken file stops the run at its start; lookups then read from memory, from the rows grouped by threshold name.

- **`get_threshold_value(name, on_date)`** → `Decimal`: the value of a `policy_thresholds` row valid on that date (from `valid_from`, up to but not including `valid_to`; an empty `valid_to` means it still applies).
- **`get_threshold_value_as_whole_number(name, on_date)`** → `int`: the same value as a whole number, for thresholds counted in days. The seed stores every value with four decimals (`120.0000`), so it needs converting.

When it is created, it raises:

- `KeyError`, naming the missing columns, when the seed file doesn't have the expected columns;
- `ValueError`, naming the file, the line, the column and the value, when a value is not a number or a date is not written as `YYYY-MM-DD`.

The lookups raise:

- `KeyError`, naming the threshold and the ones that exist, when the name is not in the seed;
- `ValueError`, naming the threshold and the date, when no row is valid on that date or more than one is;
- `ValueError`, naming the threshold and the value, when `get_threshold_value_as_whole_number` finds a value that is not whole (such as `120.5`).

How the entry point (task 29) will use the two readers to create a scenario:

```python
settings = read_run_settings(Path("config/generator_runs.toml"), "full_history")
seeds = SeedReader(Path("dbt/seeds"))
scenario = GenerationScenario(
    **settings,
    dispute_window_days=seeds.get_threshold_value_as_whole_number(
        "dispute_window_days", settings["start_date"]
    ),
)
```

**Not in this task:** reading `reason_codes` and `merchant_categories`. They are added to `SeedReader` by the tasks that use them (merchant population and disputed sales), when it's clear what shape those tasks need.

## How it will be built

Both readers are plain Python (`tomllib`, `csv`, `Decimal`), with no Spark. The files are tiny, so tests run in milliseconds.

The paths are passed in, never worked out inside the readers. Locally the entry point passes the repository's folders; on Databricks it passes where the bundle put them. Tests pass the real files, or small files written to a temporary folder for the error cases.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-R.1 Seeds shared with dbt | The generator reads the thresholds from the same seed file as dbt | Reason codes and merchant categories: the tasks that use them |
| SRC-C.1 History window | The full run's dates in the config file | Nothing arrives after `end_date`: tasks 9 and 30 |
| SRC-C.2 Warm-up | The 120-day dispute window in the seed | `payments_start`: task 4. Payments from that day: task 15 |
| SRC-C.3 Scale | The full run's scale in the config file | Volumes multiplied by it: tasks 12 and 15, checked in task 31 |
| SRC-C.4 Reproducibility | The full run's seed in the config file | Same seed gives identical files: tasks 5 and 30 |

## Tests

No Spark needed. Each error test checks the exception type and that the message names the wrong value.

`tests/generator/test_run_settings.py`, class `TestReadRunSettings`:

| Test | Cases | Rules |
| --- | --- | --- |
| `test_full_history_uses_spec_values` | the real config file: 2024-11-01, 2026-10-31, 0.01, 42 | SRC-C.1, SRC-C.3, SRC-C.4 |
| `test_test_run_is_two_months_at_smaller_scale` | the real config file: 2026-09-01 to 2026-10-31, scale below the full run's | — |
| `test_unknown_run_raises_error` | run `"nightly"` | — |
| `test_entry_not_a_run_section_raises_error` | a file with `note = "x"` outside any section, asking for run `"note"` | — |

`tests/generator/reference/test_seed_reader.py`, class `TestSeedReader`:

| Test | Cases | Rules |
| --- | --- | --- |
| `test_get_threshold_value_reads_real_seed` | the real seed: `auto_accept_limit` on 2024-11-01 is 25.00 | SRC-R.1 |
| `test_get_threshold_value_as_whole_number_dispute_window_is_120_days` | the real seed: `dispute_window_days` on 2024-11-01 is 120, as an `int` | SRC-R.1, SRC-C.2 |
| `test_get_threshold_value_uses_row_valid_on_date` | two rows for one threshold: a date in each range; the day `valid_to` falls on uses the newer row | — |
| `test_get_threshold_value_unknown_name_raises_error` | `"refund_limit"` | — |
| `test_get_threshold_value_no_row_valid_on_date_raises_error` | a date before the first `valid_from` | — |
| `test_get_threshold_value_overlapping_rows_raises_error` | two rows valid on the same date | — |
| `test_get_threshold_value_as_whole_number_not_whole_raises_error` | 120.5 | — |
| `test_create_missing_columns_raises_error` | a seed file without `valid_to` | — |
| `test_create_malformed_value_raises_error` | value `0.0075%`; empty value; `NaN`; `valid_from` written `2020/01/01` | — |

The new seed row is also covered by the existing dbt tests: `accepted_values` on `threshold_name` (updated to six names) and the unique name and date pair.

## Decisions made

- **2026-11-28, plain Python, no Spark.** The files are a few rows; the business rules can turn values into a DataFrame when they need one.
- **2026-11-28, only thresholds for now.** Reason codes and merchant categories are added to `SeedReader` by the tasks that use them (merchant population and disputed sales).
- **2026-11-28, config file in `config/generator_runs.toml`.** Settings sit apart from the code, like `dbt/seeds/`.
- **2026-11-28, the entry point creates the scenario** from the two readers (task 29), so `scenario.py` doesn't depend on any file reading. The test setup in task 30 does the same with `test_run`.
- **2026-11-28, the dispute window is looked up on the run's `start_date`.**
- **2026-11-28, clear errors for malformed input files.** Found in the code review: a value that isn't a number failed with `decimal.InvalidOperation: [<class 'decimal.ConversionSyntax'>]`, naming nothing, and a config entry that isn't a section failed with an unrelated `dict` error. Both now raise errors naming what is wrong.
- **2026-11-28, method names start with a verb.** `threshold` became `get_threshold_value` and `whole_number_threshold` became `get_threshold_value_as_whole_number`; `is_valid_on` takes `on_date`, not `day`.
- **2026-11-28, check every row, once, when the reader is created.** Filtering by name first would leave a broken row of another threshold unnoticed until a later lookup, or forever, while `dbt seed` would reject the same file. Reading on creation also stops a run with a broken file at its start, and lookups no longer re-read the file, which matters if a seed ever grows large.
- **2026-11-28, read the seed file, not the Unity Catalog table.** Reading `silver.policy_thresholds` would make the generator, which stands in for the source systems before bronze, depend on a table the pipeline builds after it: `dbt seed` would have to run first in every environment, and local tests would need Databricks. Both the generator and dbt read the same CSV in Git, as SRC-R.1 says, and the folder is passed in, so it can move without code changes.

## Result

- 21 pytest tests pass locally and in CI, with 100% line coverage of `run_settings.py` and `seed_reader.py`. Tests now name SRC-C.1 to SRC-C.4 and SRC-R.1.
- `dbt build` in CI, on `corvella_dev`: `PASS=22`. `policy_thresholds` loaded 6 rows, and its tests pass with `dispute_window_days` among the accepted names.
- Also in this PR: ruff's PEP 8 naming rules (`N`), and the naming convention in `CLAUDE.md`.
