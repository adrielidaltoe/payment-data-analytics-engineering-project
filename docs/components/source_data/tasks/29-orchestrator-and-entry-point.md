# Task 29: Orchestrator and entry point

**Status:** done · [Plan](../plan.md) · [PR #62](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/62)

## Why this task is needed

Every business rule and every source exists, but only the tests call them, each on a few hand-made rows or the conftest's single month. Nothing yet runs them in order over a whole history, saves what each step builds, or writes the files into `source_history`. Without that:

- the generator can't produce the data the pipeline is built on (ADR-002: generate once, then replay);
- the reports each step writes for the job log are never seen on real volumes;
- task 30 (acceptance tests) has no generated history to check, and task 31 (the job) nothing to run.

Earlier tasks left several jobs here: creating the scenario from the config and the seed (tasks 3, 4), saving each entity as a `landing.generator_<entity>` table (tasks 12 to 25), joining the alert refunds into the refunds table (tasks 20, 21), saving the pre-arbitrations before building the arbitrations (task 25, decision E1), keeping each source's file-ready table between building it and writing its files (task 11, decision B3), and logging every report.

The plan's [Generating month by month](../plan.md#tasks) sets the order: merchants once, then the business rules one **sale month** at a time, then the balances once, then each source's files one **arrival month** at a time.

## The rules, from the spec

This task adds no rule of its own: it runs the rules of the other tasks. It touches:

- **SRC-C.1 to SRC-C.4:** the run's window, warm-up, scale and seed come from `config/generator_runs.toml` and the `dispute_window_days` threshold of the policy seed (task 3). Reproducibility (SRC-C.4) holds if the run only wires steps that are already reproducible.
- **SRC-C.2:** the warm-up's files are written like the others; the replay releases them with its first batch.
- **SRC-F.3:** each file goes to `source_history/<source>/arrival_date=<date>/`, as the writers already do.

## What a run does

```
1. merchants (once)           merchants → plans → drift plans → changes → versions
2. each sale month            payment volume → payments with their paths → ordinary refunds
                              → alerts → alert refunds → disputes → first rounds
                              → pre-arbitrations → arbitrations
3. balances (once)            the ledger, from every month's tables
4. each source                build its file-ready table → save it → write its files,
                              one arrival month at a time
```

There are two kinds of run (decision F):

- **Full run:** clears what an earlier run left, then does the four stages.
- **Partial run** (`--sale-months <first> <last>`): rebuilds only those sale months in stage 2, on the saved merchant tables, then does stages 3 and 4 again in full. It is for finishing a run that failed or reached the Free Edition quota, without repeating the finished months.

A sale month can be rebuilt alone because it needs only the merchant tables, never another month. Balances and files can't: a balance adds up every month, and one sale month's disputes arrive in files up to months later.

Every step's table is saved, then read back before the next step uses it (decision B), and its report goes to the job log.

### The tables it saves

**Business tables** hold what happened in Corvella Pay's world. Each step has its own table, so rebuilding a step replaces only its own rows (decision C):

| Table | Built by | Saved |
| --- | --- | --- |
| `generator_merchants` | `MerchantPopulation` | once |
| `generator_drift_plans` | `MerchantDrift.build_drift_plans` | once |
| `generator_merchant_versions` | `MerchantVersionBuilder` (changes after the drifts) | once |
| `generator_payments` | `PaymentBuilder` + `build_payment_paths` | each sale month |
| `generator_ordinary_refunds` | `RefundBuilder.build_refunds` | each sale month |
| `generator_alerts` | `AlertBuilder.build_alerts` | each sale month |
| `generator_alert_refunds` | `AlertBuilder.build_alert_refunds` | each sale month |
| `generator_disputes` | `DisputeBuilder` | each sale month |
| `generator_first_rounds` | `build_first_rounds` | each sale month |
| `generator_pre_arbitrations` | `PreArbitrationBuilder` | each sale month |
| `generator_arbitrations` | `ArbitrationBuilder` | each sale month |
| `generator_merchant_balances` | `BalanceBuilder` | once |

The builders and sources still receive one `refunds` table and one `dispute_rounds` table, as today. The run joins them when it reads:

| Input | Tables joined |
| --- | --- |
| `refunds` | `ordinary_refunds` + `alert_refunds` |
| `dispute_rounds` | `first_rounds` + `pre_arbitrations` + `arbitrations` |

The merchant plans and changes are passed between the merchant steps and not saved: no source or later step reads them.

**File-ready tables** hold the rows of one source's files, just before they are written: only that source's columns, plus the arrival time (`arrival_ts`) and the data quality traps. There is one for each of the ten sources, named `generator_file_ready_<source_name>` (decision D). They are what `SourceGenerator.build_source_table` returns; the code keeps that name.

**`generator_finished_months`** is the run's own record of the sale months it finished, one row per month (decision I).

## What will be built

### `table_store.py` (new): `TableStore` and two stores (decision A)

An abstract `TableStore` that saves, reads and clears the run's tables. It is the only class that knows their names, their place and the `sale_month` column; it holds no business rule.

- `save(entity, table)`: replace the whole table (the tables saved once and the file-ready tables).
- `save_month(entity, table, sale_month)`: replace one sale month's rows and keep the other months'. Saving a month twice gives the same table as saving it once. The rows are marked with a hidden `sale_month` column, the first day of the calendar month (decision C).
- `read(entity) -> DataFrame`: the whole table, without the `sale_month` column.
- `read_month(entity, sale_month) -> DataFrame`: one sale month's rows, without the `sale_month` column. A month saved with no rows (a small run may have no arbitration) gives an empty table with its columns.
- `drop(entity)`: drop one table, if it was saved.
- `clear()`: drop every table of the store. Only a full run calls it (decision F).

Two implementations:

- **`UnityCatalogTableStore(spark, catalog)`:** Delta tables named `<catalog>.landing.generator_<entity>` (`saveAsTable`). The tables saved by month are partitioned by `sale_month`, and `save_month` overwrites one partition with Delta's `replaceWhere`. Used on Databricks.
- **`FolderTableStore(spark, folder)`:** Parquet folders `<folder>/generator_<entity>/`, with one folder per month for the tables saved by month; `save_month` overwrites that folder. Used for local runs and tests, where there is no Unity Catalog or Delta.

Usage:

```python
table_store.save_month("payments", payments, march)
march_payments = table_store.read_month("payments", march)
```

Checks: an entity name that is not lowercase letters, digits and `_` (ValueError, with `check_lowercase_name`); a `sale_month` that is not a `SaleMonth` (TypeError); reading a table or a month that was never saved (KeyError naming it); a table to save by month that already has a `sale_month` column (ValueError); a local folder whose path has a character Spark reads as a search pattern, such as `[` (ValueError).

### `orchestrator.py` (new): `GenerationRun`

`GenerationRun(scenario, calendar, seed_reader, table_store, source_history_folder, logger)`. Its public methods follow the four stages, so a run can be followed in the log and each stage tested:

- `run()`: the full run. Deletes the record of finished months first, then clears the store and the run's source folders (decision F), then calls the four stages in order.
- `run_sale_months(sale_months)`: the partial run. Checks that at least one month is kept, and that every month kept is finished, with this run's settings and seeds (decision I), builds the given months, then clears the source folders and does stages 3 and 4.
- `build_merchant_tables()`: stage 1; saves merchants, drift plans and versions; logs the changes, drift plans and versions reports.
- `build_sale_month_tables(sale_month)`: stage 2 for one month; saves each step's table with `save_month` and reads it back before the next step; marks the month unfinished before the first step and finished after the last; logs the payment, path, refund, alert, dispute and round reports.
- `build_balance_table()`: stage 3; saves the balances; logs the balances report.
- `write_source_files(source_name)`: stage 4 for one source; builds its file-ready table from the tables its `input_entities` name, saves it (decision D), writes its files one arrival month at a time from the first month payments start to `end_date`'s month, and logs its report.

It builds every business rule with the run's scenario and calendar, and the seed values each needs: `reason_codes`, `auto_accept_limit`, `watch_line`, `network_merchant_limit`, `dispute_fee` (valid on `start_date`, as the builders' examples read them). The sources come from `SourceGeneratorFactory`.

Checks: `source_history_folder` must be an existing folder (ValueError naming it); the session must be in UTC (`check_utc_session`); a partial run needs every other month finished with the same settings (ValueError naming the months).

### `reference/seed_reader.py` (changed): the seeds' fingerprint

`SeedReader.get_digest()` returns the SHA-256 of the three seed files together. It is saved with each finished month (decision I).

### `sources/base.py` and the seven source modules (changed): one report signature (decision E)

`SourceGenerator` gets an abstract `summarize_source_table(source_table, generator_tables) -> CountReport`, so the run calls every source's report the same way. Each source reads its own inputs from `generator_tables` by the names in `input_entities`. Same reports, same lines; the source tests change only their calls.

### `__main__.py` (new): the entry point

`python -m corvella.generator --run <name> (--catalog <catalog> | --local-folder <folder>) [--sale-months <first> <last>]`:

1. reads the run's settings (`read_run_settings`) and the seeds (`SeedReader`, from `dbt/seeds/`), and creates the scenario with the `dispute_window_days` valid on `start_date`;
2. gets the Spark session and sets it to UTC;
3. with `--catalog`: the `UnityCatalogTableStore` and `/Volumes/<catalog>/landing/source_history`; with `--local-folder`: a `FolderTableStore` in `<folder>/tables` and files in `<folder>/source_history` (decision H);
4. runs `GenerationRun.run()`, or `run_sale_months()` with the months from `<first>` to `<last>`, both included, when `--sale-months` is given; the reports are logged at INFO.

The functions it is built from (`parse_arguments`, `build_scenario`, `build_table_store`, `select_sale_months`) are tested on their own. Errors: an unknown run (KeyError from `read_run_settings`), both or neither of `--catalog` and `--local-folder` (argparse's error), a catalog name that is not lowercase (ValueError), a month not written as `YYYY-MM` (argparse's error), a month outside the run or a first month after the last (ValueError).

Usage:

```bash
# local, the short test run (2 months at 0.1%, plus its warm-up)
uv run python -m corvella.generator --run test_run --local-folder /tmp/corvella_run
# Databricks, in task 31's job
python -m corvella.generator --run full_history --catalog corvella_dev
# rebuild one sale month, then the balances and files
python -m corvella.generator --run full_history --catalog corvella_dev --sale-months 2026-03 2026-03
```

### Checks

| Check | How |
| --- | --- |
| Entity or catalog name not lowercase | ValueError naming it |
| A table or month read before it was saved | KeyError naming it |
| Partial run with another month unfinished, or built with other settings or seeds | ValueError naming the months |
| Partial run of every sale month (nothing kept) | ValueError: do a full run |
| Table saved by month that already has a `sale_month` column | ValueError |
| Local folder with `[`, `]`, `{`, `}`, `*`, `?` or `\` in its path | ValueError naming the characters |
| `--sale-months` outside the run, or first after last | ValueError naming them |
| `source_history_folder` missing | ValueError naming it |
| Session not in UTC | ValueError (`check_utc_session`) |
| Unknown run, wrong arguments | KeyError, argparse error |
| Each step's own checks | the reports, as each task built them: a lost row or a broken rule stops the run |

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.1 to SRC-C.3 | The scenario built from the config and the seed | — |
| SRC-C.2 | Warm-up files written from the first month payments start | — |
| SRC-C.4 | A rebuilt sale month gives the same rows and files | Task 30: two full runs write the same files |
| SRC-F.3 | Every source's folder under `source_history` | Task 30 checks every file |

## Tests

### `tests/generator/test_table_store.py` (new)

| Test | Rules | Checks |
| --- | --- | --- |
| `TestFolderTableStore.test_save_then_read_same_rows` | — | the rows and columns come back |
| `test_save_month_read_month_one_month_only` | — | two months saved; each read back alone, without `sale_month` |
| `test_save_month_twice_replaces_only_that_month` | — | the second save replaces that month's rows; the other month is unchanged |
| `test_save_month_no_rows_reads_empty_table` | — | an empty month reads back empty, with its columns |
| `test_read_whole_table_every_month` | — | `read` gives both months, without `sale_month` |
| `test_save_replaces_table` | — | a second save replaces the first |
| `test_clear_drops_every_table` | — | nothing to read after `clear` |
| `test_read_unknown_table_raises_error` | — | KeyError naming it |
| `test_read_month_not_saved_raises_error` | — | KeyError naming the table and the month |
| `test_save_invalid_entity_raises_error` | — | ValueError naming it |
| `test_save_month_not_sale_month_raises_error` | — | TypeError |
| `test_save_month_reserved_column_raises_error` | — | ValueError for a table that already has `sale_month` |
| `test_drop_one_table_keeps_the_others` | — | only that table goes; dropping one never saved does nothing |
| `test_init_folder_with_pattern_character_raises_error` | — | ValueError |
| `TestUnityCatalogTableStore.test_table_name_in_landing_schema` | — | `corvella_dev.landing.generator_payments` |
| `test_init_invalid_catalog_raises_error` | — | ValueError naming it |

`UnityCatalogTableStore`'s writes need Unity Catalog, so they run for the first time in task 31's job. That task must also check there that saving a month twice doesn't duplicate its rows.

### `tests/generator/test_orchestrator.py` (new)

On a tiny scenario (one month, about 25 merchants, a short dispute window), with a `FolderTableStore` and `source_history` in `tmp_path` (decision G):

| Test | Rules | Checks |
| --- | --- | --- |
| `test_run_writes_every_table_and_source` | SRC-F.3, SRC-C.2 | every table saved with rows; a folder with files for each of the ten sources, warm-up arrival dates included |
| `test_run_writes_every_file_ready_row` | SRC-F.3 | each source's files hold as many rows as its file-ready table |
| `test_run_logs_every_report` | — | each step's report title in the log |
| `test_run_sale_months_after_full_run_same_tables_and_files` | SRC-C.4 | rebuilding the last sale month leaves the same rows in every table and byte-identical files, and doesn't touch a file that isn't a source's |
| `test_run_sale_months_other_month_unfinished_raises_error` | — | ValueError naming the month |
| `test_run_sale_months_other_settings_raises_error` | — | months built with another seed: ValueError naming them |
| `test_run_sale_months_other_seeds_raises_error` | — | months built before a seed file changed: ValueError naming them |
| `test_run_sale_months_every_month_raises_error` | — | ValueError |
| `test_run_sale_months_after_interrupted_clear_raises_error` | — | a full run stopped while clearing leaves no month finished: KeyError |
| `test_init_missing_source_history_folder_raises_error` | — | ValueError naming it |

`tests/generator/reference/test_seed_reader.py` gains `test_get_digest_edited_file_changes_digest`: an edit to any of the three files changes the digest.

### `tests/generator/test_main.py` (new)

| Test | Rules | Checks |
| --- | --- | --- |
| `test_build_scenario_test_run_from_config_and_seed` | SRC-C.1, SRC-C.2 | the test run's window, scale and seed, and the seed's 120-day dispute window |
| `test_parse_arguments_catalog_or_folder` | — | each of the two forms |
| `test_parse_arguments_both_or_neither_raises_error` | — | argparse's error (SystemExit) |
| `test_parse_arguments_invalid_month_raises_error` | — | argparse's error (SystemExit) |
| `test_select_sale_months_first_to_last` | — | the run's months between the two, both included; every month without the argument |
| `test_select_sale_months_outside_run_raises_error` | — | ValueError naming the month |
| `test_select_sale_months_first_after_last_raises_error` | — | ValueError naming both |
| `test_build_table_store_by_argument` | — | the Unity Catalog store and the volume path for `--catalog`; the folder store and folders for `--local-folder` |
| `test_build_table_store_invalid_catalog_raises_error` | — | ValueError naming it |

### Changed test files

- The source test files: `summarize_source_table` called with `generator_tables` (decision E). Same expected lines.

### Manual run

The plan's "done when": the test run (`test_run`) end to end locally with `--local-folder`, its run time and every report recorded in this file's Result. Then the same run with `--sale-months` for one month, to record how long a partial run takes.

## Reuses

- Every builder, `build_payment_paths`, `summarize_payment_paths`, `SourceGeneratorFactory`, `SourceGenerator.build_source_table` and `write_files`.
- `read_run_settings`, `SeedReader`, `GenerationScenario` and its `sale_months`, `BusinessCalendar`.
- `check_lowercase_name`, `check_utc_session`, `CountReport.write_to_log`.
- The conftest's month chain as the model of stage 2's wiring.

## Decisions (approved by the user as recommended)

**A. Where the run keeps its tables.** On Databricks they are Delta tables in the catalog's `landing` schema. Local Spark has neither Unity Catalog nor Delta (adding `delta-spark` would add a tool).

- **A1:** an abstract `TableStore` with two stores: Unity Catalog tables on Databricks, Parquet folders locally. Strategy, with two real variations.
- **A2:** Unity Catalog only; local runs and tests use Spark's built-in catalog (`spark_catalog`) with Parquet, through the same table names. One class, but the tests' warehouse folder must be set when the session starts (a conftest change), and local table names differ from Databricks'.

Recommended: A1.

**B. How each step's table is kept for the next step.** Spark recomputes a whole plan each time a table is read, and plans built on plans grow until the driver runs out of memory (tasks 25 and 26). Serverless compute supports neither `cache()` nor, as far as I know, `localCheckpoint()`.

- **B1:** save every step's table, then read it back: the plan starts again from the saved rows.
- **B2:** save only the entities, and cache the steps in between where the compute allows it.

Recommended: B1. It works the same locally and on serverless, and each saved table can be inspected after a run.

**C. How a sale month's rows are saved and read back.** The next step reads only its month, and a month must be safe to rebuild.

**Decided by the user: C1, replacing a month instead of appending to it.** The first version of this spec appended rows, so building a month twice would have duplicated them.

- **C1:** a hidden `sale_month` column marks each row's month. `save_month` replaces that month's rows, and `read_month` filters on the column and drops it, so no builder or source sees it. Refunds and rounds are built in several steps, and a later step would replace an earlier one's rows, so each step has its own table.
- **C2:** a temporary table per entity, overwritten each month, then appended to the whole table: each month's rows are written twice, and rebuilding a month still duplicates them.

**D. Keeping a source's file-ready table between building it and writing its files** (task 11, decision B3).

- **D1:** save it as `generator_file_ready_<source_name>`, then write its files one arrival month at a time from the saved rows: each write reads a month instead of rebuilding the source.
- **D2:** save it, then write every arrival month in one call: fewer, larger Spark jobs.

Recommended: D1, as the plan says. Smaller jobs fit Free Edition, and a failure names the month.

**E. The sources' report signatures.** Each `summarize_source_table` takes the source table and its own inputs (`versions`, or `payments` and `refunds`, …), so the run would need a different call per source.

- **E1:** one abstract signature in `SourceGenerator`, `summarize_source_table(source_table, generator_tables)`; each source reads its inputs by the names in `input_entities`. The run loops over the sources; the source tests change their calls.
- **E2:** keep the signatures; the run passes the tables in the order of `input_entities`, which matches every signature today. No test changes, but mypy can't check the call, and a reordered signature would break silently.

Recommended: E1.

**F. A run when tables or files are already there.** The writers refuse to overwrite a file.

**Decided by the user: a full run starts over, and a partial run rebuilds only the sale months asked for.**

- **Full run:** clears the store and each of the ten source folders in `source_history`, then regenerates everything (ADR-002: generate once, from scratch). This also removes what a run with another window or scale left.
- **Partial run:** keeps the tables, replaces the given months, and clears only the ten source folders before writing the files again.

Both clear only the generator's own tables and source folders, never `inbox` or `_checkpoints`. After a change to the code or the settings, use a full run: a partial run would mix old and new months. The check of decision I catches changed settings and seeds, but not changed code.

**G. How the whole run is tested.**

- **G1:** an end-to-end pytest on a tiny scenario (one month, a short dispute window, a small scale) that runs in CI, plus the manual test run recorded in the Result. A few minutes more in CI.
- **G2:** the manual test run only. CI stays as fast, but nothing tests the wiring.

Recommended: G1. If the tiny run takes more than about 4 minutes in CI, I'll stop and report it before going on.

It did: the tiny run took 5 min 42 s on the development machine. **Decided by the user: G1a, a separate CI job.**

- The tests that do the whole run have the marker `end_to_end`. A plain `pytest` leaves them out; `pytest -m end_to_end` runs only them.
- A new job in `ci.yml`, `Generator end-to-end tests`, runs them at the same time as the unit tests, so a pull request doesn't wait for one after the other.
- They do one full run and one partial run. A test that does a second full run moves to task 30, whose reproducibility check needs it anyway. A script did that comparison once for this task: identical files (5,133).

**H. The entry point's arguments.**

- **H1:** `--run` names the config section; `--catalog` (Databricks) or `--local-folder` (local) says where tables and files go. The optional `--sale-months <first> <last>`, **decided by the user**, makes a partial run.
- **H2:** `--run` only; the catalog comes from an environment variable, and a local run is detected when there is no Databricks runtime.

Recommended: H1. Explicit and easy to test; task 31's job passes `--catalog` from the bundle's target variable.

**I. How a partial run knows the other months are complete** (new). If a run stops in the middle of month 9, that month has payments but no disputes. Without a check, a partial run on month 10 would build balances and files with month 9 incomplete, and no error.

- **I1:** the run records each finished month in `generator_finished_months`, with the settings it was built with (window, scale, seed, dispute window, and the seeds' fingerprint, added after the code review). The month's row is removed before its first step and written after its last. A partial run stops if another month has no row, or has other settings.
- **I2:** no check; whoever starts the partial run makes sure the other months are complete.

Recommended: I1. It costs one small table, and never continues with data known to be incomplete.

**J. Spark's driver memory** (new, proposed by the user). Tasks 21 and 25 kept the driver at 2 GB, thinking the development machine had 4 GB. It has 8 GB (7.3 usable). **Decided by the user: 3 GB, once tested,** for the test session and local runs; Databricks isn't affected. Tested on 2026-12-30, one Spark at a time:

| Run | Time | Most memory Java used | Least memory left free |
| --- | --- | --- | --- |
| End-to-end tests | 9 min 43 s | 3.5 GB | 0.5 GB |
| Unit tests | 15 min 25 s | 3.3 GB | 0.8 GB |
| `test_run`, full | 10 min 38 s (11 min 20 s with 2 GB) | 3.5 GB | 1.3 GB |
| `test_run`, October 2026 only | 6 min 36 s | 2.2 GB | 2.6 GB |

No run had a memory error. Two Spark processes at once don't fit.

## Added while coding (approved by the user)

- A partial run must keep at least one sale month: otherwise nothing shows which settings the merchants were built with.
- `save_month` refuses a table that already has a `sale_month` column, which it would overwrite.

Smaller additions, with no decision needed:

- `UnityCatalogTableStore` records each saved month as a table property: a month with no rows has no partition, so its rows can't tell it was saved.
- `build_scenario` raises KeyError for a missing setting and TypeError for a `start_date` that isn't a date.

## Spec changes

None.

## Code review

`/code-review` on the branch's diff (2026-12-30): three findings, all approved to fix.

- **An interrupted full run could fool a partial run.** `clear()` drops the tables one by one, so the record of finished months could outlive tables already dropped, and a partial run would write incomplete balances and files with no error. Fixed: `run()` drops the record before anything else.
- **A partial run didn't notice changed seeds.** Only the scenario's settings were compared, so a changed auto-accept limit or reason code would apply to the rebuilt months only. Fixed: `SeedReader.get_digest()` is saved with each finished month and compared too. Any edit to the seed files then needs a full run.
- **A local folder with `[`, `]`, `{` or `}` in its path failed with a confusing error,** as Spark reads them as a search pattern. Fixed: `FolderTableStore` refuses such a folder, and also `*`, `?` and `\`.

## Result

- **Code:**
  - `GenerationRun` in `orchestrator.py`: full and partial runs, and the record of finished months with their settings and seeds.
  - `TableStore` in `table_store.py`, with a Unity Catalog store and a local folder store.
  - `python -m corvella.generator` in `__main__.py`.
  - One `summarize_source_table` signature for every source; `SeedReader.get_digest()`.
- **Spec:** no change. **Plan:** `table_store.py` and the partial run added; task 29 ticked; the second full run moved to task 30.
- **`test_run`, locally** (September and October 2026 at 0.1%, plus the warm-up; before the code review fixes): the full run took 10 min 38 s and wrote all ten sources, with every report's counts in range. Rebuilding only October 2026 took 6 min 36 s.

  | Source | Files |
  | --- | --- |
  | case_actions | 557 |
  | dispute_notifications | 229 |
  | early_alerts | 120 |
  | gateway_authorizations | 4,266 |
  | gateway_captures | 4,309 |
  | gateway_refunds | 1,698 |
  | gateway_voids | 543 |
  | merchant_balances | 60 |
  | merchants | 38 |
  | settlement_files | 125 |

- **Tests in CI:** 982 unit tests pass in 10 min 5 s (97% line coverage) and 4 end-to-end tests in 6 min 26 s, in parallel jobs; bundle validate and dbt build pass. ruff, mypy and sqlfluff are clean. Rule coverage lists only SRC-6.3, tested later by the silver dbt models, and no unknown IDs.
- **CI:** the new job `Generator end-to-end tests` is a required check of `main` since 2026-12-30.
- **`/code-review`:** three findings, all fixed (see Code review).
- **Not yet:** a second full run compared with the first, and checks on the generated files (task 30); `UnityCatalogTableStore`'s reads and writes, which need Unity Catalog, and the full run (task 31).
