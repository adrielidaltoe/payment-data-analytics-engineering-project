# Task 25b: Checkpoint the shared test tables

**Status:** done · **PR:** [#58](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/58) · [Plan](../plan.md)

## Why this task is needed

With task 25's tests, the full test suite stopped fitting in one pytest process: the 2 GB Spark driver ran out of memory now and then, each time in a different test. Task 25 split the run in two processes (decision F1) and planned this task to remove the cause. The plan first named smaller case step expressions as the fix; measuring before writing this spec showed that the cause is elsewhere.

**What was measured** (2026-12-22, temporary probes, the code unchanged):

1. **Smaller expressions barely change the memory.** One column really is bloated: `merchant_notified_ts` holds about 11 copies of its notified date, about 211,000 characters of operations. A probe that saved each intermediate value of `add_notified` as a temporary column cut the first round's own expressions from 345,000 to 119,000 characters, and the pre-arbitration's from 318,000 to 75,000. The heap after caching the pre-arbitrations went only from 935 to 872 MB.

2. **The memory stays tied to the cached tables.** Building the month's disputes from the cached month tables:

   | Step | Heap |
   | --- | --- |
   | Empty session | 45 MB |
   | Input tables cached (payment paths, refunds, alerts…) | 204 MB |
   | Disputes plan built | 274 MB |
   | Disputes counted once, not cached | 451 MB |
   | Disputes cached | 511 MB |
   | Disputes unpersisted | 506 MB |
   | `spark.catalog.clearCache()` (every cached table dropped) | 205 MB |

   One query over the cached inputs left about 170 MB of large arrays and about 1.3 million plan objects behind. Unpersisting the disputes freed nothing; only dropping every cached table did. The suite's month tables are cached for the whole run, so this memory piles up with every test that queries them.

3. **Checkpointed tables don't keep it.** The same steps with the month tables saved by `localCheckpoint()` instead of `cache()`:

   | | Cached tables (today) | Checkpointed tables |
   | --- | --- | --- |
   | After the disputes | 511–576 MB | 400 MB |
   | After 3 more dispute and first-round queries | — | 458 MB (+28) |
   | After the later rounds | 848–1,015 MB | 290 MB |

   A checkpointed table keeps its rows, but its plan becomes a reference to those rows, and it stays out of Spark's cache manager. Checkpointing the month's five input tables took 3 seconds.

So this task changes how the test fixtures save their shared tables, and then brings the suite back to one pytest process. It changes no generator code and generates the same data.

## What will be built

### `tests/generator/conftest.py` (changed): the `save_table` fixture

A session fixture that returns a function, like `make_table`:

```python
TableSaver = Callable[[DataFrame], DataFrame]
"""Computes a table once and returns it with its rows saved (`localCheckpoint`)."""


@pytest.fixture(scope="session")
def save_table() -> TableSaver:
    """Return a function that saves a table's rows for the tests that share it."""
```

- **Input:** a DataFrame. **Output:** a DataFrame with the same rows and columns, computed once, right away (`localCheckpoint(eager=True)`), whose plan no longer holds how it was built.
- Its docstring says why the tests use it rather than `cache()` (this task's measurements), and that it is for tests only: the generator's own code keeps saving or caching each step's table (task 25, decision E), since `localCheckpoint()` may not be supported on serverless compute.
- Nothing to free: when no fixture holds a saved table any more, Spark's cleaner removes its rows.

Usage, in a fixture:

```python
@pytest.fixture(scope="session")
def month_payments(
    month_calendar: BusinessCalendar,
    month_payment_date_counts: DataFrame,
    save_table: TableSaver,
) -> DataFrame:
    """Return the hand-made month's payments, saved."""
    payment_slots = ...
    return save_table(PaymentBuilder(...).build_payments(payment_slots, MONTH))
```

Each `x = ....cache(); yield x; x.unpersist()` fixture becomes `return save_table(...)`.

### Where `cache()` is replaced

| File | Tables |
| --- | --- |
| `tests/generator/conftest.py` | the 8 month tables: merchant day counts, payments, payment paths, refunds, alerts, all refunds, disputes, first rounds |
| `business_rules/test_later_rounds.py` | the 200,000 first rounds, their pre-arbitrations and arbitrations, the month's pre-arbitrations |
| `business_rules/test_dispute_rounds.py` | the disputes and rounds two report tests cache and never unpersist |
| `business_rules/test_merchant_drift.py`, `test_merchant_timeline.py`, `test_merchant_versions.py` | their module fixtures (plans, changes, versions) |
| `sources/test_gateway_authorizations.py`, `test_gateway_captures.py`, `test_gateway_voids.py`, `test_gateway_refunds.py`, `test_early_alerts.py`, `test_settlement_files.py`, `test_merchants.py` | each module's source table fixture |
| `sources/test_gateway_source.py`, `test_settlement_files.py` | a test's hand-made payments (`try`/`finally` with `unpersist` removed) |

After this task no test calls `cache()` or `unpersist()`, except the two that reproduce task 18's decision D (decision E1).

### Back to one pytest process (reverts task 25's decision F1)

| File | Change |
| --- | --- |
| `.github/workflows/ci.yml` | one `pytest` step again |
| `README.md` | Checks: `uv run pytest` again; the paragraph on the two runs removed |
| `docs/architecture/environments_and_cicd.md` | CI step 2 is `pytest` again |
| `pyproject.toml` | the comment on the report options no longer mentions the two runs (decision C) |

### Checks

The suite itself is the check: it must pass in one process with the 2 GB driver.

- **Done when:** the full suite (`uv run pytest`) passes in one process twice in a row locally, and once in CI.
- **Measured and recorded in the Result:** the suite's time in one process, against today's two runs (10 + 13 minutes locally); and the heap at the end of `test_later_rounds.py`, against today's 808 to 867 MB.
- If one process still runs out of memory, the task stops and reports, with options (keep the two runs; checkpoint more tables).

## Rules covered

None: no spec rule covers how the tests save their tables. The rule coverage command must still print the same untested rules as after task 25 (all for later tasks) and no unknown IDs.

## Tests

### `tests/generator/test_conftest.py` (new)

`TestSaveTable`:

| Test | Checks |
| --- | --- |
| `test_save_table_keeps_rows` | the saved table has the same rows and columns as the table given |
| `test_save_table_not_in_cache` | the saved table is not in Spark's cache (`storageLevel` is not cached), and its plan doesn't hold the original's operations |

### Changed test files

The files in "Where `cache()` is replaced": only their fixtures change, not what the tests check. Every test passes as before (838 after task 25, plus the 2 new ones).

## Reuses

- The `make_table` pattern (a session fixture returning a function, with its `TableMaker` type) for `save_table` and `TableSaver`.
- Task 25's heap histogram probe, kept outside the project, for the Result's measurements.

## Decisions to make

**A. How the shared test tables stop holding memory.**

- **A1:** keep caching them, but make the month tables module-scoped and call `spark.catalog.clearCache()` after each test file. That frees the memory, but the 15 files that read month tables would each rebuild them (50 to 70 seconds each): about 12 to 17 more minutes per run.
- **A2:** save them with `localCheckpoint()` through a `save_table` fixture, still built once per run (this spec). Measured: no pile-up, 3 seconds to save. Downsides: it's a second way to save a table, beside the generator's caching, and a test that calls `cache()` again would bring the problem back (decision B).

Recommended: A2.

**B. How a new test is kept from calling `cache()` again.**

- **B1:** the `save_table` docstring and the conftest's module docstring say why; reviews check it.
- **B2:** B1, plus a test that searches `tests/` for `.cache()` and fails if it finds one.

Recommended: B1. A search test checks text rather than behavior, and a slow or failing suite would show the problem anyway.

**C. The coverage report setting.** Task 25 moved "show the missing lines" from `--cov-report=term-missing` to `show_missing = true` in `[tool.coverage.report]`, so that the first of the two runs could turn the report off.

- **C1:** keep `show_missing`, and update the comment. It works with one run as well, and it's one less change.
- **C2:** go back to `--cov-report=term-missing` in pytest's options.

Recommended: C1.

**D. Smaller case step expressions**, the plan's first idea for this task.

- **D1:** leave them out of this task. They stay an option, noted in the plan, if planning time on Databricks or task 25's caching between stages (decision E) becomes a problem.
- **D2:** do them here too.

Recommended: D1: measured, they don't change the memory, and they would change task 24's and 25's step code.

## Spec changes (with the code, if approved)

None: the source data spec doesn't describe the tests' fixtures.

## Decisions made

Approved 2026-12-22:

- **A2:** the shared test tables are saved with `localCheckpoint()` through a `save_table` fixture, built once per run.
- **B1:** the `save_table` docstring and the conftest's module docstring say why tests don't call `cache()`; reviews check it.
- **C1:** `show_missing` stays in `[tool.coverage.report]`; the comment is updated.
- **D1:** smaller case step expressions stay out of this task, as an option noted in the plan.

## Found while coding

**E. Two tests need a cached input.** `test_gateway_source.py` (payments with no event) and `test_settlement_files.py` (`test_build_source_table_unsettled_rows_cached_together_kept_out`) cache their hand-made payments on purpose, in one batch: they reproduce task 18's decision D, where Spark merges the source's filter with the arrival policy's only over a cached input, as the real payment paths are. With `save_table`, the input would no longer be cached, and the tests might stop reproducing the case they guard. Their tables have three rows each, and they unpersist them in `finally`.

The options are to keep both tests as they are, an exception to "no test calls `cache()`", written in the `save_table` docstring (recommended); or to switch them to `save_table` too, which keeps the rule without exceptions but may make them pass without checking anything.

Approved 2026-12-22:

- **E1:** both tests keep `cache()`, named as the exception in the `save_table` docstring and in "Where `cache()` is replaced".

## Measurements

The full suite in one pytest process, with the 2 GB driver, 2026-12-22:

| | Before (task 25) | After |
| --- | --- | --- |
| How it runs | two processes (decision F1); one failed now and then with out-of-memory | one process |
| Runs | — | 2 in a row, both passed: 840 tests, and 841 with the heap probe |
| Time | 10 + 13 minutes | 12 minutes each |
| Heap after `test_later_rounds.py` | 808 to 867 MB | 298 MB |
| Line coverage | 99% (2 lines not covered) | 99% (2 lines not covered) |

The heap was taken with the class histogram probe, in a temporary test file run right after `test_later_rounds.py` and deleted after.

## Code review

`/code-review` on the branch's diff (the new files included), 2026-12-22: no important findings.

## Result

- **Code (tests only):** the `save_table` session fixture in `tests/generator/conftest.py` saves a table with `localCheckpoint()` (decision A2). The conftest's 8 month tables and the module fixtures of 11 test files use it instead of `cache()` and `unpersist()`; two report tests in `test_dispute_rounds.py` no longer leak cached tables. Two tests keep `cache()` on purpose (decision E1). `tests/generator/test_conftest.py` tests the fixture.
- **Tooling:** one pytest process again in CI, the README's Checks and `environments_and_cicd.md`; `pyproject.toml` keeps `show_missing` (decision C1). **Plan:** task 25b renamed and ticked; smaller case step expressions stay an option for later (decision D1).
- **Tests:** 840 pass in CI in one process, in 6 minutes (12 minutes in the two runs of task 25), with 99% line coverage (two lines not covered); lint and unit tests, bundle validate and dbt build. Locally, two runs in a row passed in 12 minutes each, and the heap after `test_later_rounds.py` fell from 808–867 MB to 298 MB (see Measurements). ruff, mypy and sqlfluff are clean; the rule coverage command prints the same untested rules as after task 25, all for later tasks, and no unknown IDs.
- **`/code-review`:** no important findings.
- **Not yet:** smaller case step expressions, only if planning time on Databricks or task 25's caching between stages becomes a problem.
