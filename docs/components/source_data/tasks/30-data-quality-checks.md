# Task 30: Data quality checks

**Status:** done · [Plan](../plan.md) · [PR #63](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/63)

## Why this task is needed

Every business rule and source has its own tests, each on a few hand-made rows or on one sale month. They show that each part works alone. None of them opens the files a whole run wrote and asks whether they fit together:

- does every refund belong to a payment that really settled?
- does every dispute lead to a sale, except the few that shouldn't?
- is every ID unique across all months and files?

A mistake in how the parts are joined would pass every test today, and would only show up later as strange numbers in the dbt models.

This task reads the finished files, as the pipeline will, and checks them against the [spec's data quality checks](../spec.md#data-quality-checks). It also does a second full run, to prove that the same settings give the same files.

## What is proved here, and what in task 31

This task builds the checks and proves they work. It **can't** prove that the full history is right: a check only says something about the files it reads, and the full history (24 months at 1%, plus the warm-up) is first generated in task 31. So the same checks run twice:

| | Task 30 | Task 31 |
| --- | --- | --- |
| Data | the tiny run in CI, and `test_run` once by hand | the full history, on Databricks |
| What it proves | the checks catch every kind of defect; the code has no such defect on a small history; a later code change that adds one is caught in CI | the history the pipeline is built on breaks no rule |
| If a rule is broken | the pull request fails | the job fails, and the history must not be used |

**Unique IDs are the clearest example.** By design, two rows can't get the same ID:

- each row's sequence number combines its sale month and its position in that month, so two months never share a number;
- the number is turned into a code by a formula that gives every number a different code;
- the job stops if two rows of a month can't be told apart, or a number is too large for the code.

That is an argument about the design, tested in task 6 on small tables. The check in task 31 is what confirms it on all of the full history's 11 million rows or so.

| Check on the generated history | Task 30 (small histories) | Task 31 (full history) |
| --- | --- | --- |
| IDs unique, references resolve (SRC-C.12) | yes | yes |
| Card data and amounts (SRC-C.7, SRC-C.8) | yes | yes |
| Risk engine blocks (SRC-1.3) | yes | yes |
| Payment paths (SRC-G.1, SRC-G.3, SRC-2.2, SRC-3.4, SRC-3.5, SRC-4.2, SRC-4.4) | yes | yes |
| Folders and window (SRC-F.3, SRC-C.1) | yes | yes |
| Two runs write identical files (SRC-C.4) | yes | no: it would mean generating the full history twice |
| Metric targets (SRC-B.1 to SRC-B.4) | no: a small history has too few disputes | yes |
| Volumes (SRC-V.1) | no: they are 24-month totals at 1% scale | yes |

Some earlier task files say SRC-V.1 is checked in task 30 "on the whole window". That check goes to task 31, with the whole window.

## What was measured before writing this spec

A throwaway script ran most of these checks on two histories already generated locally in task 29:

| | Tiny scenario (3 sale months, 0.05%) | `test_run` (6 sale months, 0.1%) |
| --- | --- | --- |
| Time of a full run | about 6 min | about 11 min |
| Authorizations | 22,759 | 89,032 |
| Resent duplicates | 38 | 154 |
| Voids after capture | 41 | 197 |
| Payments with two refunds | 12 | 56 |
| Disputes | 57 | 278 |
| Pre-arbitrations | 0 | 3 |
| Disputes that match no sale | 0 | 1 (0.3% expected, SRC-T.2) |
| Broken rules found | none | none |

So the checks are expected to pass on these two histories. They say nothing yet about the full one.

## What will be built

### `data_quality_checks.py` (new, in `src/corvella/generator/`; decision A)

**`SourceFiles(spark, source_history_folder, layouts)`** reads the files a run wrote. It knows nothing about how the rows were built. `layouts` says what each source's files must look like (name prefix, format and columns); `get_source_layouts(scenario, calendar)` takes it from the source generators.

- `read(source_name) -> DataFrame`: every row of a source, with each column as the text written in the file, plus the file's name and its `arrival_date` folder. Reading text lets the checks see `10.5` or `10.500`, which a conversion to DECIMAL would hide.
- `read_events(source_name) -> DataFrame`: the same rows with resent duplicates removed (SRC-T.1).
- `read_lines(source_name) -> DataFrame`: the lines unparsed, for what parsing hides, such as an amount without quotes.
- `list_files(source_name) -> list[Path]`: every file on disk, including those Spark skips.

Checks: `source_history_folder` is not a folder (ValueError); a source with no files (ValueError naming it); a file whose columns are not the source's (ValueError naming the files).

**`DataQualityChecker(source_files, scenario)`** holds the checks. Each method below looks for rows that **break** a rule and returns them as a table with two columns: `check_name` and `record_id`. An empty table means the rule holds.

| Method | Finds | Rules |
| --- | --- | --- |
| `find_repeated_ids` | an ID or row key used twice, unless it is an allowed resend: same content, in another file, from a gateway source or the dispute notifications | SRC-C.12, SRC-T.1 |
| `find_malformed_ids` | an ID that doesn't have its prefix and code or number | SRC-C.12 |
| `find_malformed_times` | a time that is empty, not written as the spec says, or not in the calendar | SRC-C.5 |
| `find_unresolved_references` | a row pointing to a record that isn't in the files (list below) | SRC-C.12 |
| `find_exposed_card_numbers` | a `card_bin` that isn't 6 digits, a `card_last4` that isn't 4, or a run of 13 to 19 digits in any column | SRC-C.8 |
| `find_malformed_amounts` | an amount, fee or balance not written with exactly two decimals, or written as a number in JSON | SRC-C.7 |
| `find_wrong_response_codes` | a risk engine block with a response or approval code, or not declined; a risk score of 0.85 or more not blocked, or a lower one blocked; any other authorization without a response code | SRC-1.3 |
| `find_broken_payment_paths` | a payment that follows none of the allowed paths (list below) | SRC-G.1, SRC-G.3, SRC-2.2, SRC-3.4, SRC-3.5, SRC-4.2, SRC-4.4 |
| `find_misplaced_files` | a file outside the date folders, or whose name doesn't fit its source and folder; a file with no rows; a file that arrived before the warm-up or after `end_date` | SRC-F.3, SRC-C.1 |

`summarize() -> CountReport` runs them all and gives one line per check, in the same format as the other reports, with the first five IDs of each broken one. `check_report(report)` raises a ValueError naming the broken checks, so a job that calls it fails:

```
data quality report
refunds of an unsettled payment: 0 (expected 0) ok
amounts without two decimals: 0 (expected 0) ok
```

**References checked**

| From | To |
| --- | --- |
| Captures, voids | the authorization, by `payment_id` and `authorization_id` |
| Refunds, settlement lines | the authorization, by `payment_id` |
| Voids after capture | the capture, by `payment_id` and `capture_id` |
| Settlement sale lines | the capture |
| Settlement refund lines | a refund of that payment |
| Settlement refund and adjustment lines | the sale line, by `payment_id` and `acquirer_reference` |
| Dispute notices, early alerts | the sale line, by `acquirer_reference` |
| Case actions | the dispute |
| Authorizations, merchant balances | the merchant |

Two exceptions are expected: disputes that match no sale (SRC-T.2), whose count must be in the range that 0.3% allows, and the end of the window (decision C).

**Payment paths checked**

- one authorization per payment, and no further event after a decline;
- at most one capture, and at most one void;
- a void is for the full amount, and never after 23:00 US Eastern on the batch date of its capture;
- a payment voided before capture has no capture;
- a voided payment has no settlement line and no refund;
- a refund comes after the sale's settlement date;
- a payment's refunds together are at most its captured amount.

Usage:

```python
layouts = get_source_layouts(scenario, calendar)
checker = DataQualityChecker(SourceFiles(spark, source_history_folder, layouts), scenario)
report = checker.summarize()
report.write_to_log(logger)
checker.check_report(report)  # stops the job if a rule is broken
```

### `tests/generator/conftest.py` (changed)

The tiny run of task 29 (`completed_run`) moves here from `test_orchestrator.py` and is shared by both test files, so it is generated once.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.12, SRC-T.1 | IDs and references across every file | Task 31, on the full history |
| SRC-C.7, SRC-C.8 | every amount and card column as written | Task 31 |
| SRC-1.3 | every authorization | Task 31 |
| SRC-G.1, SRC-G.3, SRC-2.2, SRC-3.4, SRC-3.5, SRC-4.2, SRC-4.4 | every payment, across sources | Task 31 |
| SRC-F.3, SRC-C.1 | every file | Task 31 |
| SRC-C.4 | two full runs write identical files | — |

## Tests

### `tests/generator/test_data_quality_checks.py` (new)

**`TestGeneratedHistory`**, on the tiny run, with the `end_to_end` marker:

| Test | Rules | Checks |
| --- | --- | --- |
| `test_find_broken_rows_whole_history_none` (one case per method) | those of the method | no broken row |
| `test_run_twice_same_files` | SRC-C.4 | a second full run writes byte-identical files |

**`TestDataQualityChecker`**, on a small hand-made history of a few payments, with the unit tests:

| Test | Rules | Checks |
| --- | --- | --- |
| `test_find_broken_rows_valid_history_none` | — | the hand-made history breaks nothing |
| `test_find_broken_rows_one_defect_finds_it` (one case per rule in the tables above) | those of the case | one value is changed, such as a refund above the captured amount; the check returns exactly that row |
| `test_find_repeated_ids_resent_event_allowed` | SRC-T.1 | the same event in a later file is not reported; with other content, it is |
| `test_find_unresolved_references_window_end_reported_apart` | SRC-C.1 | decision C |
| `test_find_misplaced_files_file_spark_skips_finds_it` | SRC-F.3 | a file outside the date folders, with another name, in a folder that isn't a day of the calendar, empty, or with only a header |
| `test_find_broken_payment_paths_approved_block_captured_finds_it` | SRC-1.3, SRC-G.1 | a blocked payment has no later event, whatever its status |
| `test_find_broken_payment_paths_empty_times_skipped` | — | an empty time doesn't stop the other checks |
| `test_summarize_lists_first_broken_ids` | — | the report's lines |
| `test_check_report_broken_rule_raises_error` | — | ValueError naming the check |

The one-defect tests matter most: a check that can never fail would look exactly like a passing one.

**`TestSourceFiles`**: values come back as written; a missing folder or source, a missing column, or CSV columns in another order raise ValueError.

### Manual run

The same checks once on the local `test_run`, with the report recorded in this file's Result. It has the later rounds and the unmatched dispute that the tiny run is too small to hold.

## Reuses

- `CountReport`, `build_exact_count_check` and `build_share_count_check`, for the report and the 0.3% range.
- `SourceGeneratorFactory` and each source's `columns`, for the source names, columns and types.
- `BusinessCalendar`, for the 23:00 US Eastern batch close.
- The ID prefixes in `core/identifiers.py`.
- `completed_run`, `make_run` and `digest_files` from task 29's tests.

## Decisions (approved by the user as recommended)

**A. Where the checks live.**

- **A1:** in `src/`, as `DataQualityChecker`. Tests call it on the tiny run, and task 31 calls the same code on the full history on Databricks.
- **A2:** in the test file only. Less code in `src/`, but pytest doesn't run on the full history, so nothing would check the history the pipeline is built on.

Recommended: A1. With A2, task 31's column in the table above would be empty.

**B. Which history the tests use.** The plan says "on the test scenario" (`test_run`).

- **B1:** the tiny run, already generated in the end-to-end CI job, plus one manual run on `test_run`. The second full run adds about 6 minutes to that job, about 16 in all by the times on the development machine.
- **B2:** `test_run` in CI. It has more rare cases, but needs two more runs of about 11 minutes each, on top of the 10 the job already takes.

Recommended: B1. The rare cases are covered by the hand-made history, the manual run and task 31. The plan's sentence would change to match.

**C. References at the end of the window.** A file that would arrive after `end_date` is never written (SRC-C.1). So a capture on the last day can be in the files while its authorization, in a file sent hours late, is not. The spec lists only the deliberate traps as exceptions. Neither measured run had such a case, but the full history could.

- **C1:** no exception: any unresolved reference is an error. Simple, but task 31's job could fail on correct data.
- **C2:** an unresolved reference on a row from the window's last 4 days is counted on its own line in the report, and isn't an error. Four days cover a gateway file 48 hours late, a merchant change delivered 3 days later, and a settlement file delayed over a weekend. The tests still require 0 on the tiny run, last days included.

Recommended: C2.

**D. The second full run in CI.**

- **D1:** in the existing end-to-end job, after the other tests.
- **D2:** in a third parallel job. It needs its own first run, so it takes about 12 minutes itself, and saves about 5 minutes per pull request for a longer workflow file.

Recommended: D1.

## Changes to the other documents (approved)

- **Source data spec:**
  - The section "Acceptance checks" is renamed "Data quality checks".
  - Its first check gains (C2): "…except the deliberate traps **and rows from the last 4 days of the window, whose record may be in a file that would arrive after `end_date`**".
- **Plan:**
  - Task 30 is renamed "Data quality checks", with the module and test file names above and the histories of decision B.
  - Task 31 gains: "The data quality checks run on the full history after it is generated, and the job fails if a rule is broken." Its "done when" gains the passing report.

## Code review

`/code-review` on the branch's changes (2026-12-30): seven findings, all approved to fix. Each was a mistake the checks would miss. A script found none of them in the files of the tiny run and `test_run`.

- **Authorization of another payment** in a capture or void: only `payment_id` was compared. Fixed: both columns must match.
- **Capture or sale of another payment** in a void, or a refund or adjustment line. Fixed: the payment is compared too.
- **Empty or malformed times** left a row out of the reference checks, or stopped the report. Fixed: `find_malformed_times`, and such a row is checked with the others.
- **Files Spark skips** (outside the date folders, or with no rows). Fixed: the files are listed from the folders.
- **JSON amounts written as numbers.** Fixed: checked on the unparsed lines.
- **A column missing from a file.** Fixed: `SourceFiles` compares each file's columns with the source's, and stops if they differ.
- **A risk engine block marked approved.** Fixed: a block must be declined, and must fit the risk score (0.85 or more, and only then).

## Manual run

The report on the local `test_run` (September and October 2026 at 0.1%, plus the warm-up; 2026-12-30) took 4 min 20 s. All 43 checks pass. The rows found:

| Line | Found | Expected |
| --- | --- | --- |
| 42 checks for broken rows | 0 each | 0 |
| Disputes without a sale (SRC-T.2) | 1 | 1, range 0 to 4 |
| Unresolved references in the last 4 days | 0 | information only |

## Result

- **Code:** `data_quality_checks.py`, with `SourceFiles` (reads the files as written, and refuses a file without its source's columns) and `DataQualityChecker` (43 checks, `summarize` and `check_report`). The tiny run moved to `tests/generator/conftest.py`, shared by both end-to-end test files.
- **Spec:** "Acceptance checks" renamed "Data quality checks", with the exception for the window's last 4 days (C2). **Plan:** task 30 renamed and ticked; task 31 runs these checks on the full history, and its job fails if a rule is broken.
- **Generated histories:** no broken row on the tiny run or on `test_run` (see Manual run), and a second full run of the tiny scenario writes identical files (SRC-C.4).
- **Tests in CI:** 1,070 unit tests pass in 11 min 49 s (97% line coverage) and 15 end-to-end tests in 11 min 49 s, in parallel jobs; bundle validate and dbt build pass. ruff, mypy and sqlfluff are clean. Rule coverage lists only SRC-6.3, tested later by the silver dbt models, and no unknown IDs.
- **`/code-review`:** seven findings, all fixed (see Code review).
- **Not yet:** these checks on the full history, the metric targets (SRC-B.1 to SRC-B.4) and the volumes (SRC-V.1), all in task 31.
