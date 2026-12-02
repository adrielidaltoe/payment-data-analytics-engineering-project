# Task 8: File writers

**Status:** done · **PR:** [#36](https://github.com/adrielidaltoe/payment-data-analytics-engineering-project/pull/36) · [Plan](../plan.md)

## Why this task is needed

The generator's output is files: the ones the ingestion job reads, exactly as the source systems would send them. The spec fixes how they look:

- **Format** (SRC-C.10, SRC-C.11): JSON Lines or CSV, UTF-8. In JSON, a missing value is `null`, never a missing key. In CSV, the first row is the header and a null is an empty field.
- **Values** (SRC-C.5, SRC-C.7): timestamps in UTC as `2026-08-14T15:32:07Z`, and money with two decimals. In JSON, amounts are strings (`"100.00"`), so no amount passes through a floating-point number.
- **Names and folders** (SRC-F.2, SRC-F.3): one file per arrival time, named `<source>_<YYYYMMDD>T<HH>.<ext>`, inside a folder named for the UTC arrival date: `gateway_authorizations/arrival_date=2026-08-14/gateway_authorizations_20260814T16.json`. A late file goes in the folder of the day it actually arrives.
- **Identical on every run** (SRC-C.4): the same rows must give byte-for-byte identical files.

Ten sources write files, in two formats. This task builds the writers once, so each source (tasks 17 to 28) only chooses its columns and its arrival times.

## The problem: Spark doesn't write named files

Spark never writes a single file with a name you choose. It writes a **folder** of `part-00000-<random id>.json` files, one per piece of the data, plus marker files (`_SUCCESS`, `.crc`). Each source needs thousands of files with exact names: about 20,000 hourly files per gateway source over the history.

The writers solve it in two steps:

1. **Spark writes every file in one job, into a staging folder.** Each row gets the name of its file, and Spark writes one sub-folder per file (`partitionBy`). All rows of a file are first brought to the same piece of the data (`repartition`), so each sub-folder holds exactly one part file.
2. **Python moves each part file to its final name and folder,** then deletes the staging folder with the marker files.

A prototype gave the files below from three rows (one null `note`, one empty `note`, a name with a comma and quotes):

```
gateway_authorizations/arrival_date=2026-08-14/gateway_authorizations_20260814T16.json
{"payment_id":"pay_1","amount":"100.00","note":null,"event_ts":"2026-08-14T15:32:07Z","name":"Northwind, \"A\" LLC"}
{"payment_id":"pay_2","amount":"-40.50","note":"x","event_ts":"2026-08-14T15:59:59Z","name":"ção"}
```

```
payment_id,amount,note,event_ts,name
pay_1,100.00,,2026-08-14T15:32:07Z,"Northwind, ""A"" LLC"
pay_2,-40.50,x,2026-08-14T15:59:59Z,ção
```

In CSV, a null is an empty field (`,,`) and an empty text is `""`, so the two stay distinguishable.

## What will be built

`src/corvella/generator/writers.py`:

- **`FileWriter`**: the abstract base, with the shared steps (Template Method). Its one public method is `write`.
- **`JsonLinesWriter`** and **`CsvWriter`**: the two formats. Each sets its file extension and how Spark writes the part files. A source is given one of them (Strategy, as in the plan).

```python
writer = JsonLinesWriter()
written_files = writer.write(
    authorizations,  # the source's columns, plus arrival_ts
    source_folder=Path(
        "/Volumes/corvella_dev/landing/source_history/gateway_authorizations"
    ),
    file_prefix="gateway_authorizations",
    order_columns=["event_ts", "authorization_id"],
)
```

**`write(table, source_folder, file_prefix, order_columns)`**

| Input | What it is |
| --- | --- |
| `table` | The rows to write: the source's columns, in the order they should appear, plus an `arrival_ts` column (UTC timestamp) giving each row's file. `arrival_ts` is not written. Arrival times are set by task 9. |
| `source_folder` | The source's folder, such as `.../source_history/gateway_authorizations` |
| `file_prefix` | The start of each file name. Usually the folder's name; the settlement files are the exception (`settlement_files/…/settlement_20260817T10.csv`, SRC-F.2) |
| `order_columns` | The columns that set the order of the rows inside each file, such as the event time and the event's ID. They must identify each row, so the order, and the file, is the same on every run |

It returns the paths of the files written, sorted. An empty table writes nothing and returns an empty list.

**How each value is written.** The writer turns each column into the text the spec asks for before Spark writes it, so JSON and CSV write the same values:

| Column type | Written as | JSON | CSV |
| --- | --- | --- | --- |
| `string` | As is | `"mer_00412"` | `mer_00412` |
| `decimal` | With all its decimals (`DECIMAL(18,2)` gives two) | `"100.00"` | `100.00` |
| `timestamp` | UTC, to the second, with `Z` | `"2026-08-14T15:32:07Z"` | `2026-08-14T15:32:07Z` |
| `date` | `yyyy-MM-dd` | `"2026-09-21"` | `2026-09-21` |
| `int`, `bigint` | A number | `1834` | `1834` |
| null | — | `null` | empty field |

These are all the types the spec uses (`STRING`, `DECIMAL`, `TIMESTAMP`, `DATE`, `INT`). Any other type is rejected (see decision 2 in [Decisions made](#decisions-made)).

### Errors

Mistakes in the call raise an error before Spark reads any data:

| Mistake | Error |
| --- | --- |
| The Spark session's time zone is not UTC. Timestamps would be written in another zone with a `Z`. | `ValueError: the Spark session time zone must be UTC, got 'America/Sao_Paulo'` |
| The table has no `arrival_ts` column, or it is not a timestamp. | `KeyError: the table has no arrival_ts column; its columns are [...]` / `TypeError: arrival_ts must be a timestamp, got date` |
| A column has a type the spec doesn't use, such as `double` or `boolean`. | `TypeError: column 'risk_score' has type double; the writers take string, decimal, timestamp, date, int and bigint` |
| No order columns, or one is not in the table. | `ValueError: order_columns must name at least one column, got []` / `KeyError: order column 'event_ts' is not in the table; its columns are [...]` |
| The file prefix is empty or has characters other than lowercase letters, digits and `_`. | `ValueError: file_prefix must be lowercase letters, digits and _, got 'Gateway Auth'` |
| A file to write already exists. Each file is written exactly once (plan, "Generating month by month"). | `FileExistsError: .../arrival_date=2026-08-14/gateway_authorizations_20260814T16.json already exists` |

Some mistakes can only be seen when Spark reads the rows. The job then stops, naming the problem:

| Mistake | Message |
| --- | --- |
| A null `arrival_ts`: the row has no file. | `arrival_ts is null for a row of gateway_authorizations` |
| A timestamp with a fraction of a second, which would be cut silently. | `event_ts has a fraction of a second: 2026-08-14 15:32:07.5` |
| Two rows with the same values in all the order columns, so their order could change between runs. | `order columns ['event_ts'] don't identify each row of gateway_authorizations_20260814T16.json` |

The file check happens after Spark wrote the staging folder: before moving anything, the writer checks that no target exists, so a clash leaves no file half moved.

## How it will be built

- **Template Method:** `FileWriter.write` runs the steps in a fixed order: check the inputs → format the values → add each row's file name and arrival date → have Spark write the staging folder → move the files. The subclasses only give the extension and the Spark write options:
  - JSON: `ignoreNullFields=false`, so nulls are written as `null` and not dropped (Spark's default drops them).
  - CSV: `header=true`, and `escape='"'`, so a quote inside a value is doubled (`""A""`), the standard CSV way. Spark's default would write `\"`. Spark also trims spaces around text when writing CSV, so `ignoreLeadingWhiteSpace` and `ignoreTrailingWhiteSpace` are turned off.
  - Both: `maxRecordsPerFile=0`, so a session setting can't split one file into several part files.
- **Row order:** after `repartition` by file, the rows of each file are sorted by `order_columns` (`sortWithinPartitions`), on the original values, before they become text, so a decimal sorts by number. Without it, the order inside a file would depend on how Spark shuffled the data, and two runs would give different bytes.
- **Staging folder:** `_staging_<source>`, next to the source's folder, so writers running at the same time never share one. It is deleted at the end, also when the write fails; if a failed run left one, it is deleted first.
- **Moving files** uses Python's `pathlib`, which works on Unity Catalog volumes because Databricks mounts them as ordinary folders under `/Volumes`. This will be confirmed on Databricks in task 31 (the first run in the workspace); if a move doesn't work there, `dbutils.fs.mv` is the fallback.

**Not in this task:**

- Choosing each row's arrival time, including late files: task 9 (arrival policies).
- The settlement file's `file_name` and `line_number` columns: task 22.
- Writing one arrival month at a time, and clearing the output folder before a new full run: the orchestrator, task 29.

## Rules covered

| Rule | Covered here | Covered later |
| --- | --- | --- |
| SRC-C.5 Time zone | Timestamps written in UTC as ISO 8601 with `Z` | — |
| SRC-C.7 Money | Amounts written with their two decimals, as strings in JSON | Amounts built as `DECIMAL(18,2)`: each business rule |
| SRC-C.10 JSON files | JSON Lines, UTF-8, nulls as `null` with the key kept | — |
| SRC-C.11 CSV files | UTF-8, commas, header, `.` decimals, empty field for null | — |
| SRC-F.2 File names | `<prefix>_<YYYYMMDD>T<HH>.<ext>` from the arrival time | Each source's prefix: tasks 17 to 28 |
| SRC-F.3 Folder layout | `arrival_date=` folders from the UTC arrival date; a row goes to the folder of its arrival day | The `source_history` and `inbox` volumes: tasks 29 and 31 |
| SRC-C.4 Reproducibility | The same rows give byte-identical files, however the table is partitioned | Two full runs give identical files: task 30 |

## Tests

`tests/generator/test_writers.py`, with `TestJsonLinesWriter`, `TestCsvWriter`, `TestFileWriter` (the shared steps, run with both writers) and `TestMovePartFiles` (the step that names the part files). Files are written in pytest's temporary folder (`tmp_path`) and read back as text.

| Test | Cases | Rules |
| --- | --- | --- |
| `TestJsonLinesWriter.test_write_values_follow_json_conventions` | One row per value type, plus a null, an empty text and non-ASCII text: the exact lines expected, with keys in column order and no `arrival_ts` | SRC-C.5, SRC-C.7, SRC-C.10 |
| `TestCsvWriter.test_write_keeps_spaces_around_text` | `" Northwind LLC "` and a text of three spaces are written as given | SRC-C.11 |
| `TestCsvWriter.test_write_values_follow_csv_conventions` | The same rows: header, empty field for null, `""` for empty text, a comma and quotes in a value, `.` decimals | SRC-C.5, SRC-C.7, SRC-C.11 |
| `TestFileWriter.test_write_names_files_after_arrival_hour` | Rows arriving at 16:05, 17:05 and 00:05 the next day: three files with the expected names, each with its rows | SRC-F.2 |
| `TestFileWriter.test_write_puts_files_in_arrival_date_folders` | A row about Aug 14 arriving late on Aug 16 lands in `arrival_date=2026-08-16`; a prefix different from the folder name (`settlement`) | SRC-F.3 |
| `TestFileWriter.test_write_sorts_rows_by_order_columns` | Rows given in reverse order come out sorted | SRC-C.4 |
| `TestFileWriter.test_write_sorts_by_original_values_not_text` | Amounts 100.00 and 9.00 come out 9.00 first; `arrival_ts` as an order column | SRC-C.4 |
| `TestFileWriter.test_write_session_record_limit_still_gives_one_file` | The session set to one record per file: two rows still give one file | SRC-F.2 |
| `TestFileWriter.test_write_same_rows_give_identical_files_whatever_the_partitioning` | The same 1,000 rows in 1 and 8 partitions, written to two folders: the same file names and bytes | SRC-C.4 |
| `TestFileWriter.test_write_leaves_only_the_source_files` | No `_staging`, `_SUCCESS`, `.crc` or `part-` files left | SRC-F.3 |
| `TestFileWriter.test_write_replaces_staging_folder_left_by_failed_run` | A `_staging_source` folder with an old part file: replaced, and removed at the end | — |
| `TestFileWriter.test_write_empty_table_writes_nothing` | No rows: no file, an empty list | — |
| `TestFileWriter.test_write_invalid_table_raises_error` | No `arrival_ts`; `arrival_ts` as a date; a `double` and a `boolean` column | — |
| `TestFileWriter.test_write_invalid_order_columns_or_prefix_raises_error` | `[]`; a missing column; prefixes `None`, `""` and `"Gateway Auth"` | — |
| `TestFileWriter.test_write_session_time_zone_not_utc_raises_error` | A session set to `America/Sao_Paulo` (set back to UTC after the test) | — |
| `TestFileWriter.test_write_existing_file_raises_error` | The same rows written twice: `FileExistsError` naming the file, the first file unchanged, and no staging folder left | — |
| `TestFileWriter.test_write_invalid_rows_stop_the_job` | A null `arrival_ts`; a timestamp with half a second; two rows with the same order values | — |
| `TestMovePartFiles.test_move_part_files_two_parts_for_one_file_raises_error` | A file's sub-folder with two part files: `ValueError`, and nothing moved | — |

Each error test checks the exception type and that the message names the wrong value.

## Decisions made

1. **Spark writes all files in one job into a staging folder, then Python renames them,** rather than collecting the rows to the driver.
2. **Column types the spec doesn't use are rejected** with a `TypeError` naming the column.
3. **Timestamps stay whole seconds, and a fraction stops the job.** The alternative of changing SRC-C.5 to write fractions was weighed: no value could be lost, but every timestamp would carry microseconds, unlike real source files. The check only fires when a business rule forgets to round a time it computed (for example a `draw_uniform` delay without `floor`), so it catches that bug in the rule's own tests.
4. **A file is never overwritten:** an existing file raises `FileExistsError`.
5. **Changes after the code review:** CSV keeps spaces around text (Spark trims them by default); rows are sorted on their original values, before formatting; each source gets its own staging folder, `_staging_<source>`, removed also when a write fails; `maxRecordsPerFile=0`, so a session setting can't split a file; a test for a `file_prefix` that is not text. The test docstrings were left as in tasks 5 to 7.
6. **Shared checks moved to `core/checks.py`.** A review found that the writers repeated two checks that already existed: the UTC session check of `BusinessCalendar` (with its `UTC_TIME_ZONES` constant) and the order-column check of `IdFactory.add_sequence_numbers`. Both now live once in `core/checks.py`, as `check_utc_session` and `check_order_columns`, used by the calendar, the identifiers and the writers. The messages and error types are unchanged. CLAUDE.md now asks each task spec to say which existing checks and helpers it reuses.

## Result

- 35 pytest tests in `test_writers.py` pass locally and in CI (240 in the suite), with 100% line coverage of `writers.py`. They name SRC-C.4, SRC-C.5, SRC-C.7, SRC-C.10, SRC-C.11, SRC-F.2 and SRC-F.3.
- Each test writes files to a temporary folder and reads them back as text, so the bytes on disk are checked, not what Spark reads back.
- Ruff passes. No dbt changes, so CI only validated the bundle.
- After decision 6: 5 more tests in `tests/generator/core/test_checks.py`; 246 tests pass, with 100% line coverage of `src/`.
