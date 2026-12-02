from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.writers import (
    CsvWriter,
    FileWriter,
    JsonLinesWriter,
    _move_part_files,
)

VALUES_SCHEMA = (
    "payment_id string, amount decimal(18,2), risk_score decimal(5,4), "
    "event_ts timestamp, balance_date date, line_number int, note string, "
    "arrival_ts timestamp"
)
"""One column of each type the writers take, plus the arrival time."""

ARRIVAL = datetime(2026, 8, 14, 16, 5, tzinfo=UTC)

VALUES_ROWS = [
    (
        "pay_1",
        Decimal("100.00"),
        Decimal("0.1200"),
        datetime(2026, 8, 14, 15, 32, 7, tzinfo=UTC),
        date(2026, 8, 14),
        1834,
        'Northwind, "A" LLC',
        ARRIVAL,
    ),
    ("pay_2", Decimal("-40.50"), Decimal("0.0000"), None, None, None, "", ARRIVAL),
    (
        "pay_3",
        None,
        None,
        datetime(2026, 8, 14, 15, 59, 59, tzinfo=UTC),
        None,
        7,
        "ção",
        ARRIVAL,
    ),
]
"""Rows covering each value type, a null of each, an empty text and non-ASCII text."""

WRITERS = [JsonLinesWriter(), CsvWriter()]


def build_events(spark: SparkSession, arrivals: list[datetime]) -> DataFrame:
    """Build one event per arrival time, with an ID and a whole-second event time."""
    rows = [
        (f"evt_{index:04d}", arrival - timedelta(minutes=30), arrival)
        for index, arrival in enumerate(arrivals)
    ]
    return spark.createDataFrame(
        rows, "event_id string, event_ts timestamp, arrival_ts timestamp"
    )


def read_lines(file_path: Path) -> list[str]:
    """Read a written file as UTF-8 text lines."""
    return file_path.read_text(encoding="utf-8").splitlines()


def list_relative_paths(folder: Path) -> list[str]:
    """List every file and folder under `folder`, relative to it."""
    return sorted(str(path.relative_to(folder)) for path in folder.rglob("*"))


class TestJsonLinesWriter:
    """Tests of JsonLinesWriter: the JSON Lines format."""

    def test_write_values_follow_json_conventions(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """SRC-C.5, SRC-C.7, SRC-C.10: amounts as strings, UTC `Z`, nulls kept as null."""
        table = spark.createDataFrame(VALUES_ROWS, VALUES_SCHEMA)

        written_files = JsonLinesWriter().write(
            table, tmp_path / "source", "source", ["payment_id"]
        )

        assert read_lines(written_files[0]) == [
            '{"payment_id":"pay_1","amount":"100.00","risk_score":"0.1200",'
            '"event_ts":"2026-08-14T15:32:07Z","balance_date":"2026-08-14",'
            '"line_number":1834,"note":"Northwind, \\"A\\" LLC"}',
            '{"payment_id":"pay_2","amount":"-40.50","risk_score":"0.0000",'
            '"event_ts":null,"balance_date":null,"line_number":null,"note":""}',
            '{"payment_id":"pay_3","amount":null,"risk_score":null,'
            '"event_ts":"2026-08-14T15:59:59Z","balance_date":null,"line_number":7,'
            '"note":"ção"}',
        ]


class TestCsvWriter:
    """Tests of CsvWriter: the CSV format."""

    def test_write_values_follow_csv_conventions(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """SRC-C.5, SRC-C.7, SRC-C.11: header, `.` decimals, empty field for null."""
        table = spark.createDataFrame(VALUES_ROWS, VALUES_SCHEMA)

        written_files = CsvWriter().write(
            table, tmp_path / "source", "source", ["payment_id"]
        )

        assert read_lines(written_files[0]) == [
            "payment_id,amount,risk_score,event_ts,balance_date,line_number,note",
            "pay_1,100.00,0.1200,2026-08-14T15:32:07Z,2026-08-14,1834,"
            '"Northwind, ""A"" LLC"',
            'pay_2,-40.50,0.0000,,,,""',
            "pay_3,,,2026-08-14T15:59:59Z,,7,ção",
        ]

    def test_write_keeps_spaces_around_text(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """SRC-C.11: text is written as given, spaces at its ends included."""
        table = spark.createDataFrame(
            [("evt_0001", " Northwind LLC ", "   ", ARRIVAL)],
            "event_id string, legal_name string, note string, arrival_ts timestamp",
        )

        written_files = CsvWriter().write(
            table, tmp_path / "source", "source", ["event_id"]
        )

        assert read_lines(written_files[0]) == [
            "event_id,legal_name,note",
            "evt_0001, Northwind LLC ,   ",
        ]


class TestFileWriter:
    """Tests of FileWriter's shared steps, run with both writers."""

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_names_files_after_arrival_hour(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        """SRC-F.2: one file per arrival hour, named `<prefix>_<YYYYMMDD>T<HH>.<ext>`."""
        events = build_events(
            spark,
            [
                datetime(2026, 8, 14, 16, 5, tzinfo=UTC),
                datetime(2026, 8, 14, 16, 5, tzinfo=UTC) + timedelta(seconds=1),
                datetime(2026, 8, 14, 17, 5, tzinfo=UTC),
                datetime(2026, 8, 15, 0, 5, tzinfo=UTC),
            ],
        )

        written_files = writer.write(
            events, tmp_path / "gateway_captures", "gateway_captures", ["event_id"]
        )

        extension = writer.extension
        assert [path.name for path in written_files] == [
            f"gateway_captures_20260814T16.{extension}",
            f"gateway_captures_20260814T17.{extension}",
            f"gateway_captures_20260815T00.{extension}",
        ]
        header_lines = 1 if extension == "csv" else 0
        assert [len(read_lines(path)) - header_lines for path in written_files] == [
            2,
            1,
            1,
        ]

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_puts_files_in_arrival_date_folders(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        """SRC-F.3: a row about Aug 14 arriving on Aug 16 goes to the Aug 16 folder."""
        events = spark.createDataFrame(
            [
                (
                    "evt_0001",
                    datetime(2026, 8, 14, 9, 0, tzinfo=UTC),
                    datetime(2026, 8, 16, 10, 0, tzinfo=UTC),
                )
            ],
            "event_id string, event_ts timestamp, arrival_ts timestamp",
        )

        written_files = writer.write(
            events, tmp_path / "settlement_files", "settlement", ["event_id"]
        )

        assert [path.relative_to(tmp_path) for path in written_files] == [
            Path(
                f"settlement_files/arrival_date=2026-08-16/settlement_20260816T10.{writer.extension}"
            )
        ]

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_sorts_rows_by_order_columns(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        """SRC-C.4: rows given in reverse order come out sorted by the order columns."""
        events = build_events(spark, [ARRIVAL] * 5).orderBy(F.col("event_id").desc())

        written_files = writer.write(events, tmp_path / "source", "source", ["event_id"])

        written_ids = [
            line.split('"event_id":"')[1][:8] if writer.extension == "json" else line[:8]
            for line in read_lines(written_files[0])
            if "evt_" in line
        ]
        assert written_ids == ["evt_0000", "evt_0001", "evt_0002", "evt_0003", "evt_0004"]

    def test_write_sorts_by_original_values_not_text(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """SRC-C.4: a decimal sorts by number, and arrival_ts can be an order column."""
        table = spark.createDataFrame(
            [
                (Decimal("100.00"), ARRIVAL),
                (Decimal("9.00"), ARRIVAL + timedelta(seconds=1)),
            ],
            "amount decimal(18,2), arrival_ts timestamp",
        )

        written_files = CsvWriter().write(
            table, tmp_path / "source", "source", ["amount", "arrival_ts"]
        )

        assert read_lines(written_files[0]) == ["amount", "9.00", "100.00"]

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_same_rows_give_identical_files_whatever_the_partitioning(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        """SRC-C.4: the same rows in 1 and 8 partitions give the same names and bytes."""
        arrivals = [ARRIVAL + timedelta(minutes=17 * index) for index in range(1_000)]
        events = build_events(spark, arrivals)

        one_partition_files = writer.write(
            events.repartition(1), tmp_path / "one" / "source", "source", ["event_id"]
        )
        eight_partition_files = writer.write(
            events.repartition(8), tmp_path / "eight" / "source", "source", ["event_id"]
        )

        assert [path.relative_to(tmp_path / "one") for path in one_partition_files] == [
            path.relative_to(tmp_path / "eight") for path in eight_partition_files
        ]
        assert [path.read_bytes() for path in one_partition_files] == [
            path.read_bytes() for path in eight_partition_files
        ]

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_leaves_only_the_source_files(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        """SRC-F.3: no staging folder, Spark marker or part file is left."""
        events = build_events(spark, [ARRIVAL, ARRIVAL + timedelta(days=1)])

        writer.write(events, tmp_path / "source", "source", ["event_id"])

        assert list_relative_paths(tmp_path) == [
            "source",
            "source/arrival_date=2026-08-14",
            f"source/arrival_date=2026-08-14/source_20260814T16.{writer.extension}",
            "source/arrival_date=2026-08-15",
            f"source/arrival_date=2026-08-15/source_20260815T16.{writer.extension}",
        ]

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_session_record_limit_still_gives_one_file(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        """SRC-F.2: a session limit of one record per file doesn't split a file."""
        events = build_events(spark, [ARRIVAL, ARRIVAL + timedelta(seconds=1)])
        spark.conf.set("spark.sql.files.maxRecordsPerFile", "1")
        try:
            written_files = writer.write(
                events, tmp_path / "source", "source", ["event_id"]
            )
        finally:
            spark.conf.unset("spark.sql.files.maxRecordsPerFile")

        assert len(written_files) == 1

    def test_write_replaces_staging_folder_left_by_failed_run(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        leftover_file = tmp_path / "_staging_source" / "part-00000-old.json"
        leftover_file.parent.mkdir(parents=True)
        leftover_file.write_text("{}\n", encoding="utf-8")
        events = build_events(spark, [ARRIVAL])

        written_files = JsonLinesWriter().write(
            events, tmp_path / "source", "source", ["event_id"]
        )

        assert len(written_files) == 1
        assert not (tmp_path / "_staging_source").exists()

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_empty_table_writes_nothing(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        events = build_events(spark, [ARRIVAL]).limit(0)

        written_files = writer.write(events, tmp_path / "source", "source", ["event_id"])

        assert written_files == []
        assert list(tmp_path.rglob("*.json")) + list(tmp_path.rglob("*.csv")) == []

    @pytest.mark.parametrize(
        ("schema", "expected_error", "expected_message"),
        [
            (
                "event_id string",
                KeyError,
                r"the table has no arrival_ts column; its columns are \['event_id'\]",
            ),
            (
                "event_id string, arrival_ts date",
                TypeError,
                "arrival_ts must be a timestamp, got date",
            ),
            (
                "event_id string, score double, arrival_ts timestamp",
                TypeError,
                "column 'score' has type double; the writers take string, decimal, "
                "timestamp, date, int and bigint",
            ),
            (
                "event_id string, is_late boolean, arrival_ts timestamp",
                TypeError,
                "column 'is_late' has type boolean",
            ),
        ],
    )
    def test_write_invalid_table_raises_error(
        self,
        spark: SparkSession,
        tmp_path: Path,
        schema: str,
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        table = spark.createDataFrame([], schema)

        with pytest.raises(expected_error, match=expected_message):
            JsonLinesWriter().write(table, tmp_path / "source", "source", ["event_id"])

    @pytest.mark.parametrize(
        ("file_prefix", "order_columns", "expected_error", "expected_message"),
        [
            (
                "source",
                [],
                ValueError,
                r"order_columns must name at least one column, got \[\]",
            ),
            (
                "source",
                ["authorized_ts"],
                KeyError,
                "order column 'authorized_ts' is not in the table; its columns are",
            ),
            (
                None,
                ["event_id"],
                ValueError,
                "file_prefix must be lowercase letters, digits and _, got None",
            ),
            (
                "",
                ["event_id"],
                ValueError,
                "file_prefix must be lowercase letters, digits and _, got ''",
            ),
            (
                "Gateway Auth",
                ["event_id"],
                ValueError,
                "file_prefix must be lowercase letters, digits and _, got 'Gateway Auth'",
            ),
        ],
    )
    def test_write_invalid_order_columns_or_prefix_raises_error(
        self,
        spark: SparkSession,
        tmp_path: Path,
        file_prefix: str,
        order_columns: list[str],
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        events = build_events(spark, [ARRIVAL])

        with pytest.raises(expected_error, match=expected_message):
            JsonLinesWriter().write(
                events, tmp_path / "source", file_prefix, order_columns
            )

    def test_write_session_time_zone_not_utc_raises_error(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        events = build_events(spark, [ARRIVAL])
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        try:
            with pytest.raises(
                ValueError,
                match="the Spark session time zone must be UTC, got 'America/Sao_Paulo'",
            ):
                JsonLinesWriter().write(
                    events, tmp_path / "source", "source", ["event_id"]
                )
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")

    @pytest.mark.parametrize("writer", WRITERS, ids=["json", "csv"])
    def test_write_existing_file_raises_error(
        self, spark: SparkSession, tmp_path: Path, writer: FileWriter
    ) -> None:
        events = build_events(spark, [ARRIVAL])
        written_files = writer.write(events, tmp_path / "source", "source", ["event_id"])
        first_bytes = written_files[0].read_bytes()

        with pytest.raises(FileExistsError, match=f"{written_files[0]} already exists"):
            writer.write(events, tmp_path / "source", "source", ["event_id"])
        assert written_files[0].read_bytes() == first_bytes
        assert not (tmp_path / "_staging_source").exists()

    @pytest.mark.parametrize(
        ("rows", "expected_message"),
        [
            (
                [("evt_0001", datetime(2026, 8, 14, 15, 0, tzinfo=UTC), None)],
                "arrival_ts is null for a row of source",
            ),
            (
                [
                    (
                        "evt_0001",
                        datetime(2026, 8, 14, 15, 0, 0, 500_000, tzinfo=UTC),
                        ARRIVAL,
                    )
                ],
                "event_ts has a fraction of a second: 2026-08-14 15:00:00.5",
            ),
            (
                [
                    ("evt_0001", datetime(2026, 8, 14, 15, 0, tzinfo=UTC), ARRIVAL),
                    ("evt_0001", datetime(2026, 8, 14, 15, 1, tzinfo=UTC), ARRIVAL),
                ],
                r"order columns \['event_id'\] don't identify each row of "
                "source_20260814T16.json",
            ),
        ],
    )
    def test_write_invalid_rows_stop_the_job(
        self,
        spark: SparkSession,
        tmp_path: Path,
        rows: list[tuple],
        expected_message: str,
    ) -> None:
        events = spark.createDataFrame(
            rows, "event_id string, event_ts timestamp, arrival_ts timestamp"
        )

        with pytest.raises(SparkRuntimeException, match=expected_message):
            JsonLinesWriter().write(events, tmp_path / "source", "source", ["event_id"])


class TestMovePartFiles:
    """Tests of _move_part_files: the step that gives Spark's part files their names."""

    def test_move_part_files_two_parts_for_one_file_raises_error(
        self, tmp_path: Path
    ) -> None:
        file_folder = (
            tmp_path
            / "staging"
            / "writer_arrival_date=2026-08-14"
            / "writer_file_name=source_20260814T16.json"
        )
        file_folder.mkdir(parents=True)
        for part_name in ("part-00000-a.json", "part-00001-b.json"):
            (file_folder / part_name).write_text("{}\n", encoding="utf-8")

        with pytest.raises(ValueError, match="must hold exactly one part file, got 2"):
            _move_part_files(tmp_path / "staging", tmp_path / "source")
        assert not (tmp_path / "source").exists()
