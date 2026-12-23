import hashlib
import re
from datetime import date

import pyspark.sql.functions as F
import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import Column, DataFrame, SparkSession

from corvella.generator.core import identifiers
from corvella.generator.core.identifiers import (
    CODE_ALPHABET,
    CODE_RANGE,
    CodedPrefix,
    IdFactory,
    NumberedPrefix,
)
from corvella.generator.scenario import SaleMonth

AUGUST_2026 = SaleMonth(first_day=date(2026, 8, 1), last_day=date(2026, 8, 31))
SEPTEMBER_2026 = SaleMonth(first_day=date(2026, 9, 1), last_day=date(2026, 9, 30))
JULY_2026 = SaleMonth(first_day=date(2026, 7, 1), last_day=date(2026, 7, 31))
AUGUST_2026_BASE = (2026 * 12 + 8 - 1) * 10**10
"""Sequence number of row 0 of August 2026: its month number × 10**10."""

SHUFFLE_MULTIPLIER = 0x2545F4914F6CD


def build_reference_code(prefix: CodedPrefix, sequence_number: int) -> str:
    """Work out a coded ID in plain Python, with the formula in the task spec."""
    prefix_hash = hashlib.sha256(prefix.value.encode("utf-8")).digest()
    offset = int.from_bytes(prefix_hash[:8], "big") % CODE_RANGE
    shuffled = (sequence_number * SHUFFLE_MULTIPLIER + offset) % CODE_RANGE
    characters = []
    for _ in range(10):
        characters.append(CODE_ALPHABET[shuffled % 32])
        shuffled //= 32
    return f"{prefix.value}_{''.join(reversed(characters))}"


def is_luhn_valid(digits: str) -> bool:
    """Check a number's Luhn check digit (its last digit) in plain Python."""
    digit_sum = 0
    for position_from_right, character in enumerate(reversed(digits)):
        digit = int(character)
        if position_from_right % 2 == 1:
            digit = digit * 2 - 9 if digit * 2 > 9 else digit * 2
        digit_sum += digit
    return digit_sum % 10 == 0


@pytest.fixture(scope="module")
def id_factory() -> IdFactory:
    """Return the ID factory."""
    return IdFactory()


def collect_column(
    spark: SparkSession, values: list[object], build: Column
) -> list[object]:
    """Compute `build` on a one-column table `value` holding `values`, in order."""
    table = spark.createDataFrame([(value,) for value in values], "value bigint")
    return [row[0] for row in table.select(build).collect()]


def number_rows(
    spark: SparkSession, id_factory: IdFactory, sale_month: SaleMonth, row_count: int
) -> DataFrame:
    """Return `row_count` rows of `sale_month`, numbered by their `row_key`."""
    table = spark.range(row_count).withColumnRenamed("id", "row_key")
    return id_factory.add_sequence_numbers(table, sale_month, ["row_key"])


class TestCodedPrefix:
    """Tests of CodedPrefix: the prefixes of the coded IDs."""

    def test_values_match_spec_prefixes(self) -> None:
        """SRC-C.12: the coded prefixes are exactly the spec's."""
        coded_prefixes = {prefix.value for prefix in CodedPrefix}

        assert coded_prefixes == {
            "pay", "auth", "cap", "void", "ref", "dsp", "ntf", "alr", "ale", "act"
        }  # fmt: skip


class TestNumberedPrefix:
    """Tests of NumberedPrefix: the prefixes of the numbered IDs and their widths."""

    def test_values_match_spec_prefixes_and_widths(self) -> None:
        """SRC-C.12: the numbered prefixes are the spec's, with its examples' widths."""
        numbered_prefixes = {(prefix.text, prefix.width) for prefix in NumberedPrefix}

        assert numbered_prefixes == {("mer", 5), ("acm", 3), ("ops", 3)}


class TestIdFactory:
    """Tests of IdFactory: sequence numbers, ID formats, uniqueness and checks."""

    @pytest.mark.parametrize("prefix", list(CodedPrefix))
    def test_build_coded_id_has_prefix_and_ten_allowed_characters(
        self, spark: SparkSession, id_factory: IdFactory, prefix: CodedPrefix
    ) -> None:
        """SRC-C.12: a coded ID is its prefix, `_` and 10 of the 32 allowed characters."""
        numbered = number_rows(spark, id_factory, AUGUST_2026, 10_000)

        coded_ids = [
            row[0]
            for row in numbered.select(
                id_factory.build_coded_id(prefix, F.col("sequence_number"))
            ).collect()
        ]

        id_pattern = re.compile(rf"{prefix.value}_[{CODE_ALPHABET}]{{10}}")
        assert all(id_pattern.fullmatch(coded_id) for coded_id in coded_ids)

    def test_build_coded_id_different_numbers_give_different_ids(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: a million numbers of a month, and the next month's, never collide."""
        august = number_rows(spark, id_factory, AUGUST_2026, 1_000_000)
        september = number_rows(spark, id_factory, SEPTEMBER_2026, 1_000)
        numbered = august.unionByName(september)

        coded_ids = numbered.select(
            id_factory.build_coded_id(
                CodedPrefix.PAYMENT, F.col("sequence_number")
            ).alias("payment_id")
        )

        assert coded_ids.distinct().count() == 1_001_000

    def test_build_coded_id_matches_reference_values(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: Spark's codes equal the formula worked out in plain Python."""
        sequence_numbers = [0, AUGUST_2026_BASE + 1, CODE_RANGE - 1]

        coded_ids = collect_column(
            spark,
            sequence_numbers,
            id_factory.build_coded_id(CodedPrefix.PAYMENT, F.col("value")),
        )

        assert coded_ids == [
            build_reference_code(CodedPrefix.PAYMENT, number)
            for number in sequence_numbers
        ]
        assert coded_ids[1] == "pay_3DDAMRTXA9"

    def test_build_coded_id_same_number_differs_by_prefix(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: a payment and its authorization, with one sequence number, differ."""
        numbered = number_rows(spark, id_factory, AUGUST_2026, 1_000)
        sequence_number = F.col("sequence_number")

        id_pairs = numbered.select(
            id_factory.build_coded_id(CodedPrefix.PAYMENT, sequence_number),
            id_factory.build_coded_id(CodedPrefix.AUTHORIZATION, sequence_number),
        ).collect()

        assert all(
            payment_id[4:] != authorization_id[5:]
            for payment_id, authorization_id in id_pairs
        )

    def test_add_sequence_numbers_follow_month_and_order(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: numbers are the month's base plus the position in the sort order."""
        table = spark.createDataFrame(
            [("mer_00412", 3), ("mer_00412", 1), ("mer_00001", 2)],
            "merchant_id string, payment_index int",
        )

        numbered = id_factory.add_sequence_numbers(
            table, AUGUST_2026, ["merchant_id", "payment_index"]
        )

        numbers_by_row = {
            (row["merchant_id"], row["payment_index"]): row["sequence_number"]
            for row in numbered.collect()
        }
        assert numbers_by_row == {
            ("mer_00001", 2): 243_190_000_000_001,
            ("mer_00412", 1): 243_190_000_000_002,
            ("mer_00412", 3): 243_190_000_000_003,
        }

    def test_add_sequence_numbers_same_whatever_the_partitioning(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.4: the same rows in 1 and 8 partitions get the same numbers."""
        table = spark.range(10_000).select(
            F.concat(F.lit("mer_"), (F.col("id") % 97).cast("string")).alias(
                "merchant_id"
            ),
            (F.col("id") * 7919 % 10_007).alias("payment_index"),
        )

        def collect_numbers(partitioned: DataFrame) -> dict[tuple[str, int], int]:
            numbered = id_factory.add_sequence_numbers(
                partitioned, AUGUST_2026, ["merchant_id", "payment_index"]
            )
            return {
                (row["merchant_id"], row["payment_index"]): row["sequence_number"]
                for row in numbered.collect()
            }

        assert collect_numbers(table.repartition(1)) == collect_numbers(
            table.repartition(8)
        )

    def test_add_sequence_numbers_two_months_never_overlap(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: August and September 2026 share no sequence number."""
        august = number_rows(spark, id_factory, AUGUST_2026, 1_000)
        september = number_rows(spark, id_factory, SEPTEMBER_2026, 1_000)

        shared = august.select("sequence_number").intersect(
            september.select("sequence_number")
        )

        assert shared.count() == 0

    def test_add_sequence_numbers_duplicate_order_key_raises_error(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        table = spark.createDataFrame(
            [("mer_00412", 1), ("mer_00412", 1), ("mer_00001", 1)],
            "merchant_id string, payment_index int",
        )
        numbered = id_factory.add_sequence_numbers(
            table, AUGUST_2026, ["merchant_id", "payment_index"]
        )

        with pytest.raises(
            SparkRuntimeException,
            match=re.escape(
                "order columns ['merchant_id', 'payment_index'] don't identify each row: "
                'two rows have ["mer_00412","1"]'
            ),
        ):
            numbered.collect()

    def test_add_sequence_numbers_too_many_rows_raises_error(
        self, spark: SparkSession, id_factory: IdFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(identifiers, "ROWS_PER_MONTH", 3)
        numbered = number_rows(spark, id_factory, AUGUST_2026, 3)

        with pytest.raises(
            SparkRuntimeException, match="sale month 2026-08 has more than 2 rows"
        ):
            numbered.collect()

    @pytest.mark.parametrize(
        ("order_columns", "table_columns", "expected_error", "expected_message"),
        [
            (
                [],
                ["row_key"],
                ValueError,
                r"order_columns must name at least one column, got \[\]",
            ),
            (
                ["authorized_ts"],
                ["row_key"],
                KeyError,
                r"order column 'authorized_ts' is not in the table; "
                r"its columns are \['row_key'\]",
            ),
            (
                ["row_key"],
                ["row_key", "sequence_number"],
                ValueError,
                "the table already has a sequence_number column",
            ),
        ],
    )
    def test_add_sequence_numbers_invalid_order_columns_raises_error(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        order_columns: list[str],
        table_columns: list[str],
        expected_error: type[Exception],
        expected_message: str,
    ) -> None:
        table = spark.range(3).select(
            *[F.col("id").alias(name) for name in table_columns]
        )

        with pytest.raises(expected_error, match=expected_message):
            id_factory.add_sequence_numbers(table, AUGUST_2026, order_columns)

    def test_build_slotted_id_slots_give_distinct_ids(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: each parent and slot gets its own ID, the coded ID of the
        parent's number times the slot count, plus the slot."""
        keys = spark.createDataFrame(
            [(1, 0), (1, 5), (2, 0), (2, 5)], "sequence_number long, slot int"
        )

        rows = keys.select(
            id_factory.build_slotted_id(
                CodedPrefix.NOTIFICATION, F.col("sequence_number"), F.col("slot"), 6
            ).alias("slotted_id"),
            id_factory.build_coded_id(
                CodedPrefix.NOTIFICATION, F.col("sequence_number") * 6 + F.col("slot")
            ).alias("coded_id"),
        ).collect()

        assert len({row.slotted_id for row in rows}) == 4
        assert all(row.slotted_id == row.coded_id for row in rows)
        assert all(row.slotted_id.startswith("ntf_") for row in rows)

    @pytest.mark.parametrize(
        ("slot_count", "error_type", "message"),
        [
            (0, ValueError, "slot_count must be 1 or more, got 0"),
            (2.0, TypeError, "slot_count must be a whole number, got 2.0"),
            (True, TypeError, "slot_count must be a whole number, got True"),
        ],
    )
    def test_build_slotted_id_invalid_slot_count_raises_error(
        self,
        id_factory: IdFactory,
        slot_count: object,
        error_type: type[Exception],
        message: str,
    ) -> None:
        with pytest.raises(error_type, match=re.escape(message)):
            id_factory.build_slotted_id(
                CodedPrefix.NOTIFICATION,
                F.col("sequence_number"),
                F.col("slot"),
                slot_count,  # type: ignore[arg-type]
            )

    @pytest.mark.parametrize(
        ("slot", "slot_text"), [(6, "6"), (-1, "-1"), (None, "null")]
    )
    def test_build_slotted_id_slot_out_of_range_stops_job(
        self, spark: SparkSession, id_factory: IdFactory, slot: int | None, slot_text: str
    ) -> None:
        keys = spark.createDataFrame([(1, slot)], "sequence_number long, slot int")

        slotted_id = id_factory.build_slotted_id(
            CodedPrefix.NOTIFICATION, F.col("sequence_number"), F.col("slot"), 6
        )

        with pytest.raises(
            SparkRuntimeException,
            match=re.escape(f"slot of prefix 'ntf' must be from 0 to 5, got {slot_text}"),
        ):
            keys.select(slotted_id).collect()

    @pytest.mark.parametrize(
        ("prefix", "number", "expected_id"),
        [
            (NumberedPrefix.MERCHANT, 412, "mer_00412"),
            (NumberedPrefix.ACCOUNT_MANAGER, 14, "acm_014"),
            (NumberedPrefix.ANALYST, 7, "ops_007"),
        ],
    )
    def test_build_numbered_id_pads_number_to_width(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        prefix: NumberedPrefix,
        number: int,
        expected_id: str,
    ) -> None:
        """SRC-C.12: numbered IDs are the prefix and the number padded to its width."""
        numbered_ids = collect_column(
            spark, [number], id_factory.build_numbered_id(prefix, F.col("value"))
        )

        assert numbered_ids == [expected_id]

    @pytest.mark.parametrize(
        ("prefix", "number", "expected_message"),
        [
            (NumberedPrefix.MERCHANT, 0, "mer numbers must be from 1 to 99999, got 0"),
            (
                NumberedPrefix.MERCHANT,
                100_000,
                "mer numbers must be from 1 to 99999, got 100000",
            ),
            (
                NumberedPrefix.ACCOUNT_MANAGER,
                1_000,
                "acm numbers must be from 1 to 999, got 1000",
            ),
        ],
    )
    def test_build_numbered_id_out_of_range_raises_error(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        prefix: NumberedPrefix,
        number: int,
        expected_message: str,
    ) -> None:
        with pytest.raises(SparkRuntimeException, match=expected_message):
            collect_column(
                spark, [number], id_factory.build_numbered_id(prefix, F.col("value"))
            )

    def test_build_batch_id_has_date_and_merchant_number(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: a batch ID is `bat_`, the batch date and the merchant's number."""
        batches = spark.createDataFrame(
            [(date(2026, 8, 15), "mer_00412")], "batch_date date, merchant_id string"
        )

        batch_ids = batches.select(
            id_factory.build_batch_id(F.col("batch_date"), F.col("merchant_id"))
        ).collect()

        assert batch_ids[0][0] == "bat_20260815_00412"

    @pytest.mark.parametrize("merchant_id", ["m412", "mer_412"])
    def test_build_batch_id_invalid_merchant_id_raises_error(
        self, spark: SparkSession, id_factory: IdFactory, merchant_id: str
    ) -> None:
        batches = spark.createDataFrame(
            [(date(2026, 8, 15), merchant_id)], "batch_date date, merchant_id string"
        )

        with pytest.raises(
            SparkRuntimeException,
            match=f"merchant_id must be mer_ and 5 digits, got '{merchant_id}'",
        ):
            batches.select(
                id_factory.build_batch_id(F.col("batch_date"), F.col("merchant_id"))
            ).collect()

    def test_read_batch_date_reads_built_id(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: a batch ID gives back its batch date; a null ID gives null."""
        batch_ids = spark.createDataFrame(
            [("bat_20260815_00412",), (None,)], "batch_id string"
        )

        batch_dates = batch_ids.select(
            id_factory.read_batch_date(F.col("batch_id"))
        ).collect()

        assert [row[0] for row in batch_dates] == [date(2026, 8, 15), None]

    def test_read_batch_date_invalid_batch_id_raises_error(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-C.12: a batch ID in another format stops the job, naming it."""
        batch_ids = spark.createDataFrame([("bat_2026_00412",)], "batch_id string")

        with pytest.raises(
            SparkRuntimeException,
            match="batch_id must be bat_, 8 date digits, _ and 5 digits, got "
            "'bat_2026_00412'",
        ):
            batch_ids.select(id_factory.read_batch_date(F.col("batch_id"))).collect()

    def test_build_acquirer_reference_matches_spec_example(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-L.1: Aug 17, 2026 and sequence 00001234567 give the spec's example."""
        references = collect_column(
            spark,
            [243_200_001_234_567],
            id_factory.build_acquirer_reference(F.lit(date(2026, 8, 17)), F.col("value")),
        )

        assert references == ["24692166229000012345671"]

    def test_build_acquirer_reference_has_valid_check_digit(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-L.1: references have 23 digits and a valid Luhn check digit."""
        numbered = number_rows(spark, id_factory, AUGUST_2026, 10_000)

        references = [
            row[0]
            for row in numbered.select(
                id_factory.build_acquirer_reference(
                    F.date_add(
                        F.lit(date(2026, 8, 1)), (F.col("row_key") % 40).cast("int")
                    ),
                    F.col("sequence_number"),
                )
            ).collect()
        ]

        assert all(
            re.fullmatch(r"2469216[0-9]{16}", reference) for reference in references
        )
        assert all(is_luhn_valid(reference) for reference in references)

    def test_build_acquirer_reference_unique_across_months_same_day(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        """SRC-5.3: row 1 of July and of August, cleared on the same day, differ."""
        july = number_rows(spark, id_factory, JULY_2026, 1)
        august = number_rows(spark, id_factory, AUGUST_2026, 1)

        references = (
            july.unionByName(august)
            .select(
                id_factory.build_acquirer_reference(
                    F.lit(date(2026, 8, 1)), F.col("sequence_number")
                )
            )
            .collect()
        )

        assert len({row[0] for row in references}) == 2

    @pytest.mark.parametrize(
        ("build_name", "expected_message"),
        [
            ("coded_id", "sequence_number is null for prefix 'pay'"),
            ("numbered_id", "number is null for prefix 'mer'"),
            ("batch_id_date", "batch_date is null for a batch ID"),
            ("batch_id_merchant", "merchant_id is null for a batch ID"),
            (
                "acquirer_reference_date",
                "clearing_date is null for an acquirer reference",
            ),
            (
                "acquirer_reference_number",
                "sequence_number is null for an acquirer reference",
            ),
        ],
    )
    def test_build_null_input_raises_error(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        build_name: str,
        expected_message: str,
    ) -> None:
        null_value = F.lit(None)
        builds = {
            "coded_id": id_factory.build_coded_id(
                CodedPrefix.PAYMENT, null_value.cast("bigint")
            ),
            "numbered_id": id_factory.build_numbered_id(
                NumberedPrefix.MERCHANT, null_value.cast("int")
            ),
            "batch_id_date": id_factory.build_batch_id(
                null_value.cast("date"), F.lit("mer_00412")
            ),
            "batch_id_merchant": id_factory.build_batch_id(
                F.lit(date(2026, 8, 15)), null_value.cast("string")
            ),
            "acquirer_reference_date": id_factory.build_acquirer_reference(
                null_value.cast("date"), F.lit(1)
            ),
            "acquirer_reference_number": id_factory.build_acquirer_reference(
                F.lit(date(2026, 8, 17)), null_value.cast("bigint")
            ),
        }

        with pytest.raises(SparkRuntimeException, match=expected_message):
            spark.range(1).select(builds[build_name]).collect()

    @pytest.mark.parametrize(
        ("build_name", "sequence_number"),
        [("coded_id", -1), ("coded_id", CODE_RANGE), ("acquirer_reference", CODE_RANGE)],
    )
    def test_build_sequence_number_out_of_range_raises_error(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        build_name: str,
        sequence_number: int,
    ) -> None:
        builds = {
            "coded_id": id_factory.build_coded_id(CodedPrefix.PAYMENT, F.col("value")),
            "acquirer_reference": id_factory.build_acquirer_reference(
                F.lit(date(2026, 8, 17)), F.col("value")
            ),
        }

        with pytest.raises(
            SparkRuntimeException,
            match=f"must be from 0 to {CODE_RANGE - 1}, got {sequence_number}",
        ):
            collect_column(spark, [sequence_number], builds[build_name])

    @pytest.mark.parametrize(
        ("build_name", "prefix", "expected_message"),
        [
            ("coded_id", "pay", "prefix must be a CodedPrefix, got 'pay'"),
            (
                "coded_id",
                NumberedPrefix.MERCHANT,
                "prefix must be a CodedPrefix, got <Numbered",
            ),
            ("numbered_id", "mer", "prefix must be a NumberedPrefix, got 'mer'"),
            (
                "numbered_id",
                CodedPrefix.PAYMENT,
                "prefix must be a NumberedPrefix, got <Coded",
            ),
        ],
    )
    def test_build_invalid_prefix_raises_error(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        build_name: str,
        prefix: object,
        expected_message: str,
    ) -> None:
        builds = {
            "coded_id": id_factory.build_coded_id,
            "numbered_id": id_factory.build_numbered_id,
        }

        with pytest.raises(TypeError, match=expected_message):
            builds[build_name](prefix, F.col("value"))

    @pytest.mark.parametrize(
        ("build_name", "value", "expected_message"),
        [
            (
                "coded_id",
                1.5,
                "sequence_number for prefix 'pay' must be whole numbers, got 1.5",
            ),
            (
                "acquirer_reference",
                2.5,
                "sequence_number for an acquirer reference must be whole numbers, "
                "got 2.5",
            ),
            ("numbered_id", 412.5, "mer numbers must be whole numbers, got 412.5"),
        ],
    )
    def test_build_not_whole_number_raises_error(
        self,
        spark: SparkSession,
        id_factory: IdFactory,
        build_name: str,
        value: float,
        expected_message: str,
    ) -> None:
        builds = {
            "coded_id": id_factory.build_coded_id(CodedPrefix.PAYMENT, F.col("value")),
            "acquirer_reference": id_factory.build_acquirer_reference(
                F.lit(date(2026, 8, 17)), F.col("value")
            ),
            "numbered_id": id_factory.build_numbered_id(
                NumberedPrefix.MERCHANT, F.col("value")
            ),
        }
        table = spark.createDataFrame([(value,)], "value double")

        with pytest.raises(SparkRuntimeException, match=expected_message):
            table.select(builds[build_name]).collect()

    def test_build_numbered_id_whole_decimal_has_no_decimals(
        self, spark: SparkSession, id_factory: IdFactory
    ) -> None:
        table = spark.createDataFrame([(412.0,)], "value double")

        numbered_ids = table.select(
            id_factory.build_numbered_id(NumberedPrefix.MERCHANT, F.col("value"))
        ).collect()

        assert numbered_ids[0][0] == "mer_00412"
