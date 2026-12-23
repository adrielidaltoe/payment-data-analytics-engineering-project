"""IDs of the generated rows: prefixed codes, numbers, batch IDs and acquirer references.

Every ID starts from a sequence number that combines the row's sale month and its
position in the month, so IDs never collide and come out the same on every run
(SRC-C.12, SRC-C.4). `IdFactory` gives the rows their sequence numbers and turns
them into the formats of the spec.
"""

import hashlib
from enum import Enum, StrEnum

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window

from corvella.generator.core.checks import check_order_columns
from corvella.generator.scenario import SaleMonth

SEQUENCE_NUMBER_COLUMN = "sequence_number"
"""Name of the column `IdFactory.add_sequence_numbers` adds."""

ROWS_PER_MONTH = 10**10
"""Room for row numbers in one month: the sequence number is month number × this + row."""

CHILD_ID_START_SEQUENCE_NUMBER = (2000 * 12) * ROWS_PER_MONTH
"""The sequence number of January 2000's first sale (month number × rows per month).

The dispute notifications and case actions number a dispute's children from it:
a 2026 sale's sequence number times their slots would pass the 2**50 codes an ID
holds, so the parent is the dispute's sequence number minus this (task 26,
decision E1; task 27, decision B1). Any fixed month no later than the earliest
sale works; a fixed one keeps the IDs the same across windows. A dispute of a
sale before 2000 stops the job."""

CODE_LENGTH = 10
"""Characters in the code of a coded ID, such as `3DDAMRTXA9`."""

CODE_ALPHABET = "0123456789ABCDFGHJKLMNPQRSTVWXYZ"
"""The 32 characters of a code: digits and letters except E, I, O and U."""

CODE_RANGE = 1 << 50
"""Sequence numbers must be below this: 10 base-32 characters hold 2**50 values."""

_CONV_DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUV"
"""The characters Spark's `conv` writes base 32 with, mapped to `CODE_ALPHABET`."""

_SHUFFLE_MULTIPLIER = 0x2545F4914F6CD
"""Odd, so `number × multiplier mod 2**50` gives every number a different result."""

_ARN_FORMAT_CODE = "2"
_ACQUIRER_BIN = "469216"
_ARN_SEQUENCE_DIGITS = 11
_ARN_BODY_DIGITS = 22
"""Digits of the acquirer reference before its check digit."""


class CodedPrefix(StrEnum):
    """Prefixes of the IDs made of a prefix and a 10-character code (SRC-C.12)."""

    PAYMENT = "pay"
    AUTHORIZATION = "auth"
    CAPTURE = "cap"
    VOID = "void"
    REFUND = "ref"
    DISPUTE = "dsp"
    NOTIFICATION = "ntf"
    ALERT = "alr"
    ALERT_EVENT = "ale"
    CASE_ACTION = "act"


class NumberedPrefix(Enum):
    """Prefixes of the IDs made of a prefix and a zero-padded number (SRC-C.12).

    Attributes:
        text: The prefix, such as `mer`.
        width: Digits of the number, such as 5 for `mer_00412`.
    """

    MERCHANT = ("mer", 5)
    ACCOUNT_MANAGER = ("acm", 3)
    ANALYST = ("ops", 3)

    def __init__(self, text: str, width: int) -> None:
        """Keep the prefix text and the number's width of a member."""
        self.text = text
        self.width = width


class IdFactory:
    """Builds the IDs of the generated rows from their sequence numbers.

    Each `build_` method returns a column expression, which Spark computes for
    every row. A null input, or a value outside what the format holds, stops the
    job with an error naming it.

    Example:
        id_factory = IdFactory()
        payments = id_factory.add_sequence_numbers(payments, sale_month, ["merchant_id"])
        sequence_number = F.col("sequence_number")
        payment_id = id_factory.build_coded_id(CodedPrefix.PAYMENT, sequence_number)
    """

    def add_sequence_numbers(
        self, table: DataFrame, sale_month: SaleMonth, order_columns: list[str]
    ) -> DataFrame:
        """Give each row of one sale month its sequence number.

        The number is the month number (`year × 12 + month - 1`) × 10**10 plus
        the row's position (1, 2, …) after sorting by `order_columns`. Sorting,
        not partitioning, sets the position, so it is the same on every run. If
        two rows have the same values in all the order columns, the job stops:
        their order, and so their numbers, could change between runs.

        Args:
            table: The rows of one sale month.
            sale_month: The month the rows belong to.
            order_columns: Columns that together identify each row, in sort order.

        Returns:
            `table` with a `sequence_number` column (`bigint`).

        Raises:
            ValueError: If `order_columns` is empty, or the table already has a
                `sequence_number` column.
            KeyError: If an order column is not in the table.

        The job stops if two rows share their order values, or the month has
        10**10 rows or more.
        """
        _check_order_columns(table, order_columns)
        month_start = sale_month.first_day
        month_number = month_start.year * 12 + month_start.month - 1
        window = Window.orderBy(*order_columns)
        order_values = F.struct(*order_columns)
        is_duplicate = order_values.eqNullSafe(F.lag(order_values).over(window))
        duplicate_message = F.concat(
            F.lit(
                f"order columns {order_columns} don't identify each row: two rows have "
            ),
            F.to_json(F.array(*[F.col(name).cast("string") for name in order_columns])),
        )
        row_number = F.row_number().over(window)
        sequence_number = F.lit(month_number * ROWS_PER_MONTH) + row_number
        # More rows would run into the next month's numbers and collide with them.
        too_many_rows_message = (
            f"sale month {month_start:%Y-%m} has more than {ROWS_PER_MONTH - 1} rows"
        )
        return table.withColumn(
            SEQUENCE_NUMBER_COLUMN,
            F.when(is_duplicate, F.raise_error(duplicate_message))
            .when(
                row_number >= ROWS_PER_MONTH, F.raise_error(F.lit(too_many_rows_message))
            )
            .otherwise(sequence_number.cast("bigint")),
        )

    def build_coded_id(self, prefix: CodedPrefix, sequence_number: Column) -> Column:
        """Build an ID of a prefix and a 10-character code, such as `pay_3DDAMRTXA9`.

        The number is shuffled with `(number × A + B) mod 2**50`, which gives
        every number a different result, then written with the 32 characters of
        `CODE_ALPHABET`. B depends on the prefix, so IDs of different prefixes
        with the same sequence number get unrelated codes.

        Args:
            prefix: The kind of ID.
            sequence_number: Column of sequence numbers, from 0 up to, but not
                including, 2**50.

        Returns:
            A `string` column expression.

        Raises:
            TypeError: If `prefix` is not a `CodedPrefix`.
        """
        if not isinstance(prefix, CodedPrefix):
            raise TypeError(f"prefix must be a CodedPrefix, got {prefix!r}")
        offset = _get_shuffle_offset(prefix)
        # The product doesn't fit in a bigint, and Spark's ANSI mode stops on an
        # overflow, so it is computed as a decimal, which holds it exactly.
        shuffled = F.pmod(
            sequence_number.cast("decimal(20,0)")
            * F.lit(_SHUFFLE_MULTIPLIER).cast("decimal(20,0)")
            + F.lit(offset).cast("decimal(20,0)"),
            F.lit(CODE_RANGE).cast("decimal(20,0)"),
        ).cast("bigint")
        code = F.lpad(
            F.translate(
                F.conv(shuffled.cast("string"), 10, 32), _CONV_DIGITS, CODE_ALPHABET
            ),
            CODE_LENGTH,
            CODE_ALPHABET[0],
        )
        coded_id = F.concat(F.lit(f"{prefix.value}_"), code)
        return _check_sequence_number(
            sequence_number, f"prefix {prefix.value!r}", coded_id
        )

    def build_slotted_id(
        self,
        prefix: CodedPrefix,
        parent_sequence_number: Column,
        slot: Column,
        slot_count: int,
    ) -> Column:
        """Build the coded ID of one of a parent's children, such as a refund.

        A child has no sequence number of its own: it takes its parent's times
        `slot_count`, plus its slot, so children of different parents, or in
        different slots, never get the same ID. Refunds (slots of a payment),
        alert events (of an alert) and dispute notifications (of a dispute)
        are numbered this way.

        Args:
            prefix: The kind of ID, such as `CodedPrefix.REFUND`.
            parent_sequence_number: Column of the parents' sequence numbers.
            slot: Column of the children's slots, from 0 to `slot_count` - 1.
            slot_count: How many slots each parent has, 1 or more.

        Returns:
            A `string` column expression.

        Raises:
            TypeError: If `slot_count` is not a whole number, or `prefix` is
                not a `CodedPrefix`.
            ValueError: If `slot_count` is below 1.

        The Spark job stops if a slot is null or outside 0 to `slot_count` - 1.
        """
        if isinstance(slot_count, bool) or not isinstance(slot_count, int):
            raise TypeError(f"slot_count must be a whole number, got {slot_count!r}")
        if slot_count < 1:
            raise ValueError(f"slot_count must be 1 or more, got {slot_count}")
        child_sequence_number = parent_sequence_number * F.lit(slot_count) + slot
        coded_id = self.build_coded_id(prefix, child_sequence_number)
        slot_message = F.concat(
            F.lit(
                f"slot of prefix {prefix.value!r} must be from 0 to "
                f"{slot_count - 1}, got "
            ),
            F.coalesce(slot.cast("string"), F.lit("null")),
        )
        is_slot_outside = slot.isNull() | (slot < 0) | (slot >= slot_count)
        return F.when(is_slot_outside, F.raise_error(slot_message)).otherwise(coded_id)

    def build_numbered_id(self, prefix: NumberedPrefix, number: Column) -> Column:
        """Build an ID of a prefix and a zero-padded number, such as `mer_00412`.

        Args:
            prefix: The kind of ID, which sets the number's width.
            number: Column of numbers, from 1 up to the largest the width holds
                (99999 for merchants).

        Returns:
            A `string` column expression.

        Raises:
            TypeError: If `prefix` is not a `NumberedPrefix`.
        """
        if not isinstance(prefix, NumberedPrefix):
            raise TypeError(f"prefix must be a NumberedPrefix, got {prefix!r}")
        largest_number = 10**prefix.width - 1
        numbered_id = F.concat(
            F.lit(f"{prefix.text}_"),
            F.lpad(number.cast("bigint").cast("string"), prefix.width, "0"),
        )
        out_of_range_message = F.concat(
            F.lit(f"{prefix.text} numbers must be from 1 to {largest_number}, got "),
            number.cast("string"),
        )
        return (
            F.when(
                number.isNull(),
                F.raise_error(F.lit(f"number is null for prefix {prefix.text!r}")),
            )
            .when(
                number != F.floor(number),
                F.raise_error(_build_not_whole_message(f"{prefix.text} numbers", number)),
            )
            .when(
                (number < 1) | (number > largest_number),
                F.raise_error(out_of_range_message),
            )
            .otherwise(numbered_id)
        )

    def build_batch_id(self, batch_date: Column, merchant_id: Column) -> Column:
        """Build a capture batch ID, such as `bat_20260815_00412` (SRC-C.12).

        Args:
            batch_date: Column of batch dates (`date`, US Eastern).
            merchant_id: Column of merchant IDs, `mer_` and 5 digits.

        Returns:
            A `string` column expression.
        """
        merchant_number = F.substring(
            merchant_id, len("mer_") + 1, NumberedPrefix.MERCHANT.width
        )
        batch_id = F.concat(
            F.lit("bat_"),
            F.date_format(batch_date, "yyyyMMdd"),
            F.lit("_"),
            merchant_number,
        )
        invalid_merchant_message = F.concat(
            F.lit("merchant_id must be mer_ and 5 digits, got '"), merchant_id, F.lit("'")
        )
        return (
            F.when(
                batch_date.isNull(),
                F.raise_error(F.lit("batch_date is null for a batch ID")),
            )
            .when(
                merchant_id.isNull(),
                F.raise_error(F.lit("merchant_id is null for a batch ID")),
            )
            .when(
                ~merchant_id.rlike(r"^mer_[0-9]{5}$"),
                F.raise_error(invalid_merchant_message),
            )
            .otherwise(batch_id)
        )

    def read_batch_date(self, batch_id: Column) -> Column:
        """Read the batch date back from a batch ID, such as `bat_20260815_00412`.

        Args:
            batch_id: Column of batch IDs, as `build_batch_id` builds them.

        Returns:
            A `date` column expression, null when `batch_id` is null.
        """
        invalid_batch_message = F.concat(
            F.lit("batch_id must be bat_, 8 date digits, _ and 5 digits, got '"),
            batch_id,
            F.lit("'"),
        )
        return (
            F.when(batch_id.isNull(), F.lit(None).cast("date"))
            .when(
                ~batch_id.rlike(r"^bat_[0-9]{8}_[0-9]{5}$"),
                F.raise_error(invalid_batch_message),
            )
            .otherwise(F.to_date(F.substring(batch_id, len("bat_") + 1, 8), "yyyyMMdd"))
        )

    def build_acquirer_reference(
        self, clearing_date: Column, sequence_number: Column
    ) -> Column:
        """Build the 23-digit acquirer reference of a sale (SRC-L.1).

        The digits are the format code `2`, the acquirer's BIN `469216`, the
        clearing date (last digit of the year, then the day of the year), the
        last 11 digits of the payment's sequence number, and a Luhn check digit.

        Args:
            clearing_date: Column of clearing dates (`date`).
            sequence_number: Column of the payments' sequence numbers, from 0 up
                to, but not including, 2**50.

        Returns:
            A `string` column expression.
        """
        body = F.concat(
            F.lit(_ARN_FORMAT_CODE + _ACQUIRER_BIN),
            F.pmod(F.year(clearing_date), F.lit(10)).cast("string"),
            F.lpad(F.dayofyear(clearing_date).cast("string"), 3, "0"),
            F.lpad(
                F.pmod(sequence_number, F.lit(10**_ARN_SEQUENCE_DIGITS)).cast("string"),
                _ARN_SEQUENCE_DIGITS,
                "0",
            ),
        )
        reference = F.concat(body, _build_luhn_check_digit(body))
        return F.when(
            clearing_date.isNull(),
            F.raise_error(F.lit("clearing_date is null for an acquirer reference")),
        ).otherwise(
            _check_sequence_number(sequence_number, "an acquirer reference", reference)
        )


def _check_order_columns(table: DataFrame, order_columns: list[str]) -> None:
    """Check the order columns given to `add_sequence_numbers`.

    Args:
        table: The table to number.
        order_columns: The columns to sort it by.

    Raises:
        ValueError: If `order_columns` is empty, or the table already has a
            `sequence_number` column.
        KeyError: If an order column is not in the table.
    """
    check_order_columns(table, order_columns)
    if SEQUENCE_NUMBER_COLUMN in table.columns:
        raise ValueError(f"the table already has a {SEQUENCE_NUMBER_COLUMN} column")


def _check_sequence_number(
    sequence_number: Column, used_for: str, result: Column
) -> Column:
    """Return `result`, or stop the job if the sequence number is null or out of range.

    A number outside 0 to 2**50 would wrap around in the shuffle and could give
    the same code as another number; a decimal number would be rounded.

    Args:
        sequence_number: Column of sequence numbers.
        used_for: What the number builds, for the message, such as `prefix 'pay'`.
        result: The column built from the number.

    Returns:
        A column expression: `result`, with the checks.
    """
    out_of_range_message = F.concat(
        F.lit(f"sequence_number for {used_for} must be from 0 to {CODE_RANGE - 1}, got "),
        sequence_number.cast("string"),
    )
    return (
        F.when(
            sequence_number.isNull(),
            F.raise_error(F.lit(f"sequence_number is null for {used_for}")),
        )
        .when(
            sequence_number != F.floor(sequence_number),
            F.raise_error(
                _build_not_whole_message(
                    f"sequence_number for {used_for}", sequence_number
                )
            ),
        )
        .when(
            (sequence_number < 0) | (sequence_number >= CODE_RANGE),
            F.raise_error(out_of_range_message),
        )
        .otherwise(result)
    )


def _build_not_whole_message(value_name: str, value: Column) -> Column:
    """Build the message for a value that is not a whole number.

    A decimal value would be rounded or written with its decimals, so two
    numbers could give one ID, or an ID could get the wrong format.

    Args:
        value_name: What the value is, such as `mer numbers`.
        value: Column of the value.

    Returns:
        A `string` column expression naming the value.
    """
    return F.concat(
        F.lit(f"{value_name} must be whole numbers, got "), value.cast("string")
    )


def _get_shuffle_offset(prefix: CodedPrefix) -> int:
    """Return the B of the shuffle for a prefix: the first bytes of its SHA-256 hash.

    Args:
        prefix: The kind of ID.

    Returns:
        A number from 0 up to, but not including, 2**50.
    """
    prefix_hash = hashlib.sha256(prefix.value.encode("utf-8")).digest()
    return int.from_bytes(prefix_hash[:8], "big") % CODE_RANGE


def _build_luhn_check_digit(body: Column) -> Column:
    """Build the Luhn (mod 10) check digit of a 22-digit string.

    From the right, every other digit, starting with the last, is doubled, and 9
    is taken off a doubled digit above 9. The check digit brings the sum of all
    the digits to a multiple of 10.

    Args:
        body: Column of 22-digit strings.

    Returns:
        A `string` column expression of one digit.
    """

    def add_digit_value(digit_sum: Column, position_from_right: Column) -> Column:
        """Add the Luhn value of the digit at `position_from_right` (1 is the last)."""
        digit = F.substring(
            body, F.lit(_ARN_BODY_DIGITS + 1) - position_from_right, F.lit(1)
        ).cast("int")
        doubled = digit * 2
        doubled_value = F.when(doubled > 9, doubled - 9).otherwise(doubled)
        is_doubled = F.pmod(position_from_right, F.lit(2)) == 1
        return digit_sum + F.when(is_doubled, doubled_value).otherwise(digit)

    digit_sum = F.aggregate(
        F.sequence(F.lit(1), F.lit(_ARN_BODY_DIGITS)), F.lit(0), add_digit_value
    )
    return F.pmod(F.lit(10) - F.pmod(digit_sum, F.lit(10)), F.lit(10)).cast("string")
