"""Reads the dbt seeds, so the generator uses the same reference data as dbt (SRC-R.1).

It reads `policy_thresholds` (Corvella Pay's policy values and the card
networks' limits, each valid over a period of dates), `merchant_categories`
(the MCCs merchants are given, by segment) and `reason_codes` (each network's
dispute reason codes, by reason category).
"""

import csv
import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

THRESHOLDS_FILE_NAME = "policy_thresholds.csv"
THRESHOLD_COLUMNS = ("threshold_name", "value", "valid_from", "valid_to")
CATEGORIES_FILE_NAME = "merchant_categories.csv"
CATEGORY_COLUMNS = ("mcc", "description", "segment")
REASON_CODES_FILE_NAME = "reason_codes.csv"
REASON_CODE_COLUMNS = (
    "network",
    "reason_code",
    "reason_category",
    "description",
    "valid_from",
    "valid_to",
)

REASON_CATEGORIES = (
    "fraud",
    "merchandise_not_received",
    "not_as_described",
    "subscription_cancelled",
    "processing_error",
)
"""The five reason categories of the `reason_codes` seed (SRC-R.1)."""

_REQUIRED_REASON_CODE_COLUMNS = ("network", "reason_code", "reason_category")
"""The `reason_codes` columns that must not be empty; `valid_to` may be."""

_MCC_PATTERN = re.compile(r"[0-9]{4}")
"""A merchant category code: exactly four digits, kept as text."""


@dataclass(frozen=True)
class MerchantCategory:
    """One row of the `merchant_categories` seed.

    Attributes:
        mcc: The four-digit merchant category code, such as `5812`.
        description: The category's standard name.
        segment: The merchant segment the category belongs to, such as
            `restaurants`.
    """

    mcc: str
    description: str
    segment: str


@dataclass(frozen=True)
class ReasonCode:
    """One row of the `reason_codes` seed.

    Attributes:
        network: The card network, such as `visa`.
        reason_code: The network's code, such as `13.2`, kept as text.
        reason_category: One of `REASON_CATEGORIES`.
        valid_from: First day the code applies.
        valid_to: Day the code stopped applying, or None while it still applies.
    """

    network: str
    reason_code: str
    reason_category: str
    valid_from: date
    valid_to: date | None


@dataclass(frozen=True)
class _ThresholdRow:
    """One row of the `policy_thresholds` seed.

    Attributes:
        name: Name of the threshold, such as `auto_accept_limit`.
        value: The threshold's value.
        valid_from: First day the value applies.
        valid_to: Day the value stopped applying, or None while it still applies.
    """

    name: str
    value: Decimal
    valid_from: date
    valid_to: date | None

    def is_valid_on(self, on_date: date) -> bool:
        """Tell whether the row applies on `on_date`.

        A row applies from `valid_from`, up to but not including `valid_to`.

        Args:
            on_date: The date to check.

        Returns:
            True if the row's value applies on that date.
        """
        return self.valid_from <= on_date and (
            self.valid_to is None or on_date < self.valid_to
        )


class SeedReader:
    """Reads values from the dbt seed files in one folder.

    Each seed is read and checked once, when the reader is created, so a broken
    file stops the run at its start. Lookups then read from memory.
    """

    def __init__(self, seeds_folder: Path) -> None:
        """Read and check the seeds in `seeds_folder`.

        Args:
            seeds_folder: Folder holding the seed CSV files, such as `dbt/seeds`.

        Raises:
            KeyError: If a seed file lacks any of its expected columns.
            ValueError: If a threshold's value is not a number, a date is not
                `YYYY-MM-DD`, an MCC is not four digits or appears twice, or a
                reason code has an empty cell, an unknown category or a
                `valid_to` not after its `valid_from`.
        """
        self._threshold_rows_by_name = _group_rows_by_name(
            _read_threshold_rows(seeds_folder / THRESHOLDS_FILE_NAME)
        )
        self._merchant_categories = _read_merchant_categories(
            seeds_folder / CATEGORIES_FILE_NAME
        )
        self._reason_codes = _read_reason_codes(seeds_folder / REASON_CODES_FILE_NAME)
        self._digest = _calculate_digest(seeds_folder)

    def get_digest(self) -> str:
        """Return a fingerprint of the seed files, which changes with any edit to them.

        Two readers with the same digest give the same values.
        """
        return self._digest

    def get_merchant_categories(self) -> tuple[MerchantCategory, ...]:
        """Return the rows of the `merchant_categories` seed, in file order."""
        return self._merchant_categories

    def get_reason_codes(self) -> tuple[ReasonCode, ...]:
        """Return the rows of the `reason_codes` seed, in file order."""
        return self._reason_codes

    def get_threshold_value(self, name: str, on_date: date) -> Decimal:
        """Return the value of a threshold that applies on a date.

        Args:
            name: Name of the threshold, such as `auto_accept_limit`.
            on_date: The date the value must apply on.

        Returns:
            The value from the one row of that threshold valid on `on_date`.

        Raises:
            KeyError: If the seed has no threshold called `name`.
            ValueError: If no row, or more than one, is valid on `on_date`.
        """
        if name not in self._threshold_rows_by_name:
            raise KeyError(
                f"threshold {name!r} is not in {THRESHOLDS_FILE_NAME}; "
                f"its thresholds are {sorted(self._threshold_rows_by_name)}"
            )
        rows_of_threshold = self._threshold_rows_by_name[name]
        valid_rows = [row for row in rows_of_threshold if row.is_valid_on(on_date)]
        if not valid_rows:
            raise ValueError(f"no row of threshold {name!r} is valid on {on_date}")
        if len(valid_rows) > 1:
            raise ValueError(
                f"{len(valid_rows)} rows of threshold {name!r} are valid on {on_date}; "
                "expected one"
            )
        return valid_rows[0].value

    def get_threshold_value_as_whole_number(self, name: str, on_date: date) -> int:
        """Return a threshold counted in whole units, such as days, as an `int`.

        The seed stores every value with four decimals (`120.0000`), so this
        converts it, refusing values that are not whole.

        Args:
            name: Name of the threshold, such as `dispute_window_days`.
            on_date: The date the value must apply on.

        Returns:
            The threshold's value as a whole number.

        Raises:
            KeyError: As `get_threshold_value`.
            ValueError: As `get_threshold_value`, or if the value is not a whole number.
        """
        value = self.get_threshold_value(name, on_date)
        if value != value.to_integral_value():
            raise ValueError(f"threshold {name!r} must be a whole number, got {value}")
        return int(value)


def _calculate_digest(seeds_folder: Path) -> str:
    """Calculate the SHA-256 of the three seed files together.

    Args:
        seeds_folder: Folder holding the seed CSV files.

    Returns:
        The digest, as 64 hexadecimal digits.
    """
    seeds_hash = hashlib.sha256()
    for file_name in (THRESHOLDS_FILE_NAME, CATEGORIES_FILE_NAME, REASON_CODES_FILE_NAME):
        # Each file's own digest has a fixed length, so where one file ends and
        # the next starts can't be confused.
        seeds_hash.update(
            hashlib.sha256((seeds_folder / file_name).read_bytes()).digest()
        )
    return seeds_hash.hexdigest()


def _group_rows_by_name(rows: list[_ThresholdRow]) -> dict[str, list[_ThresholdRow]]:
    """Group threshold rows by name, so a lookup reads only that threshold's rows.

    Args:
        rows: The seed's rows, in file order.

    Returns:
        The rows of each threshold, by name.
    """
    rows_by_name: dict[str, list[_ThresholdRow]] = {}
    for row in rows:
        rows_by_name.setdefault(row.name, []).append(row)
    return rows_by_name


def _read_threshold_rows(thresholds_path: Path) -> list[_ThresholdRow]:
    """Read and check every row of the `policy_thresholds` seed.

    Args:
        thresholds_path: Path of the seed's CSV file.

    Returns:
        The rows with their values as `Decimal` and their dates as `date`.

    Raises:
        KeyError: If the file lacks any of the expected columns.
        ValueError: If a value is not a number or a date is not `YYYY-MM-DD`.
    """
    with thresholds_path.open(newline="", encoding="utf-8") as thresholds_file:
        reader = csv.DictReader(thresholds_file)
        _check_seed_columns(reader, THRESHOLD_COLUMNS, thresholds_path)
        # Line 1 is the header, so the first row is on line 2.
        return [
            _parse_threshold_row(row, f"{thresholds_path} line {line_number}")
            for line_number, row in enumerate(reader, start=2)
        ]


def _read_merchant_categories(categories_path: Path) -> tuple[MerchantCategory, ...]:
    """Read and check every row of the `merchant_categories` seed.

    Args:
        categories_path: Path of the seed's CSV file.

    Returns:
        The rows, in file order.

    Raises:
        KeyError: If the file lacks any of the expected columns.
        ValueError: If a row lacks a value, an MCC is not four digits, or an MCC
            appears on two rows.
    """
    with categories_path.open(newline="", encoding="utf-8") as categories_file:
        reader = csv.DictReader(categories_file)
        _check_seed_columns(reader, CATEGORY_COLUMNS, categories_path)
        categories: list[MerchantCategory] = []
        line_by_mcc: dict[str, int] = {}
        # Line 1 is the header, so the first row is on line 2.
        for line_number, row in enumerate(reader, start=2):
            location = f"{categories_path} line {line_number}"
            _check_row_complete(row, CATEGORY_COLUMNS, location)
            mcc = row["mcc"]
            if not _MCC_PATTERN.fullmatch(mcc):
                raise ValueError(f"{location}: mcc {mcc!r} is not 4 digits")
            if mcc in line_by_mcc:
                raise ValueError(
                    f"{categories_path}: mcc {mcc} appears on lines "
                    f"{line_by_mcc[mcc]} and {line_number}"
                )
            line_by_mcc[mcc] = line_number
            categories.append(
                MerchantCategory(
                    mcc=mcc, description=row["description"], segment=row["segment"]
                )
            )
    return tuple(categories)


def _read_reason_codes(reason_codes_path: Path) -> tuple[ReasonCode, ...]:
    """Read and check every row of the `reason_codes` seed.

    Args:
        reason_codes_path: Path of the seed's CSV file.

    Returns:
        The rows, in file order.

    Raises:
        KeyError: If the file lacks any of the expected columns.
        ValueError: If a row lacks a value, a network, code or category is
            empty, the category is not one of `REASON_CATEGORIES`, a date is
            not `YYYY-MM-DD`, or `valid_to` is not after `valid_from`.
    """
    with reason_codes_path.open(newline="", encoding="utf-8") as reason_codes_file:
        reader = csv.DictReader(reason_codes_file)
        _check_seed_columns(reader, REASON_CODE_COLUMNS, reason_codes_path)
        # Line 1 is the header, so the first row is on line 2.
        return tuple(
            _parse_reason_code_row(row, f"{reason_codes_path} line {line_number}")
            for line_number, row in enumerate(reader, start=2)
        )


def _parse_reason_code_row(row: dict[str, str], location: str) -> ReasonCode:
    """Turn one CSV row of `reason_codes` into a `ReasonCode`.

    Args:
        row: The row's text values by column name.
        location: The file and line of the row, for error messages.

    Returns:
        The row with its dates as `date`.

    Raises:
        ValueError: If a value is missing or empty, the category is unknown, a
            date is not `YYYY-MM-DD`, or `valid_to` is not after `valid_from`.
    """
    _check_row_complete(row, REASON_CODE_COLUMNS, location)
    for column in _REQUIRED_REASON_CODE_COLUMNS:
        if not row[column]:
            raise ValueError(f"{location}: {column} is empty")
    if row["reason_category"] not in REASON_CATEGORIES:
        raise ValueError(
            f"{location}: reason_category {row['reason_category']!r} is not one of "
            f"{list(REASON_CATEGORIES)}"
        )
    valid_from = _parse_date(row["valid_from"], "valid_from", location)
    valid_to = (
        _parse_date(row["valid_to"], "valid_to", location) if row["valid_to"] else None
    )
    if valid_to is not None and valid_to <= valid_from:
        raise ValueError(
            f"{location}: valid_to {valid_to} is not after valid_from {valid_from}"
        )
    return ReasonCode(
        network=row["network"],
        reason_code=row["reason_code"],
        reason_category=row["reason_category"],
        valid_from=valid_from,
        valid_to=valid_to,
    )


def _check_seed_columns(
    reader: csv.DictReader[str], expected_columns: Sequence[str], seed_path: Path
) -> None:
    """Check that a seed file's header has every expected column.

    Args:
        reader: The reader of the seed file, which has read its header.
        expected_columns: The columns the seed must have.
        seed_path: Path of the seed file, for the message.

    Raises:
        KeyError: If any expected column is missing.
    """
    missing_columns = [
        column for column in expected_columns if column not in (reader.fieldnames or [])
    ]
    if missing_columns:
        raise KeyError(f"{seed_path} is missing the columns {missing_columns}")


def _check_row_complete(
    row: dict[str, str], expected_columns: Sequence[str], location: str
) -> None:
    """Check that a CSV row has a field for every expected column.

    A row with fewer fields than the header gets `None` for the missing ones.

    Args:
        row: The row's values by column name.
        expected_columns: The columns the row must have.
        location: The file and line of the row, for the message.

    Raises:
        ValueError: If a column has no field on the row.
    """
    for column in expected_columns:
        if row.get(column) is None:
            raise ValueError(f"{location}: {column} is missing")


def _parse_threshold_row(row: dict[str, str], location: str) -> _ThresholdRow:
    """Turn one CSV row of `policy_thresholds` into a typed row.

    Args:
        row: The row's text values by column name.
        location: The file and line of the row, for error messages.

    Returns:
        The row with its value as `Decimal` and its dates as `date`.

    Raises:
        ValueError: If the value is not a number, or a date is not `YYYY-MM-DD`.
    """
    return _ThresholdRow(
        name=row["threshold_name"],
        value=_parse_number(row["value"], "value", location),
        valid_from=_parse_date(row["valid_from"], "valid_from", location),
        valid_to=_parse_date(row["valid_to"], "valid_to", location)
        if row["valid_to"]
        else None,
    )


def _parse_number(text: str, column: str, location: str) -> Decimal:
    """Read a seed value as an exact decimal number.

    Args:
        text: The value as written in the file.
        column: The column it comes from, for the error message.
        location: The file and line, for the error message.

    Returns:
        The value as a `Decimal`.

    Raises:
        ValueError: If the text is not a finite number.
    """
    try:
        number = Decimal(text)
    except InvalidOperation as error:
        raise ValueError(f"{location}: {column} {text!r} is not a number") from error
    if not number.is_finite():
        raise ValueError(f"{location}: {column} {text!r} is not a number")
    return number


def _parse_date(text: str, column: str, location: str) -> date:
    """Read a seed date written as `YYYY-MM-DD`.

    Args:
        text: The date as written in the file.
        column: The column it comes from, for the error message.
        location: The file and line, for the error message.

    Returns:
        The date.

    Raises:
        ValueError: If the text is not a `YYYY-MM-DD` date.
    """
    try:
        return date.fromisoformat(text)
    except ValueError as error:
        raise ValueError(
            f"{location}: {column} {text!r} is not a YYYY-MM-DD date"
        ) from error
