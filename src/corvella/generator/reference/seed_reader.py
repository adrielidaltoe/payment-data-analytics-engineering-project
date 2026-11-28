"""Reads the dbt seeds, so the generator uses the same reference data as dbt (SRC-R.1).

For now it reads `policy_thresholds`: Corvella Pay's policy values and the card
networks' limits, each valid over a period of dates. The other seeds are added
by the tasks that use them.
"""

import csv
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

THRESHOLDS_FILE_NAME = "policy_thresholds.csv"
THRESHOLD_COLUMNS = ("threshold_name", "value", "valid_from", "valid_to")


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

    def is_valid_on(self, day: date) -> bool:
        """Tell whether the row applies on `day`.

        A row applies from `valid_from`, up to but not including `valid_to`.

        Args:
            day: The day to check.

        Returns:
            True if the row's value applies on that day.
        """
        return self.valid_from <= day and (self.valid_to is None or day < self.valid_to)


class SeedReader:
    """Reads values from the dbt seed files in one folder."""

    def __init__(self, seeds_folder: Path) -> None:
        """Create a reader of the seeds in `seeds_folder`.

        Args:
            seeds_folder: Folder holding the seed CSV files, such as `dbt/seeds`.
        """
        self._seeds_folder = seeds_folder

    def threshold(self, name: str, on_date: date) -> Decimal:
        """Return the value of a threshold that applies on a date.

        Args:
            name: Name of the threshold, such as `auto_accept_limit`.
            on_date: The day the value must apply on.

        Returns:
            The value from the one row of that threshold valid on `on_date`.

        Raises:
            KeyError: If the seed has no threshold called `name`, or the seed
                file lacks expected columns.
            ValueError: If no row, or more than one, is valid on `on_date`.
        """
        rows = self._read_thresholds()
        rows_of_threshold = [row for row in rows if row.name == name]
        if not rows_of_threshold:
            known_names = sorted({row.name for row in rows})
            raise KeyError(
                f"threshold {name!r} is not in {THRESHOLDS_FILE_NAME}; its thresholds are "
                f"{known_names}"
            )
        valid_rows = [row for row in rows_of_threshold if row.is_valid_on(on_date)]
        if not valid_rows:
            raise ValueError(f"no row of threshold {name!r} is valid on {on_date}")
        if len(valid_rows) > 1:
            raise ValueError(
                f"{len(valid_rows)} rows of threshold {name!r} are valid on {on_date}; expected one"
            )
        return valid_rows[0].value

    def whole_number_threshold(self, name: str, on_date: date) -> int:
        """Return a threshold counted in whole units, such as days, as an `int`.

        The seed stores every value with four decimals (`120.0000`), so this
        converts it, refusing values that are not whole.

        Args:
            name: Name of the threshold, such as `dispute_window_days`.
            on_date: The day the value must apply on.

        Returns:
            The threshold's value as a whole number.

        Raises:
            KeyError: As `threshold`.
            ValueError: As `threshold`, or if the value is not a whole number.
        """
        value = self.threshold(name, on_date)
        if value != value.to_integral_value():
            raise ValueError(f"threshold {name!r} must be a whole number, got {value}")
        return int(value)

    def _read_thresholds(self) -> list[_ThresholdRow]:
        """Read every row of the `policy_thresholds` seed.

        Returns:
            The rows with their values as `Decimal` and their dates as `date`.

        Raises:
            KeyError: If the file lacks any of the expected columns.
            ValueError: If a value is not a number or a date is not `YYYY-MM-DD`.
        """
        thresholds_path = self._seeds_folder / THRESHOLDS_FILE_NAME
        with thresholds_path.open(newline="", encoding="utf-8") as thresholds_file:
            reader = csv.DictReader(thresholds_file)
            missing_columns = [
                column for column in THRESHOLD_COLUMNS if column not in (reader.fieldnames or [])
            ]
            if missing_columns:
                raise KeyError(f"{thresholds_path} is missing the columns {missing_columns}")
            # Line 1 is the header, so the first row is on line 2.
            return [
                _parse_threshold_row(row, f"{thresholds_path} line {line_number}")
                for line_number, row in enumerate(reader, start=2)
            ]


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
        valid_to=_parse_date(row["valid_to"], "valid_to", location) if row["valid_to"] else None,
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
        raise ValueError(f"{location}: {column} {text!r} is not a YYYY-MM-DD date") from error
