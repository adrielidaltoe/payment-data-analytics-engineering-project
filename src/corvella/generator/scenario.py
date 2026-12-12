"""Settings of one generator run, checked once when they are created.

`GenerationScenario` holds the history window, scale, seed and dispute window of
a run and works out the dates the rest of the generator needs. It reads no files:
whoever creates it passes every setting in, and it is then passed to every class
that needs it.
"""

import math
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal

from dateutil.relativedelta import relativedelta

from corvella.generator.core.checks import check_date, check_date_order


def _get_last_day_of_month(date_in_month: date) -> date:
    """Return the last day of the month that `date_in_month` falls in.

    Args:
        date_in_month: Any date of the month.

    Returns:
        The last day of that month.
    """
    # day=31 moves to the 31st, or to the month's last day if it is shorter.
    return date_in_month + relativedelta(day=31)


def _build_wrong_type_message(setting_name: str, expected: str, value: object) -> str:
    """Build the error message for a setting of the wrong type.

    Args:
        setting_name: Name of the setting, such as `seed`.
        expected: What the setting must be, such as `a whole number`.
        value: The value received.

    Returns:
        A message naming the setting, the expected type and the value received.
    """
    return (
        f"{setting_name} must be {expected}, got {value!r} of type {type(value).__name__}"
    )


@dataclass(frozen=True)
class SaleMonth:
    """One month the business rules generate: the payments from `first_day` to `last_day`.

    Attributes:
        first_day: First day of the month, or the day payments start for the first month.
        last_day: Last day of the month.
    """

    first_day: date
    last_day: date


@dataclass(frozen=True)
class GenerationScenario:
    """The settings of one generator run. It can't be changed after it is created.

    Attributes:
        start_date: First day of the history window, the 1st of a month (SRC-C.1).
        end_date: Last day of the window, the last day of a month; nothing arrives
            after it (SRC-C.1).
        scale: Share of Corvella Pay's real volume to generate, above 0 and at
            most 1 (SRC-C.3).
        seed: Seed of the random values, 0 or more; the same seed gives the same
            data (SRC-C.4).
        dispute_window_days: Days after a sale during which a dispute can open,
            above 0; payments start this many days before the window (SRC-C.2).
    """

    start_date: date
    end_date: date
    scale: float
    seed: int
    dispute_window_days: int

    def __post_init__(self) -> None:
        """Check the settings as soon as the scenario is created.

        Raises:
            TypeError: If a setting has the wrong type.
            ValueError: If the window is empty or not whole months, the scale is
                not above 0 and at most 1, the seed is negative, or the dispute
                window is not above 0.
        """
        self._check_types()
        self._check_values()

    def _check_types(self) -> None:
        """Check that each setting has the expected type.

        Python doesn't check a dataclass's types, and job parameters arrive as
        text, so a value like `"42"` or `1.5` for the seed is caught here.
        `True` and `False` are rejected although Python treats them as numbers.

        Raises:
            TypeError: If a date is not a `date` (a `datetime` is rejected too),
                the scale is not a number, or the seed or the dispute window is
                not a whole number.
        """
        check_date(self.start_date, "start_date")
        check_date(self.end_date, "end_date")
        if isinstance(self.scale, bool) or not isinstance(self.scale, int | float):
            raise TypeError(_build_wrong_type_message("scale", "a number", self.scale))
        for setting_name in ("seed", "dispute_window_days"):
            value = getattr(self, setting_name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(
                    _build_wrong_type_message(setting_name, "a whole number", value)
                )

    def _check_values(self) -> None:
        """Check that the settings make sense together.

        Raises:
            ValueError: If the window starts after it ends or is not whole months
                (so it can't be a single day), the scale is not above 0 and at
                most 1, the seed is negative, or the dispute window is not above 0.
        """
        check_date_order(self.start_date, self.end_date, "start_date", "end_date")
        if self.start_date.day != 1:
            raise ValueError(f"start_date {self.start_date} must be the 1st of a month")
        if self.end_date != _get_last_day_of_month(self.end_date):
            raise ValueError(f"end_date {self.end_date} must be the last day of a month")
        if not 0 < self.scale <= 1:
            raise ValueError(f"scale must be above 0 and at most 1, got {self.scale}")
        if self.seed < 0:
            raise ValueError(f"seed must be 0 or more, got {self.seed}")
        if self.dispute_window_days <= 0:
            raise ValueError(
                f"dispute_window_days must be above 0, got {self.dispute_window_days}"
            )

    @property
    def payments_start(self) -> date:
        """The day payments start: `dispute_window_days` before the window (SRC-C.2)."""
        return self.start_date - timedelta(days=self.dispute_window_days)

    def scale_count(self, full_scale_count: float) -> int:
        """Scale a count at Corvella Pay's real size down to this run, rounded half up.

        Python's `round` sends a half to the even number, so 0.5 would give 0;
        here it gives 1. For example, 500 at a scale of 0.01 gives 5.

        Args:
            full_scale_count: The count at full scale, 0 or more.

        Returns:
            `full_scale_count` times `scale`, rounded to the nearest whole number.

        Raises:
            ValueError: If `full_scale_count` is negative or not finite.
        """
        if not math.isfinite(full_scale_count) or full_scale_count < 0:
            raise ValueError(
                f"full_scale_count must be a finite number, 0 or more, "
                f"got {full_scale_count}"
            )
        # Decimal keeps 50 x 0.29 at exactly 14.5; in floats it is 14.4999...
        return round_half_up(Decimal(str(full_scale_count)) * Decimal(str(self.scale)))

    def sale_months(self) -> list[SaleMonth]:
        """List the months the business rules generate, one at a time.

        The first month starts on `payments_start`; the others are whole calendar
        months, up to the month of `end_date`.

        Returns:
            The months in order, with no gaps or overlaps.
        """
        months: list[SaleMonth] = []
        first_day = self.payments_start
        while first_day <= self.end_date:
            last_day = _get_last_day_of_month(first_day)
            months.append(SaleMonth(first_day=first_day, last_day=last_day))
            first_day = last_day + timedelta(days=1)
        return months


def round_half_up(value: Decimal) -> int:
    """Round a number to the nearest whole number, a half going up.

    Python's `round` sends a half to the even number, so 0.5 would give 0;
    here it gives 1. Pass a `Decimal` built from text, such as
    `Decimal("0.05") * 1150`, so a half stays exactly a half.

    Args:
        value: The number to round.

    Returns:
        The nearest whole number, 57.5 giving 58.
    """
    return int(value.quantize(Decimal(1), rounding=ROUND_HALF_UP))
