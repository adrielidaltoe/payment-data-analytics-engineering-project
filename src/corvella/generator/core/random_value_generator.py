"""Random values that come out the same on every run, however Spark splits the data.

`RandomValueGenerator` hashes a record's key with the run's seed and a salt naming
the choice, then shapes the hash into a uniform number, a whole number in a range,
a weighted choice or a normal number (SRC-C.4). Spark's `rand()` is not used: it
gives each partition its own sequence, so a record's value would depend on the
partitioning.
"""

import itertools
import math
from collections.abc import Mapping, Sequence

import pyspark.sql.functions as F
from pyspark.sql import Column

from corvella.generator.scenario import GenerationScenario

ColumnNames = str | Sequence[str]
"""A key: one column name, or a list of column names."""

_HASH_BITS = 53
"""Bits of the hash kept: all a `double` holds exactly, so scaled values stay below 1."""

_HASH_MASK = (1 << _HASH_BITS) - 1
_HASH_RANGE = float(1 << _HASH_BITS)


class RandomValueGenerator:
    """Draws random values from a hash of a record's key, the run's seed and a salt.

    Each method returns a column expression: Spark computes its value for every
    row when the data is written or counted. The same key, seed and salt always
    give the same value, on any machine and in any partition.

    Example:
        random_values = RandomValueGenerator(scenario)
        refund_draw = random_values.draw_uniform("payment_id", "refund")
        payments.withColumn("refund_draw", refund_draw)
    """

    def __init__(self, scenario: GenerationScenario) -> None:
        """Create the generator for one run.

        Args:
            scenario: The run's settings. Only its seed is used; the scenario has
                already checked it.
        """
        self._seed = scenario.seed

    def draw_uniform(
        self, key: ColumnNames, salt: str, low: float = 0.0, high: float = 1.0
    ) -> Column:
        """Draw a number from `low` up to, but not including, `high`, each equally likely.

        Args:
            key: The column, or columns, that identify the record.
            salt: A label naming the choice, such as `"refund"`.
            low: The smallest value that can be drawn.
            high: The value the draws stay below.

        Returns:
            A `double` column expression.

        Raises:
            ValueError: If the key or the salt is empty, `low` or `high` is not
                finite (NaN or infinite), or `low` is not below `high`.
            TypeError: If a key column name or the salt is not a string.
        """
        # NaN fails every comparison, so it would pass the `low >= high` check.
        if not (math.isfinite(low) and math.isfinite(high)):
            raise ValueError(f"low and high must be finite, got low={low}, high={high}")
        if low >= high:
            raise ValueError(f"low must be below high, got low={low}, high={high}")
        unit_value = self._draw_unit(key, salt)
        # Rounding could push the very top draws up to `high`; the largest double
        # below `high` keeps them in range.
        return F.least(
            F.lit(low) + unit_value * F.lit(high - low),
            F.lit(math.nextafter(high, low)),
        )

    def draw_integer(self, key: ColumnNames, salt: str, low: int, high: int) -> Column:
        """Draw a whole number from `low` to `high`, both included, each equally likely.

        Args:
            key: The column, or columns, that identify the record.
            salt: A label naming the choice, such as `"refund_delay"`.
            low: The smallest value that can be drawn.
            high: The largest value that can be drawn.

        Returns:
            A `bigint` column expression.

        Raises:
            ValueError: If the key or the salt is empty, or `low` is above `high`.
            TypeError: If a key column name or the salt is not a string, or
                `low` or `high` is not a whole number.
        """
        if not (_is_whole_number(low) and _is_whole_number(high)):
            raise TypeError(
                f"low and high must be whole numbers, got low={low!r}, high={high!r}"
            )
        if low > high:
            raise ValueError(f"low must be at most high, got low={low}, high={high}")
        value_count = high - low + 1
        # Whole numbers only, so rounding can never fall outside the range.
        return self._draw_hash_bits(key, salt) % F.lit(value_count) + F.lit(low)

    def choose_weighted(
        self, key: ColumnNames, salt: str, weights: Mapping[str, float]
    ) -> Column:
        """Pick one of the keys of `weights`, in proportion to its weight.

        The choices are sorted first, so the order `weights` is written in
        doesn't change the picks.

        Args:
            key: The column, or columns, that identify the record.
            salt: A label naming the choice, such as `"decline_reason"`.
            weights: Each choice with its weight, above 0. The weights need not
                add up to 1 or 100.

        Returns:
            A column expression holding one of the choices.

        Raises:
            ValueError: If the key or the salt is empty, `weights` is empty, or a
                weight is not finite or not above 0.
            TypeError: If a key column name, the salt or a choice is not a string,
                or a weight is not a number.
        """
        _check_weights(weights)
        unit_value = self._draw_unit(key, salt)
        sorted_choices = sorted(weights)
        total_weight = sum(weights.values())
        upper_shares = list(
            itertools.accumulate(
                weights[choice] / total_weight for choice in sorted_choices
            )
        )
        # The last choice takes everything left over, so every row gets a choice.
        picked_choice = F.lit(sorted_choices[-1])
        for choice, upper_share in reversed(
            list(zip(sorted_choices[:-1], upper_shares, strict=False))
        ):
            picked_choice = F.when(
                unit_value < F.lit(upper_share), F.lit(choice)
            ).otherwise(picked_choice)
        if len(sorted_choices) > 1:
            return picked_choice
        # A single choice still goes through the hash, so a null key stops the job.
        return F.when(unit_value.isNotNull(), picked_choice)

    def draw_normal(
        self, key: ColumnNames, salt: str, mean: float, standard_deviation: float
    ) -> Column:
        """Draw a number from a normal (bell-shaped) distribution.

        Two independent uniform draws of the same key and salt are turned into
        a normal one with the Box-Muller method. The exponential of the result
        is log-normal, such as a merchant's size or a payment's amount.

        Args:
            key: The column, or columns, that identify the record.
            salt: A label naming the choice, such as `"merchant_size"`.
            mean: The distribution's mean.
            standard_deviation: The distribution's standard deviation, above 0.

        Returns:
            A `double` column expression.

        Raises:
            ValueError: If the key or the salt is empty, `mean` or
                `standard_deviation` is not finite, or `standard_deviation` is
                not above 0.
            TypeError: If a key column name or the salt is not a string.
        """
        # NaN fails every comparison, so it would pass the `<= 0` check.
        if not (math.isfinite(mean) and math.isfinite(standard_deviation)):
            raise ValueError(
                "mean and standard_deviation must be finite, "
                f"got mean={mean}, standard_deviation={standard_deviation}"
            )
        if standard_deviation <= 0:
            raise ValueError(
                f"standard_deviation must be above 0, got {standard_deviation}"
            )
        # 1 - unit is above 0, so its logarithm is always defined.
        radius = F.sqrt(F.lit(-2.0) * F.log(F.lit(1.0) - self._draw_unit(key, salt)))
        angle = F.lit(2 * math.pi) * self._draw_unit(key, salt, draw_number=1)
        return F.lit(mean) + F.lit(standard_deviation) * radius * F.cos(angle)

    def _draw_unit(self, key: ColumnNames, salt: str, draw_number: int = 0) -> Column:
        """Draw a number from 0 up to, but not including, 1.

        Args:
            key: The column, or columns, that identify the record.
            salt: A label naming the choice.
            draw_number: Which of several independent draws of the same key and
                salt this is; 0 for the first.

        Returns:
            A `double` column expression.
        """
        return self._draw_hash_bits(key, salt, draw_number) / F.lit(_HASH_RANGE)

    def _draw_hash_bits(
        self, key: ColumnNames, salt: str, draw_number: int = 0
    ) -> Column:
        """Hash the seed, the salt and the key columns, and keep 53 bits of the hash.

        A row with a null key column stops the job: Spark hashes every null to
        the same number, so those rows would all get the same value.

        Args:
            key: The column, or columns, that identify the record.
            salt: A label naming the choice.
            draw_number: Which of several independent draws of the same key and
                salt this is. A later draw hashes `<salt>#<draw_number>` in place
                of the salt; the first (0) hashes the salt alone, so it keeps the
                values of the draws made before this argument.

        Returns:
            A `bigint` column expression from 0 up to, but not including, 2**53.

        Raises:
            ValueError: If the key or the salt is empty.
            TypeError: If a key column name or the salt is not a string.
        """
        key_columns = _read_key_columns(key)
        _check_salt(salt)
        # Inside the salt text, so no key column value can stand in for it.
        hashed_salt = f"{salt}#{draw_number}" if draw_number else salt
        hash_value = F.xxhash64(F.lit(self._seed), F.lit(hashed_salt), *key_columns)
        hash_bits = hash_value.bitwiseAND(F.lit(_HASH_MASK))
        checked_bits = hash_bits
        for column_name in reversed(key_columns):
            error = F.raise_error(
                F.lit(f"key column {column_name} is null for salt {salt!r}")
            )
            checked_bits = F.when(F.col(column_name).isNull(), error).otherwise(
                checked_bits
            )
        return checked_bits


def _is_whole_number(value: object) -> bool:
    """Check that a value is a whole number; `True` and `False` don't count.

    Args:
        value: The value to check.

    Returns:
        True if `value` is an `int` and not a `bool`.
    """
    return isinstance(value, int) and not isinstance(value, bool)


def _check_weights(weights: Mapping[str, float]) -> None:
    """Check the choices and weights of a weighted choice.

    Args:
        weights: Each choice with its weight.

    Raises:
        ValueError: If `weights` is empty, or a weight is not finite (NaN or
            infinite) or not above 0.
        TypeError: If a choice is not a string, or a weight is not a number
            (`True` and `False` are rejected too).
    """
    if not weights:
        raise ValueError(f"weights must have at least one choice, got {dict(weights)}")
    for choice, weight in weights.items():
        if not isinstance(choice, str):
            raise TypeError(f"every choice must be a string, got {choice!r}")
        if isinstance(weight, bool) or not isinstance(weight, int | float):
            raise TypeError(f"every weight must be a number, got {choice!r}: {weight!r}")
        # NaN fails every comparison, so it would pass the `weight <= 0` check.
        if not math.isfinite(weight):
            raise ValueError(f"every weight must be finite, got {choice!r}: {weight}")
        if weight <= 0:
            raise ValueError(f"every weight must be above 0, got {choice!r}: {weight}")


def _read_key_columns(key: ColumnNames) -> list[str]:
    """Turn a key into a list of column names, checking it.

    Args:
        key: One column name, or a list of column names.

    Returns:
        The column names, in the order given.

    Raises:
        ValueError: If the key names no column.
        TypeError: If the key, or one of its column names, is not a string.
    """
    if isinstance(key, str):
        return [key]
    if not isinstance(key, Sequence):
        raise TypeError(f"key must be a column name or a list of them, got {key!r}")
    if not key:
        raise ValueError(f"key must name at least one column, got {list(key)}")
    for column_name in key:
        if not isinstance(column_name, str):
            raise TypeError(f"key column names must be strings, got {column_name!r}")
    return list(key)


def _check_salt(salt: str) -> None:
    """Check that the salt is a non-empty string.

    Args:
        salt: A label naming the choice.

    Raises:
        TypeError: If the salt is not a string.
        ValueError: If the salt is empty.
    """
    if not isinstance(salt, str):
        raise TypeError(f"salt must be a string, got {salt!r}")
    if not salt:
        raise ValueError("salt must not be empty")
