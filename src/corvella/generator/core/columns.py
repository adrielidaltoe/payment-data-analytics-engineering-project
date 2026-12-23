"""Column expression helpers shared by several parts of the generator."""

from collections.abc import Callable, Mapping

import pyspark.sql.functions as F
from pyspark.sql import Column
from pyspark.sql.types import DecimalType

MONEY_TYPE = DecimalType(18, 2)
"""The type of every amount of money (SRC-C.7)."""


def evaluate_once(value: Column, build_expression: Callable[[Column], Column]) -> Column:
    """Build an expression that reads a value many times, with the value written once.

    Spark copies a column's whole expression wherever a filter reads it, so a
    formula that reads its input many times, applied to an input built the
    same way, makes a plan that grows with the product of the reads. Here the
    formula reads a lambda variable bound to `value`, as in
    `transform(array(value), v -> formula(v))[0]`, so `value` appears once.

    Example:
        batch_time = evaluate_once(F.col("event_ts"), build_batch_time)

    Args:
        value: The column the formula reads.
        build_expression: Builds the formula from a column standing for `value`.

    Returns:
        The formula's column expression, of its own type; for a null `value`,
        what the formula gives for a null.
    """
    return F.transform(F.array(value), build_expression)[0]


def map_values(key: Column, values: Mapping[str, str | int]) -> Column:
    """Map a column's values with a dict; a value not in the dict gives null.

    Example:
        action_slot = map_values(F.col("stage"), {"first_chargeback": 0})

    Args:
        key: The column to map, such as `stage`.
        values: The value for each key.

    Returns:
        A column expression of the values' type.
    """
    mapped = F.lit(None)
    for key_value, mapped_value in values.items():
        mapped = F.when(key == F.lit(key_value), F.lit(mapped_value)).otherwise(mapped)
    return mapped


def round_to_cent(amount: Column) -> Column:
    """Round a DECIMAL amount half up to the cent (SRC-C.7).

    Example:
        fee = round_to_cent(F.col("captured_amount") * F.lit(Decimal("0.029")))

    Args:
        amount: A `decimal` column expression.

    Returns:
        A `decimal(18,2)` column expression.
    """
    return F.round(amount, 2).cast(MONEY_TYPE)
