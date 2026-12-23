"""Column expression helpers shared by several parts of the generator."""

from collections.abc import Callable

import pyspark.sql.functions as F
from pyspark.sql import Column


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
