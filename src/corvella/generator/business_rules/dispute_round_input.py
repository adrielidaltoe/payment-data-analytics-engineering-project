"""The dispute rounds joined to their disputes, for the steps built from them.

The dispute notifications (Source 6), the case actions (Source 8) and the
merchant balances read the `dispute_rounds` table, one row per dispute and
round, and take some columns from the round's dispute, such as its sequence
number for the IDs or its merchant. All stop the Spark job on a round that is
not valid rather than drop it, so a lost row never goes unnoticed (task 27,
decision C1). It sits with the business rules so the balances can use it
without reading from a later step (task 28, decision E1).
"""

from collections.abc import Mapping

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import DataType

from corvella.generator.business_rules.dispute_rounds import (
    AUTO_ACCEPTED_OUTCOME,
    EXPIRED_OUTCOME,
    FIRST_CHARGEBACK_STAGE,
    LOST_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    WON_OUTCOME,
)
from corvella.generator.business_rules.later_rounds import (
    ARBITRATION_STAGE,
    PRE_ARBITRATION_STAGE,
)
from corvella.generator.core.checks import check_column_types

KNOWN_STAGES = (FIRST_CHARGEBACK_STAGE, PRE_ARBITRATION_STAGE, ARBITRATION_STAGE)
"""Every stage a round can have, in the order the rounds happen."""

KNOWN_OUTCOMES = (
    AUTO_ACCEPTED_OUTCOME,
    MERCHANT_ACCEPTED_OUTCOME,
    EXPIRED_OUTCOME,
    WON_OUTCOME,
    LOST_OUTCOME,
)
"""Every outcome a round can have."""

_HAS_DISPUTE_COLUMN = "has_dispute"
"""Temporary column: true when the round's dispute is in the disputes table."""


def join_rounds_to_disputes(
    dispute_rounds: DataFrame,
    disputes: DataFrame,
    round_column_types: Mapping[str, DataType],
    dispute_column_types: Mapping[str, DataType],
    is_outcome_checked: bool,
) -> DataFrame:
    """Join each round to its dispute, stopping the job on a round not valid.

    The check is a filter on the joined rounds, which Spark keeps even in a
    count, so an invalid round stops the job before any row is built from it.
    Inside a built column, the check was copied into every filter pushed down
    on it, and the plan grew until the driver ran out of memory (task 26,
    decision D1).

    Example:
        rounds = join_rounds_to_disputes(
            dispute_rounds, disputes, round_types, dispute_types, False
        )

    Args:
        dispute_rounds: The rounds, one row per dispute and round.
        disputes: The disputes, one row per dispute.
        round_column_types: The round columns to keep, with their types;
            `dispute_id` and `stage` among them, and `outcome` if it is checked.
        dispute_column_types: The dispute columns to keep, with their types;
            `dispute_id` among them.
        is_outcome_checked: Whether a round's outcome must be a known one.

    Returns:
        One row per round, with the round columns, then the dispute columns
        other than `dispute_id`. The Spark job stops, naming the dispute, if a
        round's dispute is not in `disputes`, its stage is not a known one, or,
        if checked, its outcome is not.

    Raises:
        KeyError: If a column the join or the check needs is not among the
            columns to keep, or a table lacks a column to keep.
        TypeError: If one of those columns has another type.
    """
    needed_round_columns = ["dispute_id", "stage"]
    if is_outcome_checked:
        needed_round_columns.append("outcome")
    for column_name in needed_round_columns:
        if column_name not in round_column_types:
            raise KeyError(
                f"round_column_types must include {column_name}, which the round "
                f"check reads; it has {list(round_column_types)}"
            )
    if "dispute_id" not in dispute_column_types:
        raise KeyError(
            "dispute_column_types must include dispute_id, the join key; it has "
            f"{list(dispute_column_types)}"
        )
    check_column_types(dispute_rounds, round_column_types)
    check_column_types(disputes, dispute_column_types)
    joined_rounds = dispute_rounds.select(*round_column_types).join(
        disputes.select(*dispute_column_types, F.lit(True).alias(_HAS_DISPUTE_COLUMN)),
        "dispute_id",
        "left",
    )
    return joined_rounds.where(_build_round_check(is_outcome_checked)).drop(
        _HAS_DISPUTE_COLUMN
    )


def _build_round_check(is_outcome_checked: bool) -> Column:
    """Build the filter that stops the job on a round that is not valid.

    Args:
        is_outcome_checked: Whether a round's outcome must be a known one.

    Returns:
        A `boolean` column expression, true for a valid round. The job stops,
        naming the dispute, if the round's dispute is not in the disputes, its
        stage is not a known one, or, if checked, its outcome is not.
    """
    dispute_id = F.coalesce(F.col("dispute_id"), F.lit("null"))
    missing_dispute_message = F.concat(
        F.lit("round of dispute "), dispute_id, F.lit(" has no dispute in disputes")
    )
    check = F.when(
        F.col(_HAS_DISPUTE_COLUMN).isNull(), F.raise_error(missing_dispute_message)
    ).when(
        ~F.col("stage").isin(*KNOWN_STAGES) | F.col("stage").isNull(),
        F.raise_error(_build_unknown_value_message("stage", KNOWN_STAGES)),
    )
    if is_outcome_checked:
        check = check.when(
            ~F.col("outcome").isin(*KNOWN_OUTCOMES) | F.col("outcome").isNull(),
            F.raise_error(_build_unknown_value_message("outcome", KNOWN_OUTCOMES)),
        )
    return check.otherwise(F.lit(True))


def _build_unknown_value_message(
    column_name: str, known_values: tuple[str, ...]
) -> Column:
    """Build the message of a round whose column holds an unknown value.

    Args:
        column_name: The column checked, such as `stage`.
        known_values: The values it may hold.

    Returns:
        A `string` column expression, such as "round of dispute dsp_1 has stage
        'final', not one of [...]".
    """
    return F.concat(
        F.lit("round of dispute "),
        F.coalesce(F.col("dispute_id"), F.lit("null")),
        F.lit(f" has {column_name} '"),
        F.coalesce(F.col(column_name), F.lit("null")),
        F.lit(f"', not one of {sorted(known_values)}"),
    )
