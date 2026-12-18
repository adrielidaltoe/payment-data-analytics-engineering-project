"""The changes format: what a merchant planner hands to the version builder.

A planner, such as the merchant timeline, turns its plans into **changes**:
one row per event in a merchant's life, holding only what that event sets, the
rest null. The version builder turns any changes into versions. Both sides
import this module and nothing from each other.
"""

from collections.abc import Mapping
from enum import StrEnum

import pyspark.sql.functions as F
from pyspark.sql import Column
from pyspark.sql.types import DataType, DateType, DoubleType, StringType, TimestampType


class ChangeKind(StrEnum):
    """What a change does, in the order changes at the same time are applied."""

    INITIAL_EXTRACT = "initial_extract"
    ONBOARDING = "onboarding"
    TIER_REVIEW = "tier_review"
    DRIFT_TIER_RAISE = "drift_tier_raise"
    CATEGORY_CHANGE = "category_change"
    NAME_CORRECTION = "name_correction"
    SUSPENSION = "suspension"
    CLOSURE = "closure"


class TierMove(StrEnum):
    """How a change moves the merchant's risk tier."""

    REVIEW = "review"
    """One step: to medium from low or high, from medium up or down by the draw."""

    RAISE = "raise"
    """One step up, capped at high; it needs no draw."""


FIRST_RECORD_KINDS = (ChangeKind.INITIAL_EXTRACT, ChangeKind.ONBOARDING)
"""The kinds of a merchant's first record, which sets all its attributes."""

CHANGE_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "updated_at": TimestampType(),
    "change_kind": StringType(),
    "legal_name": StringType(),
    "mcc": StringType(),
    "segment": StringType(),
    "risk_tier": StringType(),
    "status": StringType(),
    "account_manager_id": StringType(),
    "contact_email": StringType(),
    "onboarding_date": DateType(),
    "tier_move": StringType(),
    "tier_move_draw": DoubleType(),
}
"""The columns of the changes table, with their types.

`merchant_id`, `updated_at` and `change_kind` are set on every change. The
first record sets the attributes, with `risk_tier` as the starting tier. A tier
change sets `tier_move`, a `TierMove`, and for a review `tier_move_draw`, from
0 up to 1."""


def format_change_counts(label: str, count_by_kind: Mapping[str, int]) -> str:
    """Format a count of changes by kind as one report line.

    Args:
        label: What is counted, such as `changes without effect`.
        count_by_kind: The count of each `ChangeKind` value; a kind left out
            counts 0.

    Returns:
        A line such as `changes without effect: 3 (tier_review 1,
        drift_tier_raise 2)`: the total, then the kinds with a count, in
        `ChangeKind` order; only the total when it is 0.

    Raises:
        ValueError: If a key is not a `ChangeKind` value, or a count is negative.
    """
    known_kinds = {kind.value for kind in ChangeKind}
    unknown_kinds = sorted(set(count_by_kind) - known_kinds)
    if unknown_kinds:
        raise ValueError(f"unknown change kinds in {label}: {unknown_kinds}")
    negative_counts = {kind: count for kind, count in count_by_kind.items() if count < 0}
    if negative_counts:
        raise ValueError(f"negative counts in {label}: {negative_counts}")
    total_count = sum(count_by_kind.values())
    if total_count == 0:
        return f"{label}: 0"
    kind_counts = ", ".join(
        f"{kind.value} {count_by_kind[kind.value]}"
        for kind in ChangeKind
        if count_by_kind.get(kind.value, 0) > 0
    )
    return f"{label}: {total_count} ({kind_counts})"


def build_change_order() -> Column:
    """Build a version's position in `ChangeKind`, to order versions at the same time.

    For the steps that read the versions as of a date, such as the merchant
    days and the disputes' risk tier.

    Returns:
        An `int` column expression, from the `change_kind` column: 1 for the
        first kind. An unknown or null kind stops the job, naming the merchant:
        its versions could otherwise sort differently between runs.
    """
    change_kind = F.col("change_kind")
    position = F.array_position(
        F.array(*[F.lit(kind.value) for kind in ChangeKind]), change_kind
    )
    unknown_kind_message = F.concat(
        F.lit("unknown change_kind "),
        F.coalesce(change_kind, F.lit("null")),
        F.lit(" in a version of merchant "),
        F.coalesce(F.col("merchant_id"), F.lit("null")),
    )
    return (
        F.when(position.isNull() | (position == 0), F.raise_error(unknown_kind_message))
        .otherwise(position)
        .cast("int")
    )
