"""The changes format: what a merchant planner hands to the version builder.

A planner, such as the merchant timeline, turns its plans into **changes**:
one row per event in a merchant's life, holding only what that event sets, the
rest null. The version builder turns any changes into versions. Both sides
import this module and nothing from each other.
"""

from enum import StrEnum

from pyspark.sql.types import DataType, DateType, DoubleType, StringType, TimestampType


class ChangeKind(StrEnum):
    """What a change does, in the order changes at the same time are applied."""

    INITIAL_EXTRACT = "initial_extract"
    ONBOARDING = "onboarding"
    TIER_REVIEW = "tier_review"
    CATEGORY_CHANGE = "category_change"
    NAME_CORRECTION = "name_correction"
    CLOSURE = "closure"


class TierMove(StrEnum):
    """How a change moves the merchant's risk tier."""

    REVIEW = "review"
    """One step: to medium from low or high, from medium up or down by the draw."""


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
change sets `tier_move`, a `TierMove`, and `tier_move_draw`, from 0 up to 1."""
