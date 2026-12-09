"""The versions of every merchant, built from its changes (SRC-9.1, SRC-9.7 to SRC-9.9).

`MerchantVersionBuilder` takes the changes the merchant planners build, one
row per event holding only what it sets (`merchant_changes.py`), and turns
them into versions: one row per merchant and change, with all the merchant's
attributes at that moment, as the KYC system's daily extract delivers them. It
knows nothing about how the changes were planned.
"""

from dataclasses import dataclass
from datetime import timedelta

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import DataType, DateType, StringType, TimestampType

from corvella.generator.business_rules.merchant_changes import (
    CHANGE_COLUMN_TYPES,
    FIRST_RECORD_KINDS,
    ChangeKind,
    TierMove,
)
from corvella.generator.business_rules.merchants import (
    RESERVE_RATE_BY_TIER,
    build_reserve_rate,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_type
from corvella.generator.core.count_report import CountReport, build_share_count_check
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

BACKDATED_SHARE = 0.02
"""Share of changes, other than first records, that reach the extract late (SRC-9.8)."""

BACKDATED_FIRST_DAY = 1
"""The fewest days a backdated change reaches the extract after taking effect."""

BACKDATED_LAST_DAY = 3
"""The most days a backdated change reaches the extract after taking effect."""

# RESERVE_RATE_BY_TIER lists the tiers from lowest to highest; the walk relies
# on that order.
RISK_TIERS = tuple(RESERVE_RATE_BY_TIER)
"""The risk tiers, from lowest to highest."""

VERSION_COLUMNS = (
    "merchant_id",
    "legal_name",
    "mcc",
    "segment",
    "risk_tier",
    "reserve_rate",
    "status",
    "account_manager_id",
    "contact_email",
    "onboarding_date",
    "updated_at",
    "extract_date",
    "change_kind",
)
"""The columns of a version: the SRC-9.2 columns, then the day whose daily
extract holds the row and the hidden kind of change."""

_CARRIED_COLUMNS = (
    "legal_name",
    "mcc",
    "segment",
    "status",
    "account_manager_id",
    "contact_email",
    "onboarding_date",
)
"""The attributes carried forward from the last change that set them."""

_MEDIUM_TIER_LEVEL = RISK_TIERS.index("medium")
"""The position of the medium tier in `RISK_TIERS`."""

_CHANGE_ORDER_COLUMN = "change_order"
"""Temporary column of a change's position in `ChangeKind`, to order ties."""

_STARTING_TIER_LEVEL_COLUMN = "starting_tier_level"
"""Temporary column of the first record's tier, as its position in `RISK_TIERS`."""

_TIER_LEVEL_COLUMN = "tier_level"
"""Temporary column of a version's tier, as its position in `RISK_TIERS`."""

_REPORT_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "updated_at": TimestampType(),
    "extract_date": DateType(),
    "change_kind": StringType(),
}
"""The columns of the versions table that the report reads, with their types."""


@dataclass(frozen=True)
class _VersionTotals:
    """The totals the versions report is built from.

    Attributes:
        later_change_count: Versions other than first records.
        backdated_change_count: Those of them whose extract date is late.
    """

    later_change_count: int
    backdated_change_count: int


class MerchantVersionBuilder:
    """Builds every version of every merchant from its changes.

    Example:
        version_builder = MerchantVersionBuilder(scenario, calendar)
        versions = version_builder.build_versions(changes)
    """

    def __init__(self, scenario: GenerationScenario, calendar: BusinessCalendar) -> None:
        """Create the version builder of one run.

        Args:
            scenario: The run's settings: payments start, for the initial
                extract, and the seed, for backdating.
            calendar: The business calendar, for the US Eastern date of a change.
        """
        self._scenario = scenario
        self._calendar = calendar
        self._random_values = RandomValueGenerator(scenario)

    def build_versions(self, changes: DataFrame) -> DataFrame:
        """Build one row per version of each merchant.

        Args:
            changes: One row per change, in the `CHANGE_COLUMN_TYPES` format.

        Returns:
            The columns of `VERSION_COLUMNS`. Spark computes nothing yet.

        Raises:
            KeyError: If `changes` lacks a column of `CHANGE_COLUMN_TYPES`.
            TypeError: If one of its columns has another type.
        """
        self._check_changes(changes)
        return (
            self._build_versions(changes)
            .transform(self._add_extract_dates)
            .select(*VERSION_COLUMNS)
        )

    def summarize_versions(self, versions: DataFrame) -> CountReport:
        """Count the backdated versions, next to what the scenario expects.

        It runs one Spark job: call it on the saved versions table, so the
        versions are not built again.

        Args:
            versions: The table `build_versions` returned.

        Returns:
            The "merchant versions report". A count out of its range is only
            flagged in it.

        Raises:
            KeyError: If `versions` lacks a column the report needs.
            TypeError: If one of those columns has another type.
        """
        for column_name, column_type in _REPORT_COLUMN_TYPES.items():
            check_column_type(versions, column_name, column_type)
        totals = self._count_versions(versions)
        return CountReport(
            title="merchant versions report",
            info_lines=(),
            count_checks=(
                build_share_count_check(
                    "backdated changes",
                    totals.backdated_change_count,
                    totals.later_change_count,
                    BACKDATED_SHARE,
                ),
            ),
        )

    def _count_versions(self, versions: DataFrame) -> _VersionTotals:
        """Count the versions other than first records, and the backdated ones.

        Args:
            versions: The table `build_versions` returned.

        Returns:
            The totals over all merchants.
        """
        eastern_date = self._calendar.get_eastern_date(F.col("updated_at"))
        is_later_change = ~_is_first_record()
        is_backdated = is_later_change & (F.col("extract_date") != eastern_date)
        totals = versions.agg(
            F.count(F.when(is_later_change, True)).alias("later_changes"),
            F.count(F.when(is_backdated, True)).alias("backdated_changes"),
        ).collect()[0]
        return _VersionTotals(
            later_change_count=int(totals["later_changes"]),
            backdated_change_count=int(totals["backdated_changes"]),
        )

    def _check_changes(self, changes: DataFrame) -> None:
        """Check that `changes` has every column of `CHANGE_COLUMN_TYPES`, with its type.

        Args:
            changes: The table passed to `build_versions`.

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
        """
        for column_name, column_type in CHANGE_COLUMN_TYPES.items():
            check_column_type(changes, column_name, column_type)

    def _build_versions(self, changes: DataFrame) -> DataFrame:
        """Turn the changes into versions, carrying every attribute forward.

        Each merchant's changes are sorted by `updated_at`, ties in `ChangeKind`
        order. An attribute keeps its last value set. The tier is a walk: it
        starts at the first record's tier, and each tier move changes it (see
        `TierMove`). The reserve rate follows the tier.

        Values the builder can't use stop the job when Spark computes the
        versions: an unknown `change_kind`, a first record without a known
        `risk_tier`, a later change setting `risk_tier`, and a tier move that is
        unknown or has no draw.

        Args:
            changes: One row per change, holding only what it sets.

        Returns:
            One row per change, with all the merchant's attributes.
        """
        unknown_kind_message = F.concat(
            F.lit("unknown change kind: "),
            F.coalesce(F.col("change_kind"), F.lit("null")),
        )
        change_order = F.raise_error(unknown_kind_message)
        for position, change_kind in reversed(list(enumerate(ChangeKind))):
            change_order = F.when(
                F.col("change_kind") == change_kind.value, F.lit(position)
            ).otherwise(change_order)
        history = (
            Window.partitionBy("merchant_id")
            .orderBy("updated_at", _CHANGE_ORDER_COLUMN)
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        tier_moves = F.collect_list(
            F.when(
                F.col("tier_move").isNotNull(),
                F.struct("tier_move", "tier_move_draw"),
            )
        ).over(history)
        tier_level = F.aggregate(
            tier_moves,
            F.last(_STARTING_TIER_LEVEL_COLUMN, ignorenulls=True).over(history),
            _apply_tier_move,
        )
        return (
            changes.withColumn(_CHANGE_ORDER_COLUMN, change_order)
            .withColumn(_STARTING_TIER_LEVEL_COLUMN, _build_starting_tier_level())
            .select(
                "merchant_id",
                "updated_at",
                "change_kind",
                *[
                    F.last(column_name, ignorenulls=True).over(history).alias(column_name)
                    for column_name in _CARRIED_COLUMNS
                ],
                tier_level.alias(_TIER_LEVEL_COLUMN),
            )
            .withColumn(
                "risk_tier",
                F.element_at(
                    F.array(*[F.lit(tier) for tier in RISK_TIERS]),
                    F.col(_TIER_LEVEL_COLUMN) + 1,
                ),
            )
            .withColumn("reserve_rate", build_reserve_rate(F.col("risk_tier")))
            .drop(_TIER_LEVEL_COLUMN)
        )

    def _add_extract_dates(self, versions: DataFrame) -> DataFrame:
        """Add the day whose extract holds each version (SRC-9.7 to SRC-9.9).

        It is the US Eastern date of `updated_at`; the day before payments
        start for the initial extract; and 1 to 3 days later for the
        `BACKDATED_SHARE` of the other changes that are backdated.

        Args:
            versions: The versions, with `updated_at` and `change_kind`.

        Returns:
            `versions` with `extract_date`.
        """
        change_key = ["merchant_id", "change_kind", "updated_at"]
        is_backdated = ~_is_first_record() & (
            self._random_values.draw_uniform(change_key, "merchant_backdated")
            < BACKDATED_SHARE
        )
        days_late = self._random_values.draw_integer(
            change_key, "merchant_days_late", BACKDATED_FIRST_DAY, BACKDATED_LAST_DAY
        )
        eastern_date = self._calendar.get_eastern_date(F.col("updated_at"))
        extract_date = (
            F.when(
                F.col("change_kind") == ChangeKind.INITIAL_EXTRACT.value,
                F.lit(self._scenario.payments_start - timedelta(days=1)),
            )
            .when(is_backdated, F.date_add(eastern_date, days_late.cast("int")))
            .otherwise(eastern_date)
        )
        return versions.withColumn("extract_date", extract_date)


def _is_first_record() -> Column:
    """Check whether a change is a merchant's first record.

    Returns:
        A `boolean` column expression, from the `change_kind` column.
    """
    return F.col("change_kind").isin(*[kind.value for kind in FIRST_RECORD_KINDS])


def _build_starting_tier_level() -> Column:
    """Build the starting tier of a first record, as its position in `RISK_TIERS`.

    Only a first record sets `risk_tier`; the later tiers come from the walk.

    Returns:
        An `int` column expression, from the `change_kind` and `risk_tier`
        columns: the tier's position for a first record, null for the other
        changes. A first record without a known tier, or another change
        setting one, stops the job.
    """
    risk_tier = F.col("risk_tier")
    tier_position = F.array_position(
        F.array(*[F.lit(tier) for tier in RISK_TIERS]), risk_tier
    )
    unknown_tier_message = F.concat(
        F.lit("unknown starting risk tier: "), F.coalesce(risk_tier, F.lit("null"))
    )
    later_tier_message = F.concat(
        F.lit("only a first record sets risk_tier, got it on a "),
        F.col("change_kind"),
    )
    return (
        F.when(
            _is_first_record(),
            F.when(tier_position > 0, (tier_position - 1).cast("int")).otherwise(
                F.raise_error(unknown_tier_message)
            ),
        )
        .when(risk_tier.isNotNull(), F.raise_error(later_tier_message))
        .cast("int")
    )


def _apply_tier_move(tier_level: Column, tier_move: Column) -> Column:
    """Apply one tier move to a tier level.

    Args:
        tier_level: The tier's position in `RISK_TIERS`.
        tier_move: A struct of the change's `tier_move` and `tier_move_draw`.

    Returns:
        The new tier level. An unknown move, or a move without a draw, stops
        the job.
    """
    move = tier_move["tier_move"]
    draw = tier_move["tier_move_draw"]
    unknown_move_message = F.concat(
        F.lit("unknown tier move: "), F.coalesce(move, F.lit("null"))
    )
    missing_draw_message = F.concat(F.lit("tier move without a draw: "), move)
    return (
        F.when(draw.isNull(), F.raise_error(missing_draw_message))
        .when(move == TierMove.REVIEW.value, _move_tier_level(tier_level, draw))
        .otherwise(F.raise_error(unknown_move_message))
    )


def _move_tier_level(tier_level: Column, direction_draw: Column) -> Column:
    """Move a tier level one step at a review.

    Args:
        tier_level: The tier's position in `RISK_TIERS`.
        direction_draw: The review's draw, from 0 up to 1.

    Returns:
        Medium from low or high; from medium, high if the draw is below 0.5,
        low otherwise.
    """
    medium = F.lit(_MEDIUM_TIER_LEVEL)
    return (
        F.when(tier_level != medium, medium)
        .when(direction_draw < 0.5, F.lit(_MEDIUM_TIER_LEVEL + 1))
        .otherwise(F.lit(_MEDIUM_TIER_LEVEL - 1))
    )
