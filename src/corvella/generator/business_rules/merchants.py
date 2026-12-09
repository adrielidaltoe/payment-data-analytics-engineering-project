"""The merchants of the history: who they are when they go live (SRC-9.3, SRC-9.4).

`MerchantPopulation` builds one row per merchant: when it went live, its
segment and category, its starting risk tier and reserve, its account manager,
name and contact, and a hidden size weight that sets its share of the payments.
What happens to the merchants later (tier reviews, closures, drift) is planned
from this table by the merchant timeline. `pick_merchants` is shared by the
planners that pick a fixed number of merchants for a rare change.
"""

from collections.abc import Sequence
from datetime import date
from decimal import Decimal

import pyspark.sql.functions as F
from dateutil.relativedelta import relativedelta
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql.types import DataType, DateType, DecimalType, DoubleType, StringType

from corvella.generator.core.identifiers import IdFactory, NumberedPrefix
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.reference.seed_reader import MerchantCategory
from corvella.generator.scenario import GenerationScenario

FULL_SCALE_MERCHANTS_AT_START = 30_000
"""Merchants live when payments start, at Corvella Pay's real size (300 at 1%)."""

FULL_SCALE_NEW_MERCHANTS_PER_DAY = 100
"""Merchants onboarded a day, at Corvella Pay's real size (business context)."""

ESTABLISHED_MERCHANT_YEARS = 3
"""The merchants live when payments start were onboarded over this many years before."""

SEGMENT_SHARES = {"ecommerce": 40, "subscriptions": 20, "restaurants": 20, "retail": 20}
"""Share of merchants in each segment, in percent (SRC-9.3)."""

STARTING_TIER_SHARES = {"medium": 80, "low": 10, "high": 10}
"""Share of merchants starting at each risk tier, in percent (SRC-9.4)."""

RESERVE_RATE_BY_TIER = {
    "low": Decimal("0.0000"),
    "medium": Decimal("0.0500"),
    "high": Decimal("0.1000"),
}
"""Share of sales held in reserve at each risk tier (SRC-9.4)."""

ACCOUNT_MANAGER_COUNT = 20
"""Merchant Success managers, `acm_001` to `acm_020`, whatever the scale (SRC-9.3)."""

SIZE_SPREAD = 1.28
"""Standard deviation of the log of the size weight. With it, the largest 10% of
merchants hold about half the total weight, so half the payments (SRC-9.3)."""

NAME_WORDS = (
    "Beacon",
    "Bluebird",
    "Cedar",
    "Copper",
    "Evergreen",
    "Golden",
    "Granite",
    "Harbor",
    "Horizon",
    "Juniper",
    "Lakeside",
    "Maple",
    "Meadow",
    "Northwind",
    "Pioneer",
    "Redwood",
    "Riverside",
    "Silver",
    "Summit",
    "Willow",
)
"""First word of a legal name."""

NAME_NOUNS_BY_SEGMENT = {
    "ecommerce": ("Apparel", "Boutique", "Gadgets", "Outfitters", "Supply"),
    "subscriptions": ("Club", "Fitness", "Media", "Software", "Streaming"),
    "restaurants": ("Bakery", "Bistro", "Cafe", "Grill", "Kitchen"),
    "retail": ("Goods", "Grocers", "Market", "Pet Shop", "Pharmacy"),
}
"""Second word of a legal name, fitting the merchant's segment."""

NAME_SUFFIXES = ("Co.", "Inc.", "LLC")
"""Last word of a legal name."""

MERCHANT_COLUMN_TYPES: dict[str, DataType] = {
    "merchant_id": StringType(),
    "onboarding_date": DateType(),
    "segment": StringType(),
    "mcc": StringType(),
    "starting_risk_tier": StringType(),
    "starting_reserve_rate": DecimalType(5, 4),
    "account_manager_id": StringType(),
    "legal_name": StringType(),
    "contact_email": StringType(),
    "size_weight": DoubleType(),
}
"""The columns of the merchants table, in order, with their Spark types."""

MERCHANT_COLUMNS = tuple(MERCHANT_COLUMN_TYPES)
"""The columns of the merchants table, in order."""

_DRAW_INDEX_COLUMN = "merchant_draw_index"
"""Temporary column numbering the merchants in the order their dates are drawn."""

_MERCHANT_NUMBER_COLUMN = "merchant_number"
"""Temporary column of each merchant's number, in onboarding order."""

_PICK_DRAW_COLUMN = "pick_draw"
"""Temporary column of the draw that picks merchants for a rare change."""


class MerchantPopulation:
    """Builds the merchants of one run, as they are when they go live.

    Example:
        population = MerchantPopulation(scenario, seeds.get_merchant_categories())
        merchants = population.build_merchants(spark)
    """

    def __init__(
        self,
        scenario: GenerationScenario,
        merchant_categories: Sequence[MerchantCategory],
    ) -> None:
        """Create the population of one run.

        Args:
            scenario: The run's settings: its window, scale and seed.
            merchant_categories: The `merchant_categories` seed's rows.

        Raises:
            ValueError: If a category's segment is not one of `SEGMENT_SHARES`,
                a segment has no category, or the scale gives more merchants
                than `mer_` IDs hold.
        """
        self._scenario = scenario
        self._mccs_by_segment = group_mccs_by_segment(merchant_categories)
        self._random_values = RandomValueGenerator(scenario)
        self._id_factory = IdFactory()
        largest_number = 10**NumberedPrefix.MERCHANT.width - 1
        merchant_count = self.count_merchants_at_start() + self.count_new_merchants()
        if merchant_count > largest_number:
            raise ValueError(
                f"scale {scenario.scale} gives {merchant_count:,} merchants; "
                f"mer_ IDs hold at most {largest_number}"
            )

    def count_merchants_at_start(self) -> int:
        """Count the merchants already live when payments start (300 at 1%)."""
        return self._scenario.scale_count(FULL_SCALE_MERCHANTS_AT_START)

    def count_new_merchants(self) -> int:
        """Count the merchants onboarded once payments start (850 at 1%).

        About one a day at 1%, over the days from `payments_start` to `end_date`.
        """
        return self._scenario.scale_count(
            FULL_SCALE_NEW_MERCHANTS_PER_DAY * self._count_payment_days()
        )

    def build_merchants(self, spark: SparkSession) -> DataFrame:
        """Build one row per merchant, numbered in onboarding order.

        Args:
            spark: The session to build the table on.

        Returns:
            The columns of `MERCHANT_COLUMNS`. Spark computes nothing yet.
        """
        return (
            self._build_onboarding_dates(spark)
            .transform(self._add_merchant_ids)
            .transform(self._add_segment_and_mcc)
            .transform(self._add_starting_risk_tier)
            .transform(self._add_account_manager_and_contact)
            .transform(self._add_size_weight)
            .select(*MERCHANT_COLUMNS)
        )

    def _count_payment_days(self) -> int:
        """Count the days from `payments_start` to `end_date`, both included."""
        return (self._scenario.end_date - self._scenario.payments_start).days + 1

    def _build_onboarding_dates(self, spark: SparkSession) -> DataFrame:
        """Draw each merchant's onboarding date, each day of its period equally likely.

        The merchants live at the start get a day in the
        `ESTABLISHED_MERCHANT_YEARS` before `payments_start`; the new ones a day
        from `payments_start` to `end_date`.

        Args:
            spark: The session to build the table on.

        Returns:
            One row per merchant, with its draw index and `onboarding_date`.
        """
        payments_start = self._scenario.payments_start
        established_start = payments_start - relativedelta(
            years=ESTABLISHED_MERCHANT_YEARS
        )
        established_days = (payments_start - established_start).days
        merchants_at_start = self.count_merchants_at_start()
        merchant_count = merchants_at_start + self.count_new_merchants()
        established_day = self._random_values.draw_integer(
            _DRAW_INDEX_COLUMN, "merchant_established_day", 0, established_days - 1
        )
        new_day = self._random_values.draw_integer(
            _DRAW_INDEX_COLUMN,
            "merchant_onboarding_day",
            0,
            self._count_payment_days() - 1,
        )
        is_established = F.col(_DRAW_INDEX_COLUMN) <= merchants_at_start
        onboarding_date = F.when(
            is_established, _add_days(established_start, established_day)
        ).otherwise(_add_days(payments_start, new_day))
        return (
            spark.range(1, merchant_count + 1)
            .select(F.col("id").alias(_DRAW_INDEX_COLUMN))
            .withColumn("onboarding_date", onboarding_date)
        )

    def _add_merchant_ids(self, merchants: DataFrame) -> DataFrame:
        """Number the merchants by onboarding date and build their IDs.

        Merchants onboarded the same day are ordered by their draw index, so
        the numbers are the same on every run.

        Args:
            merchants: The merchants with their draw index and onboarding date.

        Returns:
            `merchants` with `merchant_id`, without the draw index.
        """
        # One sorted order across all rows is what numbering needs, so Spark
        # moves them to a single partition. That is safe: the constructor caps
        # the table at the 99,999 merchants that mer_ IDs hold.
        onboarding_order = Window.orderBy("onboarding_date", _DRAW_INDEX_COLUMN)
        merchant_number = F.col(_MERCHANT_NUMBER_COLUMN)
        return (
            merchants.withColumn(
                _MERCHANT_NUMBER_COLUMN, F.row_number().over(onboarding_order)
            )
            .withColumn(
                "merchant_id",
                self._id_factory.build_numbered_id(
                    NumberedPrefix.MERCHANT, merchant_number
                ),
            )
            .drop(_DRAW_INDEX_COLUMN, _MERCHANT_NUMBER_COLUMN)
        )

    def _add_segment_and_mcc(self, merchants: DataFrame) -> DataFrame:
        """Draw each merchant's segment, then an MCC of that segment.

        Args:
            merchants: The merchants with their `merchant_id`.

        Returns:
            `merchants` with `segment` and `mcc`.
        """
        segment = F.col("segment")
        mcc = F.lit(None).cast("string")
        for segment_name, segment_mccs in self._mccs_by_segment.items():
            segment_mcc = self._random_values.choose_weighted(
                "merchant_id", "merchant_mcc", dict.fromkeys(segment_mccs, 1)
            )
            mcc = F.when(segment == segment_name, segment_mcc).otherwise(mcc)
        return merchants.withColumn(
            "segment",
            self._random_values.choose_weighted(
                "merchant_id", "merchant_segment", SEGMENT_SHARES
            ),
        ).withColumn("mcc", mcc)

    def _add_starting_risk_tier(self, merchants: DataFrame) -> DataFrame:
        """Draw each merchant's starting risk tier and add its reserve rate.

        Args:
            merchants: The merchants with their `merchant_id`.

        Returns:
            `merchants` with `starting_risk_tier` and `starting_reserve_rate`.
        """
        return merchants.withColumn(
            "starting_risk_tier",
            self._random_values.choose_weighted(
                "merchant_id", "merchant_starting_tier", STARTING_TIER_SHARES
            ),
        ).withColumn(
            "starting_reserve_rate", build_reserve_rate(F.col("starting_risk_tier"))
        )

    def _add_account_manager_and_contact(self, merchants: DataFrame) -> DataFrame:
        """Draw each merchant's account manager and legal name, and build its email.

        Args:
            merchants: The merchants with `merchant_id` and `segment`.

        Returns:
            `merchants` with `account_manager_id`, `legal_name` and
            `contact_email`.
        """
        manager_number = self._random_values.draw_integer(
            "merchant_id", "merchant_account_manager", 1, ACCOUNT_MANAGER_COUNT
        )
        # The digits of the ID, such as 00412 in mer_00412.
        merchant_digits = F.substring_index(F.col("merchant_id"), "_", -1)
        return (
            merchants.withColumn(
                "account_manager_id",
                self._id_factory.build_numbered_id(
                    NumberedPrefix.ACCOUNT_MANAGER, manager_number
                ),
            )
            .withColumn("legal_name", self._build_legal_name())
            .withColumn(
                "contact_email",
                F.concat(F.lit("owner_"), merchant_digits, F.lit("@example.com")),
            )
        )

    def _add_size_weight(self, merchants: DataFrame) -> DataFrame:
        """Draw each merchant's size weight, a log-normal number.

        Args:
            merchants: The merchants with their `merchant_id`.

        Returns:
            `merchants` with `size_weight`, above 0.
        """
        log_size = self._random_values.draw_normal(
            "merchant_id", "merchant_size", 0.0, SIZE_SPREAD
        )
        return merchants.withColumn("size_weight", F.exp(log_size))

    def _build_legal_name(self) -> Column:
        """Build a legal name: a word, a noun of the segment and a suffix.

        Returns:
            A `string` column expression, such as `Summit Market LLC`.
        """
        segment = F.col("segment")
        noun = F.lit(None).cast("string")
        for segment_name, segment_nouns in NAME_NOUNS_BY_SEGMENT.items():
            noun = F.when(
                segment == segment_name,
                self._pick_word("merchant_name_noun", segment_nouns),
            ).otherwise(noun)
        return F.concat_ws(
            " ",
            self._pick_word("merchant_name_word", NAME_WORDS),
            noun,
            self._pick_word("merchant_name_suffix", NAME_SUFFIXES),
        )

    def _pick_word(self, salt: str, words: Sequence[str]) -> Column:
        """Pick one of `words`, each equally likely, keyed on the merchant ID.

        Args:
            salt: A label naming the choice.
            words: The words to pick from.

        Returns:
            A `string` column expression.
        """
        position = self._random_values.draw_integer("merchant_id", salt, 1, len(words))
        return F.element_at(
            F.array(*[F.lit(word) for word in words]), position.cast("int")
        )


def group_mccs_by_segment(
    merchant_categories: Sequence[MerchantCategory],
) -> dict[str, list[str]]:
    """Group the seed's MCCs by segment, checking every segment has some.

    Args:
        merchant_categories: The `merchant_categories` seed's rows.

    Returns:
        The MCCs of each segment of `SEGMENT_SHARES`, in seed order.

    Raises:
        ValueError: If a category's segment is not one of `SEGMENT_SHARES`, or a
            segment has no category.
    """
    mccs_by_segment: dict[str, list[str]] = {segment: [] for segment in SEGMENT_SHARES}
    for category in merchant_categories:
        if category.segment not in mccs_by_segment:
            raise ValueError(
                f"merchant category {category.mcc} has segment {category.segment!r}, "
                f"not one of {sorted(SEGMENT_SHARES)}"
            )
        mccs_by_segment[category.segment].append(category.mcc)
    for segment, segment_mccs in mccs_by_segment.items():
        if not segment_mccs:
            raise ValueError(f"segment {segment!r} has no merchant category in the seed")
    return mccs_by_segment


def build_reserve_rate(risk_tier: Column) -> Column:
    """Build the reserve rate of a risk tier (SRC-9.4).

    Args:
        risk_tier: Column of risk tiers, `low`, `medium` or `high`.

    Returns:
        A `decimal(5,4)` column expression; null for any other tier.
    """
    reserve_rate = F.lit(None).cast("decimal(5,4)")
    for tier_name, tier_reserve_rate in RESERVE_RATE_BY_TIER.items():
        reserve_rate = F.when(
            risk_tier == tier_name, F.lit(tier_reserve_rate).cast("decimal(5,4)")
        ).otherwise(reserve_rate)
    return reserve_rate


def pick_merchants(
    merchant_plans: DataFrame,
    random_values: RandomValueGenerator,
    change_date: Column,
    is_eligible: Column,
    date_column: str,
    merchant_count: int,
) -> DataFrame:
    """Pick up to `merchant_count` eligible merchants for a rare change, by lowest draw.

    Each eligible merchant gets a random number from its merchant ID and
    `date_column`, the same on every run; the merchants with the lowest ones
    are picked, the merchant ID breaking ties. Exactly `merchant_count` are
    picked when enough are eligible; the planner's report checks it.

    Args:
        merchant_plans: The merchants, one row each, with `merchant_id`.
        random_values: The run's random value generator.
        change_date: The day each merchant would change.
        is_eligible: Whether each merchant can have the change.
        date_column: The name of the column to add. It also names the draw, so
            each kind of pick needs its own name, or two picks would choose
            the same merchants.
        merchant_count: How many merchants to pick at most.

    Returns:
        `merchant_plans` with `date_column`: `change_date` for the picked
        merchants, null for the others.
    """
    # The draw and the merchant ID give one total order, so the pick is the
    # same on every run.
    picked = (
        merchant_plans.where(is_eligible)
        .withColumn(date_column, change_date)
        .withColumn(
            _PICK_DRAW_COLUMN,
            random_values.draw_uniform("merchant_id", f"pick_{date_column}"),
        )
        .orderBy(_PICK_DRAW_COLUMN, "merchant_id")
        .limit(merchant_count)
        .select("merchant_id", date_column)
    )
    return merchant_plans.join(picked, "merchant_id", "left")


def _add_days(start: date, day_offset: Column) -> Column:
    """Add a column of whole days to a fixed date.

    Args:
        start: The first date.
        day_offset: A column of days to add, from 0.

    Returns:
        A `date` column expression.
    """
    return F.date_add(F.lit(start), day_offset.cast("int"))
