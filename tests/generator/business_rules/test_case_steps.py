from datetime import UTC, datetime

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.business_rules.case_steps import CaseStepScheduler
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

OPENED_TS = datetime(2026, 8, 17, 14, tzinfo=UTC)
"""A Monday's first dispute batch, 10:00 US Eastern."""


def collect_notified(
    rounds: DataFrame, scheduler: CaseStepScheduler
) -> dict[str, datetime]:
    """Return each dispute's notification time from `scheduler`."""
    notified = scheduler.add_notified(rounds, F.lit(True), "opened_ts")
    return {
        row["dispute_id"]: row["merchant_notified_ts"]
        for row in notified.select("dispute_id", "merchant_notified_ts").collect()
    }


class TestCaseStepScheduler:
    """Tests of CaseStepScheduler that the rounds' builders don't cover."""

    def test_add_notified_salt_prefix_changes_draws(
        self,
        spark: SparkSession,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
    ) -> None:
        """SRC-C.4: the same prefix gives the same notification times, and
        another prefix draws its own, so a later round never reuses the first
        round's draws."""
        rounds = spark.range(1_000).select(
            F.concat(F.lit("dsp_"), F.col("id").cast("string")).alias("dispute_id"),
            F.lit(OPENED_TS).alias("opened_ts"),
        )
        random_values = RandomValueGenerator(month_scenario)

        first_round = collect_notified(
            rounds, CaseStepScheduler(random_values, month_calendar, "")
        )
        first_round_again = collect_notified(
            rounds, CaseStepScheduler(random_values, month_calendar, "")
        )
        later_round = collect_notified(
            rounds, CaseStepScheduler(random_values, month_calendar, "pre_arbitration_")
        )

        assert first_round == first_round_again
        changed_count = sum(
            1
            for dispute_id, notified_ts in first_round.items()
            if later_round[dispute_id] != notified_ts
        )
        assert changed_count > 990
