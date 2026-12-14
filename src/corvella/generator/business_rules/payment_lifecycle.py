"""What happens to each payment after its authorization, from path to settlement.

`build_payment_paths` runs the four payment path steps in order on the
payments of one sale month: the path assigner, then captures, voids and
settlement. `summarize_payment_paths` checks the result and gathers the
steps' reports. This module imports the steps; nothing imports it.
"""

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from corvella.generator.business_rules.captures import CaptureBuilder
from corvella.generator.business_rules.payment_path_format import (
    HIDDEN_PATH_COLUMNS,
    PAYMENT_PATH_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.business_rules.payment_paths import PaymentPathAssigner
from corvella.generator.business_rules.settlement import SettlementBuilder
from corvella.generator.business_rules.voids import VoidBuilder
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import (
    CountReport,
    build_exact_count_check,
    check_count_matches,
)
from corvella.generator.scenario import GenerationScenario


def build_payment_paths(
    payments: DataFrame, scenario: GenerationScenario, calendar: BusinessCalendar
) -> DataFrame:
    """Add each payment's path, capture, void and settlement (SRC-G.1).

    Args:
        payments: The table `PaymentBuilder.build_payments` returned.
        scenario: The run's settings.
        calendar: The calendar, for Eastern times and business days.

    Returns:
        The columns of `PAYMENT_PATH_COLUMN_TYPES`, in order, one row per
        payment. Spark computes nothing yet.

    Raises:
        KeyError: If `payments` lacks a column a step reads.
        TypeError: If one of those columns has another type.
    """
    payments_with_paths = PaymentPathAssigner(scenario).assign_paths(payments)
    payments_with_captures = CaptureBuilder(scenario, calendar).build_captures(
        payments_with_paths
    )
    payments_with_voids = VoidBuilder(scenario, calendar).build_voids(
        payments_with_captures
    )
    settled_payments = SettlementBuilder(scenario, calendar).build_settlement(
        payments_with_voids
    )
    return settled_payments.drop(*HIDDEN_PATH_COLUMNS).select(*PAYMENT_PATH_COLUMN_TYPES)


def summarize_payment_paths(
    payments_with_paths: DataFrame,
    scenario: GenerationScenario,
    calendar: BusinessCalendar,
) -> list[CountReport]:
    """Check that the right payments settled, then gather the steps' reports.

    It runs five Spark jobs: call it on the saved or cached table.

    Args:
        payments_with_paths: The table `build_payment_paths` returned.
        scenario: The run's settings.
        calendar: The calendar, for the sale days.

    Returns:
        The reports of the path assigner, captures, voids and settlement, in
        that order (decision K).

    Raises:
        KeyError: If a column of `PAYMENT_PATH_COLUMN_TYPES` is missing.
        TypeError: If one of them has another type.
        ValueError: If the settled payments are not the captured ones less
            those voided after capture.
    """
    check_column_types(payments_with_paths, PAYMENT_PATH_COLUMN_TYPES)
    totals = payments_with_paths.agg(
        F.count("settlement_date").alias("settled"),
        F.count("capture_id").alias("captured"),
        F.count(F.when(F.col("path") == PaymentPath.VOIDED_AFTER_CAPTURE, True)).alias(
            "voided_after"
        ),
        F.countDistinct(calendar.get_eastern_date(F.col("event_ts"))).alias("days"),
    ).collect()[0]
    check_count_matches(
        build_exact_count_check(
            "settled payments",
            int(totals["settled"]),
            int(totals["captured"]) - int(totals["voided_after"]),
        ),
        "payment paths table",
        "the settled payments are not the captured ones less those voided after capture",
    )
    day_count = int(totals["days"])
    return [
        PaymentPathAssigner(scenario).summarize_paths(payments_with_paths),
        CaptureBuilder(scenario, calendar).summarize_captures(
            payments_with_paths, day_count
        ),
        VoidBuilder(scenario, calendar).summarize_voids(payments_with_paths, day_count),
        SettlementBuilder(scenario, calendar).summarize_settlement(payments_with_paths),
    ]
