"""The path each payment takes after its authorization (SRC-G.1).

`PaymentPathAssigner` gives every payment of a sale month one `PaymentPath`:
declined payments end there; approved ones expire, are voided before or after
capture, or are captured and settled.
"""

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from corvella.generator.business_rules.payment_path_format import (
    PATH_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.business_rules.payments import (
    CARD_PRESENT_CHANNEL,
    PAYMENT_COLUMN_TYPES,
)
from corvella.generator.core.checks import check_column_types
from corvella.generator.core.count_report import CountReport, build_share_count_check
from corvella.generator.core.random_value_generator import RandomValueGenerator
from corvella.generator.scenario import GenerationScenario

EXPIRED_SHARE = 0.005
"""Share of approved payments never captured or voided (SRC-1.9)."""

VOID_BEFORE_CAPTURE_SHARE = 0.01
"""Share of approved payments in `VOID_BEFORE_CAPTURE_SEGMENTS` voided before
capture (SRC-3.2)."""

VOID_AFTER_CAPTURE_SHARE = 0.005
"""Share of approved card-present payments voided after capture (SRC-3.3)."""

VOID_BEFORE_CAPTURE_SEGMENTS = ("ecommerce", "restaurants")
"""Segments whose payments are not captured at authorization (SRC-3.2)."""

APPROVED_STATUS = "approved"
"""The `status` of an approved authorization."""

DECLINED_STATUS = "declined"
"""The `status` of a declined authorization."""

_INPUT_COLUMN_TYPES = {
    column_name: PAYMENT_COLUMN_TYPES[column_name]
    for column_name in ("payment_id", "segment", "channel", "status")
}
"""The payments columns the assigner reads, with their types."""

_VOID_AFTER_CAPTURE_START = EXPIRED_SHARE + VOID_BEFORE_CAPTURE_SHARE
"""Where the voided-after-capture band starts in the path draw."""


class PaymentPathAssigner:
    """Assigns each payment its path, from one draw per approved payment.

    The draw is split into bands that don't overlap: below `EXPIRED_SHARE`,
    expired; then `VOID_BEFORE_CAPTURE_SHARE` wide, voided before capture if
    the segment allows it; then `VOID_AFTER_CAPTURE_SHARE` wide, voided after
    capture if card-present. Each share is then exact among the payments it
    applies to.

    Example:
        path_assigner = PaymentPathAssigner(scenario)
        payments_with_paths = path_assigner.assign_paths(payments)
    """

    def __init__(self, scenario: GenerationScenario) -> None:
        """Create the assigner for one run.

        Args:
            scenario: The run's settings, for the seed.
        """
        self._random_values = RandomValueGenerator(scenario)

    def assign_paths(self, payments: DataFrame) -> DataFrame:
        """Add each payment's `path` (SRC-G.1, SRC-1.9, SRC-3.2, SRC-3.3).

        Args:
            payments: The table `PaymentBuilder.build_payments` returned.

        Returns:
            `payments` with `path`, a `PaymentPath` value.

        Raises:
            KeyError: If `payments` lacks `payment_id`, `segment`, `channel` or
                `status`.
            TypeError: If one of those columns has another type.

        The job stops on a status other than `approved` or `declined`.
        """
        check_column_types(payments, _INPUT_COLUMN_TYPES)
        path_draw = self._random_values.draw_uniform("payment_id", "payment_path")
        unknown_status_message = F.concat(
            F.lit("unknown status "),
            F.coalesce(F.col("status"), F.lit("null")),
            F.lit(" of payment "),
            F.col("payment_id"),
        )
        path = (
            F.when(F.col("status") == DECLINED_STATUS, F.lit(PaymentPath.DECLINED))
            .when(
                F.col("status").isNull() | (F.col("status") != APPROVED_STATUS),
                F.raise_error(unknown_status_message),
            )
            .when(path_draw < EXPIRED_SHARE, F.lit(PaymentPath.EXPIRED))
            .when(
                (path_draw < _VOID_AFTER_CAPTURE_START)
                & F.col("segment").isin(*VOID_BEFORE_CAPTURE_SEGMENTS),
                F.lit(PaymentPath.VOIDED_BEFORE_CAPTURE),
            )
            .when(
                (path_draw >= _VOID_AFTER_CAPTURE_START)
                & (path_draw < _VOID_AFTER_CAPTURE_START + VOID_AFTER_CAPTURE_SHARE)
                & (F.col("channel") == CARD_PRESENT_CHANNEL),
                F.lit(PaymentPath.VOIDED_AFTER_CAPTURE),
            )
            .otherwise(F.lit(PaymentPath.CAPTURED))
        )
        return payments.withColumn("path", path)

    def summarize_paths(self, payments_with_paths: DataFrame) -> CountReport:
        """Count the expired and voided payments against their shares.

        It runs one Spark job: call it on a saved or cached table.

        Args:
            payments_with_paths: A table with the columns `assign_paths` reads
                and adds.

        Returns:
            The "payment paths report". A count out of its range is only
            flagged in it.

        Raises:
            KeyError: If a column is missing.
            TypeError: If a column has another type.
        """
        check_column_types(payments_with_paths, _INPUT_COLUMN_TYPES)
        check_column_types(payments_with_paths, PATH_COLUMN_TYPES)
        is_approved = F.col("status") == APPROVED_STATUS
        path = F.col("path")
        totals = payments_with_paths.agg(
            F.count(F.when(is_approved, True)).alias("approved"),
            F.count(
                F.when(
                    is_approved & F.col("segment").isin(*VOID_BEFORE_CAPTURE_SEGMENTS),
                    True,
                )
            ).alias("approved_void_before_segments"),
            F.count(
                F.when(is_approved & (F.col("channel") == CARD_PRESENT_CHANNEL), True)
            ).alias("approved_card_present"),
            F.count(F.when(path == PaymentPath.EXPIRED, True)).alias("expired"),
            F.count(F.when(path == PaymentPath.VOIDED_BEFORE_CAPTURE, True)).alias(
                "voided_before"
            ),
            F.count(F.when(path == PaymentPath.VOIDED_AFTER_CAPTURE, True)).alias(
                "voided_after"
            ),
        ).collect()[0]
        return CountReport(
            title="payment paths report",
            info_lines=(),
            count_checks=(
                build_share_count_check(
                    "expired",
                    int(totals["expired"]),
                    int(totals["approved"]),
                    EXPIRED_SHARE,
                ),
                build_share_count_check(
                    "voided before capture",
                    int(totals["voided_before"]),
                    int(totals["approved_void_before_segments"]),
                    VOID_BEFORE_CAPTURE_SHARE,
                ),
                build_share_count_check(
                    "voided after capture",
                    int(totals["voided_after"]),
                    int(totals["approved_card_present"]),
                    VOID_AFTER_CAPTURE_SHARE,
                ),
            ),
        )
