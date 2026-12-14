from datetime import date
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame

from corvella.generator.business_rules.payment_lifecycle import (
    build_payment_paths,
    summarize_payment_paths,
)
from corvella.generator.business_rules.payment_path_format import (
    CAPTURE_COLUMN_TYPES,
    HIDDEN_PATH_COLUMNS,
    PAYMENT_PATH_COLUMN_TYPES,
    SETTLEMENT_COLUMN_TYPES,
    VOID_COLUMN_TYPES,
    PaymentPath,
)
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario

VISIBLE_CAPTURE_COLUMNS = [
    column_name
    for column_name in CAPTURE_COLUMN_TYPES
    if column_name not in HIDDEN_PATH_COLUMNS
]

EVENT_COLUMNS_BY_PATH = {
    PaymentPath.DECLINED: (),
    PaymentPath.EXPIRED: (),
    PaymentPath.VOIDED_BEFORE_CAPTURE: tuple(VOID_COLUMN_TYPES),
    PaymentPath.VOIDED_AFTER_CAPTURE: (
        *VISIBLE_CAPTURE_COLUMNS,
        *VOID_COLUMN_TYPES,
    ),
    PaymentPath.CAPTURED: (*VISIBLE_CAPTURE_COLUMNS, *SETTLEMENT_COLUMN_TYPES),
}
"""The event columns each path fills; every other event column is null."""


class TestBuildPaymentPaths:
    """Tests of build_payment_paths: the four steps run in order."""

    def test_build_payment_paths_columns_in_order(
        self, month_payment_paths: DataFrame
    ) -> None:
        """The payments columns, then the steps' columns, with their types; no
        hidden column left."""
        assert month_payment_paths.columns == list(PAYMENT_PATH_COLUMN_TYPES)
        assert {
            field.name: field.dataType for field in month_payment_paths.schema.fields
        } == PAYMENT_PATH_COLUMN_TYPES
        for column_name in HIDDEN_PATH_COLUMNS:
            assert column_name not in month_payment_paths.columns

    def test_build_payment_paths_each_path_has_its_events(
        self, month_payment_path_rows: list[Any]
    ) -> None:
        """SRC-G.1, SRC-2.2, SRC-3.5: each path fills exactly its event columns:
        nothing on declined or expired payments, a void on both void paths, a
        capture on the paths with one, and settlement only on captured ones."""
        event_columns = [
            *VISIBLE_CAPTURE_COLUMNS,
            *VOID_COLUMN_TYPES,
            *SETTLEMENT_COLUMN_TYPES,
        ]
        paths_seen = set()
        for row in month_payment_path_rows:
            filled = EVENT_COLUMNS_BY_PATH[PaymentPath(row["path"])]
            for column_name in event_columns:
                assert (row[column_name] is not None) == (column_name in filled), (
                    column_name,
                    row,
                )
            paths_seen.add(row["path"])
        assert paths_seen == set(PaymentPath)

    def test_build_payment_paths_same_seed_same_rows(
        self,
        month_calendar: BusinessCalendar,
        month_scenario: GenerationScenario,
        month_payments: DataFrame,
    ) -> None:
        """SRC-C.4: two builds with the same seed are equal; another seed differs."""
        one_day = month_payments.where(F.to_date("event_ts") == F.lit(date(2026, 3, 9)))

        def build_rows(seed: int) -> list[Any]:
            scenario = GenerationScenario(
                start_date=month_scenario.start_date,
                end_date=month_scenario.end_date,
                scale=month_scenario.scale,
                seed=seed,
                dispute_window_days=month_scenario.dispute_window_days,
            )
            return (
                build_payment_paths(one_day, scenario, month_calendar)
                .orderBy("payment_id")
                .collect()
            )

        assert build_rows(42) == build_rows(42)
        assert build_rows(42) != build_rows(43)


class TestSummarizePaymentPaths:
    """Tests of summarize_payment_paths: the settled check and the reports."""

    def test_summarize_payment_paths_reports_in_order(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """The four steps' reports, in the order the steps run."""
        reports = summarize_payment_paths(
            month_payment_paths, month_scenario, month_calendar
        )
        assert [report.title for report in reports] == [
            "payment paths report",
            "captures report",
            "voids report",
            "settlement report",
        ]
        assert reports[1].info_lines[0].startswith("captures per day: 459 over 31 days")

    def test_summarize_payment_paths_settled_mismatch_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """A table with one settlement removed is rejected, naming both counts."""
        first_settled_id = (
            month_payment_paths.where("settlement_date is not null")
            .orderBy("payment_id")
            .first()["payment_id"]
        )
        tampered = month_payment_paths.withColumn(
            "settlement_date",
            F.when(F.col("payment_id") == first_settled_id, F.lit(None)).otherwise(
                F.col("settlement_date")
            ),
        )
        with pytest.raises(
            ValueError,
            match=r"the payment paths table's settled payments: [0-9]+, expected "
            r"[0-9]+; the settled payments are not the captured ones",
        ):
            summarize_payment_paths(tampered, month_scenario, month_calendar)

    def test_summarize_payment_paths_missing_column_raises_error(
        self,
        month_scenario: GenerationScenario,
        month_calendar: BusinessCalendar,
        month_payment_paths: DataFrame,
    ) -> None:
        """A table without path is rejected, naming the column."""
        with pytest.raises(KeyError, match="path"):
            summarize_payment_paths(
                month_payment_paths.drop("path"), month_scenario, month_calendar
            )
