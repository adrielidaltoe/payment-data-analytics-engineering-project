"""Tests for the merchant balances source (Source 10)."""

import re
from collections.abc import Callable, Mapping
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DataType

from corvella.generator.business_rules.balances import BALANCE_COLUMN_TYPES
from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.scenario import GenerationScenario
from corvella.generator.sources.factory import build_merchant_balances_source
from corvella.generator.sources.merchant_balances import (
    MERCHANT_BALANCES_COLUMNS,
    MerchantBalancesSource,
)
from corvella.generator.writers import ARRIVAL_COLUMN

TableMaker = Callable[[Mapping[str, DataType], list[dict[str, Any]]], DataFrame]

SCENARIO = GenerationScenario(
    start_date=date(2026, 3, 1),
    end_date=date(2026, 3, 31),
    scale=0.001,
    seed=42,
    dispute_window_days=5,
)
"""One month, the window the hand-made balances fall in."""

SRC_10_2_COLUMNS = (
    "balance_date",
    "merchant_id",
    "available_balance",
    "reserve_balance",
    "written_off_amount",
)
"""The columns of the spec's table, in order."""

SOURCE_REASON = "rows were lost or added between the balances and the files"


def make_balance(
    balance_date: date,
    merchant_id: str = "mer_00001",
    available: str = "918.00",
    reserve: str = "50.00",
    written_off: str = "0.00",
    is_reported: bool = True,
) -> dict[str, Any]:
    """Make one ledger day."""
    return {
        "balance_date": balance_date,
        "merchant_id": merchant_id,
        "available_balance": Decimal(available),
        "reserve_balance": Decimal(reserve),
        "written_off_amount": Decimal(written_off),
        "entries_amount": Decimal("0.00"),
        "payout_amount": Decimal("0.00"),
        "is_reported": is_reported,
    }


@pytest.fixture(scope="module")
def balances_source(spark: SparkSession) -> MerchantBalancesSource:
    """Return the merchant balances source, as the factory builds it."""
    return build_merchant_balances_source(SCENARIO, BusinessCalendar(spark))


@pytest.fixture(scope="module")
def balances(make_table: TableMaker) -> DataFrame:
    """Return a few ledger days: two merchants, one day not reported, and end_date."""
    return make_table(
        BALANCE_COLUMN_TYPES,
        [
            make_balance(date(2026, 3, 2)),
            make_balance(date(2026, 3, 2), "mer_00002", "-115.00", "0.00"),
            make_balance(date(2026, 3, 3), available="0.00"),
            make_balance(date(2026, 3, 3), "mer_00002", "0.00", "0.00", "75.00"),
            make_balance(
                date(2026, 3, 4), "mer_00002", "0.00", "0.00", is_reported=False
            ),
            make_balance(date(2026, 3, 31)),
        ],
    )


class TestMerchantBalancesSource:
    """Tests for `MerchantBalancesSource`."""

    def test_build_source_table_spec_columns_in_order(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-10.2: the five columns, in order, with their types, without the
        hidden ones."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        assert source_table.columns[:5] == list(SRC_10_2_COLUMNS)
        assert [
            (field.name, field.dataType) for field in source_table.schema.fields[:5]
        ] == [(field.name, field.dataType) for field in MERCHANT_BALANCES_COLUMNS]
        assert not {"entries_amount", "payout_amount", "is_reported"} & set(
            source_table.columns
        )

    def test_build_source_table_reported_rows_only(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-10.1: the days the ledger doesn't report are not written."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        assert sorted(
            (row["balance_date"], row["merchant_id"]) for row in source_table.collect()
        ) == [
            (date(2026, 3, 2), "mer_00001"),
            (date(2026, 3, 2), "mer_00002"),
            (date(2026, 3, 3), "mer_00001"),
            (date(2026, 3, 3), "mer_00002"),
        ]

    def test_build_source_table_next_day_files(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-F.1: each day's rows arrive at 06:00 UTC the next day."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        # date_format reads the UTC session time zone; collected datetimes would
        # be in the driver's local time zone.
        arrivals = {
            (row["balance_date"], row["arrival"])
            for row in source_table.select(
                "balance_date",
                F.date_format(ARRIVAL_COLUMN, "yyyy-MM-dd'T'HH:mm").alias("arrival"),
            ).collect()
        }

        assert arrivals == {
            (date(2026, 3, 2), "2026-03-03T06:00"),
            (date(2026, 3, 3), "2026-03-04T06:00"),
        }

    def test_build_source_table_end_date_rows_dropped(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-C.1: the day of end_date arrives after the window, so it is not in
        the table."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        assert source_table.where(F.col("balance_date") == date(2026, 3, 31)).count() == 0

    def test_write_files_writes_daily_csv_files(
        self,
        balances_source: MerchantBalancesSource,
        balances: DataFrame,
        tmp_path: Path,
    ) -> None:
        """SRC-F.2, SRC-C.11: one CSV a day, named after its arrival hour, with a
        header row and amounts with two decimals."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        written_files = balances_source.write_files(
            source_table, tmp_path, date(2026, 3, 1), date(2026, 3, 31)
        )

        assert [path.relative_to(tmp_path).as_posix() for path in written_files] == [
            "merchant_balances/arrival_date=2026-03-03/merchant_balances_20260303T06.csv",
            "merchant_balances/arrival_date=2026-03-04/merchant_balances_20260304T06.csv",
        ]
        assert written_files[0].read_text(encoding="utf-8").splitlines() == [
            ",".join(SRC_10_2_COLUMNS),
            "2026-03-02,mer_00001,918.00,50.00,0.00",
            "2026-03-02,mer_00002,-115.00,0.00,0.00",
        ]

    def test_build_source_table_missing_column_raises_error(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-10.2: balances without a column the source reads raise a KeyError
        naming it."""
        with pytest.raises(KeyError, match="is_reported"):
            balances_source.build_source_table(
                {"merchant_balances": balances.drop("is_reported")}
            )

    def test_summarize_source_table_counts(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-10.1: the report counts the rows against the reported days arriving
        by end_date."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        report = balances_source.summarize_source_table(
            source_table, {"merchant_balances": balances}
        )

        assert report.title == "merchant balances source report"
        assert report.list_lines() == ["rows: 4 (expected 4) ok"]

    def test_summarize_source_table_lost_rows_raises_error(
        self, balances_source: MerchantBalancesSource, balances: DataFrame
    ) -> None:
        """SRC-10.1: a source table missing a row stops the run, naming both counts."""
        source_table = balances_source.build_source_table({"merchant_balances": balances})

        with pytest.raises(
            ValueError,
            match=re.escape(f"the source table's rows: 2, expected 4; {SOURCE_REASON}"),
        ):
            balances_source.summarize_source_table(
                source_table.where(F.col("merchant_id") == "mer_00001"),
                {"merchant_balances": balances},
            )
