from collections.abc import Callable

import pytest
from pyspark.errors.exceptions.captured import SparkRuntimeException
from pyspark.sql import DataFrame
from pyspark.sql.types import DataType

from corvella.generator.business_rules.dispute_round_input import join_rounds_to_disputes
from corvella.generator.business_rules.dispute_rounds import DISPUTE_ROUND_COLUMN_TYPES
from corvella.generator.business_rules.disputes import DISPUTE_COLUMN_TYPES

ROUND_TYPES: dict[str, DataType] = {
    column_name: DISPUTE_ROUND_COLUMN_TYPES[column_name]
    for column_name in ("dispute_id", "stage", "outcome")
}
"""The round columns the tests keep."""

DISPUTE_TYPES: dict[str, DataType] = {
    column_name: DISPUTE_COLUMN_TYPES[column_name]
    for column_name in ("dispute_id", "network")
}
"""The dispute columns the tests keep."""


def make_inputs(
    make_table: Callable[..., DataFrame], outcome: str
) -> tuple[DataFrame, DataFrame]:
    """Make one first round of dsp_1 with the given outcome, and its dispute."""
    dispute_rounds = make_table(
        DISPUTE_ROUND_COLUMN_TYPES,
        [{"dispute_id": "dsp_1", "stage": "first_chargeback", "outcome": outcome}],
    )
    disputes = make_table(
        DISPUTE_COLUMN_TYPES, [{"dispute_id": "dsp_1", "network": "visa"}]
    )
    return dispute_rounds, disputes


class TestJoinRoundsToDisputes:
    """Tests of join_rounds_to_disputes; the job stops on a round without its
    dispute and on an unknown stage are tested through both sources."""

    def test_join_rounds_to_disputes_round_then_dispute_columns(
        self, make_table: Callable[..., DataFrame]
    ) -> None:
        dispute_rounds, disputes = make_inputs(make_table, "won")

        joined = join_rounds_to_disputes(
            dispute_rounds, disputes, ROUND_TYPES, DISPUTE_TYPES, True
        )

        assert joined.columns == ["dispute_id", "stage", "outcome", "network"]
        assert [tuple(row) for row in joined.collect()] == [
            ("dsp_1", "first_chargeback", "won", "visa")
        ]

    def test_join_rounds_to_disputes_outcome_not_checked_keeps_round(
        self, make_table: Callable[..., DataFrame]
    ) -> None:
        dispute_rounds, disputes = make_inputs(make_table, "settled")

        joined = join_rounds_to_disputes(
            dispute_rounds, disputes, ROUND_TYPES, DISPUTE_TYPES, False
        )

        assert joined.count() == 1

    def test_join_rounds_to_disputes_unknown_outcome_checked_raises_error(
        self, make_table: Callable[..., DataFrame]
    ) -> None:
        dispute_rounds, disputes = make_inputs(make_table, "settled")

        joined = join_rounds_to_disputes(
            dispute_rounds, disputes, ROUND_TYPES, DISPUTE_TYPES, True
        )

        with pytest.raises(
            SparkRuntimeException,
            match="round of dispute dsp_1 has outcome 'settled', not one of",
        ):
            joined.collect()

    @pytest.mark.parametrize(
        ("round_columns", "dispute_columns", "message"),
        [
            (
                ("dispute_id", "outcome"),
                ("dispute_id",),
                "round_column_types must include stage",
            ),
            (
                ("dispute_id", "stage"),
                ("dispute_id",),
                "round_column_types must include outcome",
            ),
            (
                ("dispute_id", "stage", "outcome"),
                ("network",),
                "dispute_column_types must include dispute_id",
            ),
        ],
    )
    def test_join_rounds_to_disputes_missing_needed_column_raises_error(
        self,
        make_table: Callable[..., DataFrame],
        round_columns: tuple[str, ...],
        dispute_columns: tuple[str, ...],
        message: str,
    ) -> None:
        dispute_rounds, disputes = make_inputs(make_table, "won")
        round_types = {name: DISPUTE_ROUND_COLUMN_TYPES[name] for name in round_columns}
        dispute_types = {name: DISPUTE_COLUMN_TYPES[name] for name in dispute_columns}

        with pytest.raises(KeyError, match=message):
            join_rounds_to_disputes(
                dispute_rounds, disputes, round_types, dispute_types, True
            )
