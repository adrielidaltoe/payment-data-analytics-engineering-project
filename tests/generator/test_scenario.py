import dataclasses
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from itertools import pairwise

import pytest

from corvella.generator.scenario import GenerationScenario, SaleMonth, round_half_up

SPEC_SETTINGS: dict[str, object] = {
    "start_date": date(2024, 11, 1),
    "end_date": date(2026, 10, 31),
    "scale": 0.01,
    "seed": 42,
    "dispute_window_days": 120,
}
"""Valid settings: the spec's full run. Each test changes only what it checks."""


def create_scenario(**changed_settings: object) -> GenerationScenario:
    """Create a scenario from the spec's settings, with some of them changed."""
    return GenerationScenario(**{**SPEC_SETTINGS, **changed_settings})


class TestGenerationScenario:
    """Tests of GenerationScenario: its checks, payment start and sale months."""

    @pytest.mark.parametrize(
        ("start_date", "dispute_window_days", "expected_payments_start"),
        [
            (date(2024, 11, 1), 120, date(2024, 7, 4)),
            (date(2026, 3, 1), 120, date(2025, 11, 1)),
            (date(2024, 11, 1), 30, date(2024, 10, 2)),
        ],
    )
    def test_payments_start_is_dispute_window_before_window(
        self, start_date: date, dispute_window_days: int, expected_payments_start: date
    ) -> None:
        """SRC-C.2: payments start one dispute window before the window's first day."""
        scenario = create_scenario(
            start_date=start_date, dispute_window_days=dispute_window_days
        )

        assert scenario.payments_start == expected_payments_start

    def test_create_start_after_end_raises_error(self) -> None:
        with pytest.raises(
            ValueError, match="start_date 2026-11-01 is after end_date 2026-10-31"
        ):
            create_scenario(start_date=date(2026, 11, 1), end_date=date(2026, 10, 31))

    def test_create_window_not_whole_months_raises_error(self) -> None:
        with pytest.raises(
            ValueError, match="start_date 2024-11-02 must be the 1st of a month"
        ):
            create_scenario(start_date=date(2024, 11, 2))
        # Equal dates pass the order check, but can't be a whole month.
        with pytest.raises(
            ValueError, match="start_date 2026-10-31 must be the 1st of a month"
        ):
            create_scenario(start_date=date(2026, 10, 31), end_date=date(2026, 10, 31))
        with pytest.raises(
            ValueError, match="end_date 2026-10-30 must be the last day of a month"
        ):
            create_scenario(end_date=date(2026, 10, 30))

    @pytest.mark.parametrize("scale", [0, -0.01, 1.5])
    def test_create_scale_out_of_range_raises_error(self, scale: float) -> None:
        with pytest.raises(
            ValueError, match=f"scale must be above 0 and at most 1, got {scale}"
        ):
            create_scenario(scale=scale)

    def test_create_negative_seed_raises_error(self) -> None:
        with pytest.raises(ValueError, match="seed must be 0 or more, got -1"):
            create_scenario(seed=-1)

    @pytest.mark.parametrize("dispute_window_days", [0, -1])
    def test_create_dispute_window_not_positive_raises_error(
        self, dispute_window_days: int
    ) -> None:
        with pytest.raises(
            ValueError,
            match=f"dispute_window_days must be above 0, got {dispute_window_days}",
        ):
            create_scenario(dispute_window_days=dispute_window_days)

    @pytest.mark.parametrize(
        ("setting_name", "value", "expected_message"),
        [
            ("seed", 1.5, "seed must be a whole number, got 1.5 of type float"),
            ("seed", "42", "seed must be a whole number, got '42' of type str"),
            ("scale", True, "scale must be a number, got True of type bool"),
            (
                "start_date",
                datetime(2024, 11, 1, 5),
                "start_date must be a date, got datetime.datetime(2024, 11, 1, 5, 0) "
                "of type datetime",
            ),
            (
                "dispute_window_days",
                120.0,
                "dispute_window_days must be a whole number, got 120.0 of type float",
            ),
        ],
    )
    def test_create_wrong_type_raises_error(
        self, setting_name: str, value: object, expected_message: str
    ) -> None:
        with pytest.raises(TypeError, match=re.escape(expected_message)):
            create_scenario(**{setting_name: value})

    def test_change_after_creation_raises_error(self) -> None:
        scenario = create_scenario()

        with pytest.raises(dataclasses.FrozenInstanceError):
            scenario.seed = 7

    def test_sale_months_start_at_payments_start(self) -> None:
        """SRC-C.2: the first sale month starts the day payments start, not on the 1st."""
        months = create_scenario().sale_months()

        assert months[0] == SaleMonth(
            first_day=date(2024, 7, 4), last_day=date(2024, 7, 31)
        )

    def test_sale_months_end_at_end_date(self) -> None:
        """SRC-C.1: the sale months cover the window to end_date, no gaps or overlaps."""
        months = create_scenario().sale_months()

        assert months[-1] == SaleMonth(
            first_day=date(2026, 10, 1), last_day=date(2026, 10, 31)
        )
        assert len(months) == 28
        for previous, following in pairwise(months):
            assert following.first_day == previous.last_day + timedelta(days=1)

    @pytest.mark.parametrize(
        ("scale", "full_scale_count", "expected_count"),
        [
            (0.01, 500, 5),
            (0.01, 30_000, 300),
            (0.001, 500, 1),
            (0.001, 499, 0),
            (0.01, 0, 0),
            (0.29, 50, 15),
        ],
    )
    def test_scale_count_rounds_half_up(
        self, scale: float, full_scale_count: float, expected_count: int
    ) -> None:
        """SRC-C.3: a full-scale count times the scale, a half rounded up."""
        scenario = create_scenario(scale=scale)

        assert scenario.scale_count(full_scale_count) == expected_count

    @pytest.mark.parametrize("full_scale_count", [-1, float("nan"), float("inf")])
    def test_scale_count_invalid_count_raises_error(
        self, full_scale_count: float
    ) -> None:
        scenario = create_scenario()

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"full_scale_count must be a finite number, 0 or more, "
                f"got {full_scale_count}"
            ),
        ):
            scenario.scale_count(full_scale_count)


class TestRoundHalfUp:
    """Tests of round_half_up."""

    @pytest.mark.parametrize(
        ("value", "expected_count"),
        [("57.5", 58), ("0.5", 1), ("2.5", 3), ("57.49", 57), ("0", 0)],
    )
    def test_round_half_up_half_goes_up(self, value: str, expected_count: int) -> None:
        """SRC-C.3: a half is rounded up, the rest to the nearest whole number."""
        assert round_half_up(Decimal(value)) == expected_count
