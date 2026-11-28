import re
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from corvella.generator.reference.seed_reader import SeedReader

HEADER = "threshold_name,value,valid_from,valid_to"


def write_thresholds_seed(seeds_folder: Path, *lines: str, header: str = HEADER) -> SeedReader:
    """Write a small policy_thresholds seed in `seeds_folder` and return a reader of it."""
    seed_text = "\n".join([header, *lines]) + "\n"
    (seeds_folder / "policy_thresholds.csv").write_text(seed_text, encoding="utf-8")
    return SeedReader(seeds_folder)


@pytest.fixture
def real_seeds(repository_root: Path) -> SeedReader:
    """Return a reader of the real seeds in dbt/seeds."""
    return SeedReader(repository_root / "dbt" / "seeds")


class TestSeedReader:
    """Tests of SeedReader: threshold lookups by date and the checks on the seed file."""

    def test_threshold_reads_real_seed(self, real_seeds: SeedReader) -> None:
        """SRC-R.1: the generator reads the thresholds from the same seed file as dbt."""
        assert real_seeds.threshold("auto_accept_limit", date(2024, 11, 1)) == Decimal("25.00")

    def test_whole_number_threshold_dispute_window_is_120_days(
        self, real_seeds: SeedReader
    ) -> None:
        """SRC-R.1, SRC-C.2: the dispute window in the seed is 120 days, read as a whole number."""
        dispute_window_days = real_seeds.whole_number_threshold(
            "dispute_window_days", date(2024, 11, 1)
        )

        assert dispute_window_days == 120
        assert isinstance(dispute_window_days, int)

    @pytest.mark.parametrize(
        ("on_date", "expected_value"),
        [
            (date(2024, 6, 1), Decimal("1")),
            (date(2025, 1, 1), Decimal("2")),
            (date(2026, 1, 1), Decimal("2")),
        ],
    )
    def test_threshold_uses_row_valid_on_date(
        self, tmp_path: Path, on_date: date, expected_value: Decimal
    ) -> None:
        seeds = write_thresholds_seed(
            tmp_path,
            "watch_line,1,2020-01-01,2025-01-01",
            "watch_line,2,2025-01-01,",
        )

        assert seeds.threshold("watch_line", on_date) == expected_value

    def test_threshold_unknown_name_raises_error(self, tmp_path: Path) -> None:
        seeds = write_thresholds_seed(tmp_path, "watch_line,0.0075,2020-01-01,")

        with pytest.raises(KeyError, match="threshold 'refund_limit' is not in .*'watch_line'"):
            seeds.threshold("refund_limit", date(2024, 11, 1))

    def test_threshold_no_row_valid_on_date_raises_error(self, tmp_path: Path) -> None:
        seeds = write_thresholds_seed(tmp_path, "watch_line,0.0075,2020-01-01,")

        with pytest.raises(
            ValueError, match="no row of threshold 'watch_line' is valid on 2019-12-31"
        ):
            seeds.threshold("watch_line", date(2019, 12, 31))

    def test_threshold_overlapping_rows_raises_error(self, tmp_path: Path) -> None:
        seeds = write_thresholds_seed(
            tmp_path,
            "watch_line,0.0075,2020-01-01,",
            "watch_line,0.0080,2024-01-01,",
        )

        with pytest.raises(
            ValueError, match="2 rows of threshold 'watch_line' are valid on 2024-11-01"
        ):
            seeds.threshold("watch_line", date(2024, 11, 1))

    def test_whole_number_threshold_not_whole_raises_error(self, tmp_path: Path) -> None:
        seeds = write_thresholds_seed(tmp_path, "dispute_window_days,120.5,2020-01-01,")

        with pytest.raises(
            ValueError, match="threshold 'dispute_window_days' must be a whole number, got 120.5"
        ):
            seeds.whole_number_threshold("dispute_window_days", date(2024, 11, 1))

    @pytest.mark.parametrize(
        ("seed_line", "expected_message"),
        [
            ("watch_line,0.0075%,2020-01-01,", "line 2: value '0.0075%' is not a number"),
            ("watch_line,,2020-01-01,", "line 2: value '' is not a number"),
            ("watch_line,NaN,2020-01-01,", "line 2: value 'NaN' is not a number"),
            (
                "watch_line,0.0075,2020/01/01,",
                "line 2: valid_from '2020/01/01' is not a YYYY-MM-DD date",
            ),
        ],
    )
    def test_read_malformed_value_raises_error(
        self, tmp_path: Path, seed_line: str, expected_message: str
    ) -> None:
        seeds = write_thresholds_seed(tmp_path, seed_line)

        with pytest.raises(ValueError, match=re.escape(expected_message)):
            seeds.threshold("watch_line", date(2024, 11, 1))

    def test_read_missing_columns_raises_error(self, tmp_path: Path) -> None:
        seeds = write_thresholds_seed(
            tmp_path, "watch_line,0.0075,2020-01-01", header="threshold_name,value,valid_from"
        )

        with pytest.raises(KeyError, match=r"is missing the columns \['valid_to'\]"):
            seeds.threshold("watch_line", date(2024, 11, 1))
