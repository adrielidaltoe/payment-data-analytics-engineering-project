import re
from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from corvella.generator.reference.seed_reader import (
    REASON_CATEGORIES,
    MerchantCategory,
    ReasonCode,
    SeedReader,
)

HEADER = "threshold_name,value,valid_from,valid_to"

CATEGORIES_HEADER = "mcc,description,segment"

VALID_THRESHOLD_LINE = "watch_line,0.0075,2020-01-01,"

VALID_CATEGORY_LINE = "5812,Eating Places and Restaurants,restaurants"

REASON_CODES_HEADER = (
    "network,reason_code,reason_category,description,valid_from,valid_to"
)

VALID_REASON_CODE_LINE = "visa,13.1,merchandise_not_received,Not Received,2020-01-01,"


def write_seed(
    seeds_folder: Path, file_name: str, header: str, lines: tuple[str, ...]
) -> None:
    """Write a small seed file in `seeds_folder`."""
    seed_text = "\n".join([header, *lines]) + "\n"
    (seeds_folder / file_name).write_text(seed_text, encoding="utf-8")


def write_reason_codes_seed(
    seeds_folder: Path,
    *lines: str,
    header: str = REASON_CODES_HEADER,
) -> None:
    """Write a small reason_codes seed."""
    write_seed(seeds_folder, "reason_codes.csv", header, lines)


def write_thresholds_seed(seeds_folder: Path, *lines: str, header: str = HEADER) -> None:
    """Write a small policy_thresholds seed and valid categories and reason codes
    seeds."""
    write_seed(seeds_folder, "policy_thresholds.csv", header, lines)
    write_seed(
        seeds_folder, "merchant_categories.csv", CATEGORIES_HEADER, (VALID_CATEGORY_LINE,)
    )
    write_reason_codes_seed(seeds_folder, VALID_REASON_CODE_LINE)


def write_categories_seed(
    seeds_folder: Path, *lines: str, header: str = CATEGORIES_HEADER
) -> None:
    """Write a small merchant_categories seed and valid thresholds and reason codes
    seeds."""
    write_seed(seeds_folder, "policy_thresholds.csv", HEADER, (VALID_THRESHOLD_LINE,))
    write_seed(seeds_folder, "merchant_categories.csv", header, lines)
    write_reason_codes_seed(seeds_folder, VALID_REASON_CODE_LINE)


def write_only_reason_codes_seed(
    seeds_folder: Path, *lines: str, header: str = REASON_CODES_HEADER
) -> None:
    """Write a small reason_codes seed and valid thresholds and categories seeds."""
    write_seed(seeds_folder, "policy_thresholds.csv", HEADER, (VALID_THRESHOLD_LINE,))
    write_seed(
        seeds_folder, "merchant_categories.csv", CATEGORIES_HEADER, (VALID_CATEGORY_LINE,)
    )
    write_reason_codes_seed(seeds_folder, *lines, header=header)


@pytest.fixture
def real_seeds(repository_root: Path) -> SeedReader:
    """Return a reader of the real seeds in dbt/seeds."""
    return SeedReader(repository_root / "dbt" / "seeds")


class TestSeedReader:
    """Tests of SeedReader: its checks of the seed file, and lookups by date."""

    def test_get_threshold_value_reads_real_seed(self, real_seeds: SeedReader) -> None:
        """SRC-R.1: the generator reads the thresholds from the same seed file as dbt."""
        auto_accept_limit = real_seeds.get_threshold_value(
            "auto_accept_limit", date(2024, 11, 1)
        )

        assert auto_accept_limit == Decimal("25.00")

    def test_get_threshold_value_as_whole_number_dispute_window_is_120_days(
        self, real_seeds: SeedReader
    ) -> None:
        """SRC-R.1, SRC-C.2: the seed's dispute window is 120 days, as a whole number."""
        dispute_window_days = real_seeds.get_threshold_value_as_whole_number(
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
    def test_get_threshold_value_uses_row_valid_on_date(
        self, tmp_path: Path, on_date: date, expected_value: Decimal
    ) -> None:
        write_thresholds_seed(
            tmp_path,
            "watch_line,1,2020-01-01,2025-01-01",
            "watch_line,2,2025-01-01,",
        )
        seeds = SeedReader(tmp_path)

        assert seeds.get_threshold_value("watch_line", on_date) == expected_value

    def test_get_threshold_value_unknown_name_raises_error(self, tmp_path: Path) -> None:
        write_thresholds_seed(tmp_path, "watch_line,0.0075,2020-01-01,")
        seeds = SeedReader(tmp_path)

        with pytest.raises(
            KeyError, match="threshold 'refund_limit' is not in .*'watch_line'"
        ):
            seeds.get_threshold_value("refund_limit", date(2024, 11, 1))

    def test_get_threshold_value_no_row_valid_on_date_raises_error(
        self, tmp_path: Path
    ) -> None:
        write_thresholds_seed(tmp_path, "watch_line,0.0075,2020-01-01,")
        seeds = SeedReader(tmp_path)

        with pytest.raises(
            ValueError, match="no row of threshold 'watch_line' is valid on 2019-12-31"
        ):
            seeds.get_threshold_value("watch_line", date(2019, 12, 31))

    def test_get_threshold_value_overlapping_rows_raises_error(
        self, tmp_path: Path
    ) -> None:
        write_thresholds_seed(
            tmp_path,
            "watch_line,0.0075,2020-01-01,",
            "watch_line,0.0080,2024-01-01,",
        )
        seeds = SeedReader(tmp_path)

        with pytest.raises(
            ValueError, match="2 rows of threshold 'watch_line' are valid on 2024-11-01"
        ):
            seeds.get_threshold_value("watch_line", date(2024, 11, 1))

    def test_get_threshold_value_as_whole_number_not_whole_raises_error(
        self, tmp_path: Path
    ) -> None:
        write_thresholds_seed(tmp_path, "dispute_window_days,120.5,2020-01-01,")
        seeds = SeedReader(tmp_path)

        with pytest.raises(
            ValueError,
            match="threshold 'dispute_window_days' must be a whole number, got 120.5",
        ):
            seeds.get_threshold_value_as_whole_number(
                "dispute_window_days", date(2024, 11, 1)
            )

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
    def test_create_malformed_value_raises_error(
        self, tmp_path: Path, seed_line: str, expected_message: str
    ) -> None:
        write_thresholds_seed(tmp_path, seed_line)

        with pytest.raises(ValueError, match=re.escape(expected_message)):
            SeedReader(tmp_path)

    def test_create_missing_columns_raises_error(self, tmp_path: Path) -> None:
        write_thresholds_seed(
            tmp_path,
            "watch_line,0.0075,2020-01-01",
            header="threshold_name,value,valid_from",
        )

        with pytest.raises(KeyError, match=r"is missing the columns \['valid_to'\]"):
            SeedReader(tmp_path)

    @pytest.mark.parametrize(
        "file_name",
        ["policy_thresholds.csv", "merchant_categories.csv", "reason_codes.csv"],
    )
    def test_get_digest_edited_file_changes_digest(
        self, tmp_path: Path, file_name: str
    ) -> None:
        """The digest is the same for the same files, and changes with any of them."""
        write_thresholds_seed(tmp_path, VALID_THRESHOLD_LINE)
        first_digest = SeedReader(tmp_path).get_digest()
        assert SeedReader(tmp_path).get_digest() == first_digest

        seed_path = tmp_path / file_name
        seed_text = seed_path.read_text(encoding="utf-8")
        seed_path.write_text(seed_text.replace("2020", "2021") + "\n", encoding="utf-8")

        assert SeedReader(tmp_path).get_digest() != first_digest

    def test_get_merchant_categories_reads_real_seed(
        self, real_seeds: SeedReader
    ) -> None:
        """SRC-R.1: the generator reads the MCCs from the same seed file as dbt."""
        categories = real_seeds.get_merchant_categories()

        assert len(categories) == 20
        segment_counts = Counter(category.segment for category in categories)
        assert segment_counts == {
            "ecommerce": 5,
            "subscriptions": 5,
            "restaurants": 5,
            "retail": 5,
        }
        assert (
            MerchantCategory("5812", "Eating Places and Restaurants", "restaurants")
            in categories
        )

    def test_create_merchant_categories_missing_columns_raises_error(
        self, tmp_path: Path
    ) -> None:
        write_categories_seed(tmp_path, "5812,Restaurants", header="mcc,description")

        with pytest.raises(
            KeyError,
            match=r"merchant_categories.csv is missing the columns \['segment'\]",
        ):
            SeedReader(tmp_path)

    @pytest.mark.parametrize("mcc", ["581", "58A2", ""])
    def test_create_invalid_mcc_raises_error(self, tmp_path: Path, mcc: str) -> None:
        write_categories_seed(
            tmp_path, VALID_CATEGORY_LINE, f"{mcc},Bakeries,restaurants"
        )

        with pytest.raises(
            ValueError, match=re.escape(f"line 3: mcc {mcc!r} is not 4 digits")
        ):
            SeedReader(tmp_path)

    @pytest.mark.parametrize(
        ("seed_line", "missing_column"),
        [("5462,Bakeries", "segment"), ("5462", "description")],
    )
    def test_create_category_row_with_missing_field_raises_error(
        self, tmp_path: Path, seed_line: str, missing_column: str
    ) -> None:
        write_categories_seed(tmp_path, VALID_CATEGORY_LINE, seed_line)

        with pytest.raises(
            ValueError, match=re.escape(f"line 3: {missing_column} is missing")
        ):
            SeedReader(tmp_path)

    def test_create_duplicate_mcc_raises_error(self, tmp_path: Path) -> None:
        write_categories_seed(tmp_path, VALID_CATEGORY_LINE, "5812,Caterers,restaurants")

        with pytest.raises(ValueError, match="mcc 5812 appears on lines 2 and 3"):
            SeedReader(tmp_path)

    def test_get_reason_codes_reads_the_seed(self, real_seeds: SeedReader) -> None:
        """SRC-R.1: the generator reads the reason codes from the same seed file as
        dbt: 20 codes, and every category has codes on both networks."""
        reason_codes = real_seeds.get_reason_codes()

        assert len(reason_codes) == 20
        for network in ("visa", "mastercard"):
            assert {
                code.reason_category for code in reason_codes if code.network == network
            } == set(REASON_CATEGORIES)
        assert (
            ReasonCode("visa", "13.2", "subscription_cancelled", date(2020, 1, 1), None)
            in reason_codes
        )

    def test_get_reason_codes_reads_valid_to(self, tmp_path: Path) -> None:
        write_only_reason_codes_seed(
            tmp_path, "visa,10.3,fraud,Other Fraud,2020-01-01,2025-07-01"
        )

        reason_codes = SeedReader(tmp_path).get_reason_codes()

        assert reason_codes == (
            ReasonCode("visa", "10.3", "fraud", date(2020, 1, 1), date(2025, 7, 1)),
        )

    def test_get_reason_codes_unknown_category_raises_error(self, tmp_path: Path) -> None:
        write_only_reason_codes_seed(
            tmp_path, VALID_REASON_CODE_LINE, "visa,99.9,billing,Billing,2020-01-01,"
        )

        with pytest.raises(
            ValueError,
            match=re.escape("line 3: reason_category 'billing' is not one of ['fraud'"),
        ):
            SeedReader(tmp_path)

    @pytest.mark.parametrize("valid_to", ["2019-12-31", "2020-01-01"])
    def test_get_reason_codes_valid_to_before_valid_from_raises_error(
        self, tmp_path: Path, valid_to: str
    ) -> None:
        write_only_reason_codes_seed(
            tmp_path, f"visa,10.3,fraud,Other Fraud,2020-01-01,{valid_to}"
        )

        with pytest.raises(
            ValueError,
            match=f"line 2: valid_to {valid_to} is not after valid_from 2020-01-01",
        ):
            SeedReader(tmp_path)

    def test_get_reason_codes_missing_column_raises_error(self, tmp_path: Path) -> None:
        write_only_reason_codes_seed(
            tmp_path,
            "visa,10.3,Other Fraud,2020-01-01,",
            header="network,reason_code,description,valid_from,valid_to",
        )

        with pytest.raises(
            KeyError,
            match=r"reason_codes.csv is missing the columns \['reason_category'\]",
        ):
            SeedReader(tmp_path)

    @pytest.mark.parametrize(
        ("seed_line", "expected_message"),
        [
            (",10.3,fraud,Other Fraud,2020-01-01,", "line 2: network is empty"),
            ("visa,,fraud,Other Fraud,2020-01-01,", "line 2: reason_code is empty"),
            ("visa,10.3,,Other Fraud,2020-01-01,", "line 2: reason_category is empty"),
            ("visa,10.3,fraud,Other Fraud", "line 2: valid_from is missing"),
            (
                "visa,10.3,fraud,Other Fraud,2020/01/01,",
                "line 2: valid_from '2020/01/01' is not a YYYY-MM-DD date",
            ),
        ],
    )
    def test_get_reason_codes_malformed_row_raises_error(
        self, tmp_path: Path, seed_line: str, expected_message: str
    ) -> None:
        write_only_reason_codes_seed(tmp_path, seed_line)

        with pytest.raises(ValueError, match=re.escape(expected_message)):
            SeedReader(tmp_path)
