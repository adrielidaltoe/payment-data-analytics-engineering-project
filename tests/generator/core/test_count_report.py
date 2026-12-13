import logging
import re

import pytest

from corvella.generator.core.count_report import (
    CountCheck,
    CountReport,
    build_exact_count_check,
    build_random_count_check,
    build_share_count_check,
    check_count_matches,
    check_count_not_below_expected,
)


class TestCountReport:
    """Tests of CountReport."""

    def test_write_to_log_out_of_range_logs_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A count out of its range is logged as a warning, the rest as info."""
        report = CountReport(
            title="merchant changes report",
            info_lines=("first records: 300 initial extract, 850 onboarding",),
            count_checks=(
                CountCheck("closures", 728, 751.2, 690.4, 812.0),
                CountCheck("tier reviews", 900, 430.0, 347.0, 513.0),
            ),
        )
        logger = logging.getLogger("test_count_report")

        with caplog.at_level(logging.INFO, logger=logger.name):
            report.write_to_log(logger)

        assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
            (logging.INFO, "merchant changes report"),
            (logging.INFO, "first records: 300 initial extract, 850 onboarding"),
            (logging.INFO, "closures: 728 (expected 751, range 690 to 812) ok"),
            (
                logging.WARNING,
                "tier reviews: 900 (expected 430, range 347 to 513) OUT OF RANGE",
            ),
        ]

    def test_list_lines_info_lines_then_checks(self) -> None:
        """The info lines come first, then one line per count."""
        report = CountReport(
            title="merchant changes report",
            info_lines=("first records: 3 initial extract, 8 onboarding",),
            count_checks=(build_exact_count_check("category changes", 4, 5),),
        )

        assert report.list_lines() == [
            "first records: 3 initial extract, 8 onboarding",
            "category changes: 4 (expected 5) OUT OF RANGE",
        ]


class TestBuildRandomCountCheck:
    """Tests of build_random_count_check."""

    def test_build_random_count_check_range_not_below_zero(self) -> None:
        """The range is ± 4 standard deviations, never below 0."""
        wide_check = build_random_count_check("closures", 740, 750.0, 25.0)
        narrow_check = build_random_count_check("suspensions", 0, 2.0, 1.0)

        assert (wide_check.lowest_count, wide_check.highest_count) == (730.0, 770.0)
        assert (narrow_check.lowest_count, narrow_check.highest_count) == (0.0, 6.0)


class TestBuildShareCountCheck:
    """Tests of build_share_count_check."""

    def test_build_share_count_check_binomial_range(self) -> None:
        """A share of chances gives a binomial mean and variance."""
        check = build_share_count_check("tier reviews", 1, 100, 0.01)

        assert check.expected_count == pytest.approx(1.0)
        assert check.lowest_count == 0.0
        assert check.highest_count == pytest.approx(1 + 4 * 0.99**0.5)


class TestCheckCountNotBelowExpected:
    """Tests of check_count_not_below_expected."""

    def test_check_count_not_below_expected_short_raises_error(self) -> None:
        """A count below its exact value stops the report, naming both."""
        short_check = build_exact_count_check("drifting merchants", 55, 58)

        with pytest.raises(
            ValueError,
            match=re.escape(
                "the plans have 55 drifting merchants, expected 58; "
                "too few merchants qualify"
            ),
        ):
            check_count_not_below_expected(short_check, "plans")

    def test_check_count_not_below_expected_exact_passes(self) -> None:
        """A count at its exact value passes."""
        check_count_not_below_expected(
            build_exact_count_check("drifting merchants", 58, 58), "plans"
        )


class TestCheckCountMatches:
    """Tests of check_count_matches."""

    SOURCE_REASON = "rows were lost or added between the versions and the files"
    """The reason the merchants source gives."""

    def test_check_count_matches_short_raises_error(self) -> None:
        """A count below its expected value stops the job, naming both and the reason."""
        short_check = build_exact_count_check("rows", 2349, 2350)

        with pytest.raises(
            ValueError,
            match=re.escape(
                "the source table's rows: 2349, expected 2350; "
                "rows were lost or added between the versions and the files"
            ),
        ):
            check_count_matches(short_check, "source table", self.SOURCE_REASON)

    def test_check_count_matches_too_many_raises_error(self) -> None:
        """A count above its expected value stops the job too."""
        long_check = build_exact_count_check("rows", 2351, 2350)

        with pytest.raises(
            ValueError,
            match=re.escape("the source table's rows: 2351, expected 2350;"),
        ):
            check_count_matches(long_check, "source table", self.SOURCE_REASON)

    def test_check_count_matches_equal_passes(self) -> None:
        """A count at its expected value passes."""
        check_count_matches(
            build_exact_count_check("rows", 2350, 2350),
            "source table",
            self.SOURCE_REASON,
        )
