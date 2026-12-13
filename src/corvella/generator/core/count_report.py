"""The count reports of the generator steps, for the job's log.

Most generated counts are random: their target is an average, not a promise.
Each step reports what a run generated next to what the run's own scenario
expects, with a range of ± `REPORT_RANGE_STANDARD_DEVIATIONS`, so a job run can
be checked in its log.
"""

import logging
import math
from dataclasses import dataclass

REPORT_RANGE_STANDARD_DEVIATIONS = 4
"""Width of a random count's range around its expected value, in standard
deviations: a correct run falls outside it about 1 time in 15,000."""


@dataclass(frozen=True)
class CountCheck:
    """One count of a step's output, next to what the run's scenario expects.

    Attributes:
        name: What is counted, such as `closures`.
        actual_count: How many the output holds.
        expected_count: How many the scenario expects on average.
        lowest_count: The lowest count still in range.
        highest_count: The highest count still in range; equal to
            `lowest_count` for an exact count.
    """

    name: str
    actual_count: int
    expected_count: float
    lowest_count: float
    highest_count: float

    def is_in_range(self) -> bool:
        """Check whether the actual count is in its range."""
        return self.lowest_count <= self.actual_count <= self.highest_count

    def format_line(self) -> str:
        """Format the check as one log line.

        Returns:
            A line such as `closures: 728 (expected 751, range 690 to 812) ok`.
        """
        verdict = "ok" if self.is_in_range() else "OUT OF RANGE"
        if self.lowest_count == self.highest_count:
            expected_text = f"expected {self.expected_count:.0f}"
        else:
            expected_text = (
                f"expected {self.expected_count:.0f}, "
                f"range {self.lowest_count:.0f} to {self.highest_count:.0f}"
            )
        return f"{self.name}: {self.actual_count} ({expected_text}) {verdict}"


@dataclass(frozen=True)
class CountReport:
    """What a generator step built in a run, for the job's log.

    Attributes:
        title: The report's first line, such as `merchant changes report`.
        info_lines: Lines shown as they are, such as the first records.
        count_checks: The counts, each with its expected value and range.
    """

    title: str
    info_lines: tuple[str, ...]
    count_checks: tuple[CountCheck, ...]

    def list_lines(self) -> list[str]:
        """List the report's lines, without its title.

        Returns:
            The info lines, then one line per count.
        """
        return list(self.info_lines) + [
            count_check.format_line() for count_check in self.count_checks
        ]

    def write_to_log(self, logger: logging.Logger) -> None:
        """Write the report to a log: a count out of its range as a warning.

        Args:
            logger: The log to write to, such as the job's.
        """
        logger.info(self.title)
        for info_line in self.info_lines:
            logger.info(info_line)
        for count_check in self.count_checks:
            if count_check.is_in_range():
                logger.info(count_check.format_line())
                continue
            logger.warning(count_check.format_line())


def check_count_not_below_expected(count_check: CountCheck, table_name: str) -> None:
    """Check that a planner picked as many merchants as asked: none too few qualified.

    A planner that picks up to N eligible merchants can never pick more than N,
    so only a short count is an error.

    Args:
        count_check: A check built by `build_exact_count_check`.
        table_name: What was counted, for the message, such as `changes`.

    Raises:
        ValueError: If the actual count is below the expected one.
    """
    if count_check.actual_count < count_check.expected_count:
        raise ValueError(
            f"the {table_name} have {count_check.actual_count} {count_check.name}, "
            f"expected {count_check.expected_count:.0f}; too few merchants qualify"
        )


def build_exact_count_check(
    name: str, actual_count: int, expected_count: int
) -> CountCheck:
    """Build the check of a count that must be exact.

    Args:
        name: What is counted.
        actual_count: How many the output holds.
        expected_count: How many there must be.

    Returns:
        A check whose range is the expected count alone.
    """
    return CountCheck(name, actual_count, expected_count, expected_count, expected_count)


def build_random_count_check(
    name: str, actual_count: int, expected_count: float, variance: float
) -> CountCheck:
    """Build the check of a random count, its range ± `REPORT_RANGE_STANDARD_DEVIATIONS`.

    Args:
        name: What is counted.
        actual_count: How many the output holds.
        expected_count: The count's average over many runs.
        variance: The count's variance over many runs.

    Returns:
        A check whose range never goes below 0.
    """
    spread = REPORT_RANGE_STANDARD_DEVIATIONS * math.sqrt(variance)
    return CountCheck(
        name,
        actual_count,
        expected_count,
        max(expected_count - spread, 0.0),
        expected_count + spread,
    )


def build_share_count_check(
    name: str, actual_count: int, chance_count: float, share: float
) -> CountCheck:
    """Build the check of a count drawn as a share of chances, each on its own.

    Args:
        name: What is counted.
        actual_count: How many the output holds.
        chance_count: How many chances there were, such as reviewable Mondays.
        share: The chance of each, such as 1% a week.

    Returns:
        A check expecting `chance_count * share`.
    """
    return build_random_count_check(
        name, actual_count, chance_count * share, chance_count * share * (1 - share)
    )


def check_count_matches(count_check: CountCheck, table_name: str, reason: str) -> None:
    """Check that a count equals its expected value, in either direction.

    Used where the count can only differ through a bug, such as a source table
    that must hold one row per version arriving in the window.

    Args:
        count_check: A check built by `build_exact_count_check`.
        table_name: What was counted, for the message, such as `source table`.
        reason: What a difference means, for the message, such as `rows were
            lost or added between the versions and the files`.

    Raises:
        ValueError: If the actual count differs from the expected one.
    """
    if count_check.actual_count == count_check.expected_count:
        return
    raise ValueError(
        f"the {table_name}'s {count_check.name}: {count_check.actual_count}, "
        f"expected {count_check.expected_count:.0f}; {reason}"
    )
