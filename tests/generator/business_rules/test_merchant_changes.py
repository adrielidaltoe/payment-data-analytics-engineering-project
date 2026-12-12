import pytest

from corvella.generator.business_rules.merchant_changes import format_change_counts


class TestFormatChangeCounts:
    """Tests of format_change_counts."""

    def test_format_change_counts_kinds_in_change_kind_order(self) -> None:
        """The line gives the total, then each kind with a count in ChangeKind
        order, leaving out the kinds at 0."""
        line = format_change_counts(
            "ordinary changes removed",
            {"closure": 3, "tier_review": 14, "name_correction": 0},
        )

        assert line == "ordinary changes removed: 17 (tier_review 14, closure 3)"

    def test_format_change_counts_none_only_total(self) -> None:
        """With no change counted, the line holds only the total."""
        assert format_change_counts("changes without effect", {}) == (
            "changes without effect: 0"
        )

    def test_format_change_counts_unknown_kind_raises_error(self) -> None:
        """A key that is not a ChangeKind value is rejected."""
        with pytest.raises(
            ValueError,
            match=r"unknown change kinds in changes without effect: \['refund'\]",
        ):
            format_change_counts("changes without effect", {"refund": 1})

    def test_format_change_counts_negative_count_raises_error(self) -> None:
        """A negative count is rejected."""
        with pytest.raises(
            ValueError,
            match=r"negative counts in changes without effect: \{'closure': -1\}",
        ):
            format_change_counts("changes without effect", {"closure": -1})
