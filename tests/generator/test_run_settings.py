from datetime import date
from pathlib import Path

import pytest

from corvella.generator.run_settings import read_run_settings


@pytest.fixture
def runs_config_path(repository_root: Path) -> Path:
    """Return the path of the real runs config file."""
    return repository_root / "config" / "generator_runs.toml"


class TestReadRunSettings:
    """Tests of read_run_settings, on the real runs config file."""

    def test_full_history_uses_spec_values(self, runs_config_path: Path) -> None:
        """SRC-C.1, SRC-C.3, SRC-C.4: the full run has the spec's window, scale, seed."""
        settings = read_run_settings(runs_config_path, "full_history")

        assert settings == {
            "start_date": date(2024, 11, 1),
            "end_date": date(2026, 10, 31),
            "scale": 0.01,
            "seed": 42,
        }

    def test_test_run_is_two_months_at_smaller_scale(
        self, runs_config_path: Path
    ) -> None:
        full_run = read_run_settings(runs_config_path, "full_history")

        settings = read_run_settings(runs_config_path, "test_run")

        assert settings["start_date"] == date(2026, 9, 1)
        assert settings["end_date"] == date(2026, 10, 31)
        assert settings["scale"] < full_run["scale"]

    def test_unknown_run_raises_error(self, runs_config_path: Path) -> None:
        with pytest.raises(
            KeyError, match="run 'nightly' is not in .*'full_history', 'test_run'"
        ):
            read_run_settings(runs_config_path, "nightly")

    def test_entry_not_a_run_section_raises_error(self, tmp_path: Path) -> None:
        config_path = tmp_path / "runs.toml"
        config_path.write_text(
            'note = "x"\n\n[full_history]\nseed = 42\n', encoding="utf-8"
        )

        with pytest.raises(
            KeyError, match="'note' in .* is a single setting, not a run section"
        ):
            read_run_settings(config_path, "note")
