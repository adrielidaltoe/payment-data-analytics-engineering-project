"""Reads the settings of a generator run from the runs config file.

The config file (`config/generator_runs.toml`) has one section per run, such as
`full_history` and `test_run`, each with the run's history window, scale and
seed. The settings are returned as read; the scenario checks them when it is
created from them.
"""

import tomllib
from pathlib import Path


def read_run_settings(config_path: Path, run_name: str) -> dict[str, object]:
    """Read the settings of one run from the runs config file.

    Args:
        config_path: Path of the TOML config file.
        run_name: Name of the run's section, such as `full_history`.

    Returns:
        The run's settings by name. TOML dates are read as `date` objects.

    Raises:
        KeyError: If the file has no section for `run_name`, or `run_name` is a
            single setting rather than a section.
    """
    with config_path.open("rb") as config_file:
        runs = tomllib.load(config_file)
    if run_name not in runs:
        raise KeyError(
            f"run {run_name!r} is not in {config_path}; its runs are {sorted(runs)}"
        )
    run_settings = runs[run_name]
    if not isinstance(run_settings, dict):
        raise KeyError(
            f"{run_name!r} in {config_path} is a single setting, not a run section"
        )
    return dict(run_settings)
