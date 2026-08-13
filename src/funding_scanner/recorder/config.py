from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_DEFAULT_DATABASE_PATH = Path("data/market-history.duckdb")
_RECORDER_VENUES = ("binance", "hyperliquid")


@dataclass(frozen=True, slots=True)
class RecorderConfig:
    """Fixed-venue recorder settings with a deliberately small surface area."""

    venues: tuple[str, ...] = _RECORDER_VENUES
    database_path: Path = _DEFAULT_DATABASE_PATH
    sample_minute_utc: int = 5


def _read_config(path: Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        with path.open("rb") as handle:
            value = tomllib.load(handle)
    except OSError as error:
        raise ValueError(f"unable to read config file {path}: {error}") from error
    if not isinstance(value, dict):
        raise ValueError("configuration root must be a TOML table")
    return value


def _recorder_table(raw: dict[str, Any]) -> dict[str, Any]:
    value = raw.get("recorder", {})
    if not isinstance(value, dict):
        raise ValueError("recorder must be a TOML table")
    return value


def load_recorder_config(
    *,
    config_path: Path | None = None,
    database_path: Path | None = None,
) -> RecorderConfig:
    """Load recorder-only settings without importing scanner strategy config."""
    raw = _recorder_table(_read_config(config_path))
    configured_database = raw.get("database_path", _DEFAULT_DATABASE_PATH)
    if isinstance(configured_database, Path):
        configured_path = configured_database
    elif isinstance(configured_database, str) and configured_database.strip():
        configured_path = Path(configured_database)
    else:
        raise ValueError("recorder.database_path must be a non-empty string")
    selected_database = database_path or configured_path

    sample_minute = raw.get("sample_minute_utc", 5)
    if isinstance(sample_minute, bool) or not isinstance(sample_minute, int):
        raise ValueError("recorder.sample_minute_utc must be an integer")
    if not 0 <= sample_minute <= 59:
        raise ValueError("recorder.sample_minute_utc must be between 0 and 59")

    return RecorderConfig(
        database_path=selected_database,
        sample_minute_utc=sample_minute,
    )


__all__ = ["RecorderConfig", "load_recorder_config"]
