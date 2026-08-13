from __future__ import annotations

import argparse
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from types import MappingProxyType
from typing import Any

_DEFAULT_VENUES = ("binance", "hyperliquid")
_DEFAULT_HISTORY_PATH = Path("data/funding-history.jsonl")


@dataclass(frozen=True, slots=True)
class HistoryConfig:
    enabled: bool = False
    path: Path = _DEFAULT_HISTORY_PATH


@dataclass(frozen=True, slots=True)
class ScannerConfig:
    venues: tuple[str, ...] = _DEFAULT_VENUES
    refresh_interval: timedelta = timedelta(seconds=10)
    market_refresh_interval: timedelta = timedelta(minutes=30)
    comparison_horizon: timedelta = timedelta(hours=8)
    min_net_edge: Decimal = Decimal("0")
    high_edge_threshold: Decimal = Decimal("0.001")
    limit: int = 20
    display_mode: str = "compact"
    show_all_pairs: bool = False
    show_unknown_fee: bool = True
    reference_notional_usd: Decimal = Decimal("5000")
    liquidity_policy: str = "exclude"
    funding_time_tolerance: timedelta | None = None
    max_entry_basis: Decimal | None = None
    require_same_settlement_asset: bool = False
    stale_policy: str = "exclude"
    fee_overrides: Mapping[str, Decimal] = MappingProxyType({})
    history: HistoryConfig = HistoryConfig()
    skip_health_check: bool = False


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="funding-scanner",
        description="Scan configured venues for funding-rate opportunities.",
    )
    parser.add_argument(
        "--config", type=Path, default=None, help="Optional TOML configuration path"
    )
    parser.add_argument(
        "--refresh",
        dest="refresh_interval_seconds",
        default=argparse.SUPPRESS,
        help="Scan interval in seconds",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=argparse.SUPPRESS,
        help="Maximum displayed opportunities",
    )
    parser.add_argument(
        "--min-net-edge",
        dest="min_net_edge",
        default=argparse.SUPPRESS,
        help="Minimum fee-adjusted edge as a decimal fraction",
    )
    parser.add_argument(
        "--display",
        dest="display_mode",
        choices=("compact", "detailed"),
        default=argparse.SUPPRESS,
        help="Terminal display mode",
    )
    parser.add_argument(
        "--skip-health-check",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Skip provider capability health checks",
    )
    return parser


def _read_toml(path: Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        with path.open("rb") as handle:
            value = tomllib.load(handle)
    except OSError as exc:
        raise ValueError(f"unable to read config file {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError("configuration root must be a TOML table")
    return value


def _decimal(value: Any, *, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"{field} must be a decimal fraction") from exc
    if not result.is_finite():
        raise ValueError(f"{field} must be finite")
    return result


def _positive_seconds(value: Any, *, field: str) -> timedelta:
    try:
        seconds = _decimal(value, field=field)
    except ValueError:
        raise
    if seconds <= 0:
        raise ValueError(f"{field} must be positive")
    return timedelta(seconds=float(seconds))


def _optional_minutes(value: Any, *, field: str) -> timedelta | None:
    if value is None:
        return None
    minutes = _decimal(value, field=field)
    if minutes < 0:
        raise ValueError(f"{field} must not be negative")
    return timedelta(minutes=float(minutes))


def _positive_duration(value: Any, *, field: str, unit: str) -> timedelta:
    amount = _decimal(value, field=field)
    if amount <= 0:
        raise ValueError(f"{field} must be positive")
    if unit == "minutes":
        return timedelta(minutes=float(amount))
    if unit == "hours":
        return timedelta(hours=float(amount))
    if unit == "seconds":
        return timedelta(seconds=float(amount))
    raise AssertionError(f"unsupported duration unit: {unit}")


def _optional_decimal(value: Any, *, field: str, non_negative: bool = False) -> Decimal | None:
    if value is None:
        return None
    result = _decimal(value, field=field)
    if non_negative and result < 0:
        raise ValueError(f"{field} must not be negative")
    return result


def _bool(value: Any, *, field: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{field} must be a boolean")
    return value


def _merge(toml: Mapping[str, Any], cli: Mapping[str, Any]) -> dict[str, Any]:
    values: dict[str, Any] = {
        "venues": _DEFAULT_VENUES,
        "refresh_interval_seconds": 10,
        "market_refresh_interval_minutes": 30,
        "comparison_horizon_hours": 8,
        "min_net_edge": Decimal("0"),
        "high_edge_threshold": Decimal("0.001"),
        "limit": 20,
        "display_mode": "compact",
        "show_all_pairs": False,
        "show_unknown_fee": True,
        "reference_notional_usd": Decimal("5000"),
        "liquidity_policy": "exclude",
        "funding_time_tolerance_minutes": None,
        "max_entry_basis": None,
        "require_same_settlement_asset": False,
        "stale_policy": "exclude",
        "skip_health_check": False,
    }
    values.update({key: value for key, value in toml.items() if key not in {"fees", "history"}})
    values.update(cli)
    return values


def _fee_overrides(raw: Any) -> Mapping[str, Decimal]:
    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ValueError("fees must be a TOML table")
    result: dict[str, Decimal] = {}
    for venue, entry in raw.items():
        if not isinstance(venue, str) or not venue.strip():
            raise ValueError("fee override venue names must be non-empty strings")
        if not isinstance(entry, dict) or "taker" not in entry:
            raise ValueError(f"fees.{venue}.taker is required")
        fee = _decimal(entry["taker"], field=f"fees.{venue}.taker")
        if fee < 0:
            raise ValueError(f"fees.{venue}.taker must not be negative")
        result[venue] = fee
    return MappingProxyType(result)


def _history_config(raw: Any) -> HistoryConfig:
    if raw is None:
        return HistoryConfig()
    if not isinstance(raw, dict):
        raise ValueError("history must be a TOML table")
    enabled = raw.get("enabled", False)
    path = raw.get("path", _DEFAULT_HISTORY_PATH)
    if not isinstance(enabled, bool):
        raise ValueError("history.enabled must be a boolean")
    if not isinstance(path, str) or not path:
        raise ValueError("history.path must be a non-empty string")
    return HistoryConfig(enabled=enabled, path=Path(path))


def load_config(argv: Sequence[str] = ()) -> ScannerConfig:
    parser = _build_parser()
    namespace = parser.parse_args(list(argv))
    cli = vars(namespace).copy()
    config_path = cli.pop("config", None)
    toml = _read_toml(config_path)
    values = _merge(toml, cli)

    venues_raw = values["venues"]
    if (
        not isinstance(venues_raw, (list, tuple))
        or not venues_raw
        or any(not isinstance(venue, str) or not venue.strip() for venue in venues_raw)
    ):
        raise ValueError("venues must be a non-empty list of venue names")
    venues = tuple(venue.strip().lower() for venue in venues_raw)

    display_mode = values["display_mode"]
    if display_mode not in {"compact", "detailed"}:
        raise ValueError("display_mode must be compact or detailed")
    stale_policy = values["stale_policy"]
    if stale_policy not in {"exclude", "show"}:
        raise ValueError("stale_policy must be exclude or show")
    liquidity_policy = values["liquidity_policy"]
    if liquidity_policy not in {"exclude", "show"}:
        raise ValueError("liquidity_policy must be exclude or show")

    limit = values["limit"]
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("limit must be a positive integer")

    reference_notional = _decimal(values["reference_notional_usd"], field="reference_notional_usd")
    if reference_notional < 0:
        raise ValueError("reference_notional_usd must not be negative")

    return ScannerConfig(
        venues=venues,
        refresh_interval=_positive_seconds(
            values["refresh_interval_seconds"], field="refresh_interval_seconds"
        ),
        market_refresh_interval=_positive_duration(
            values["market_refresh_interval_minutes"],
            field="market_refresh_interval_minutes",
            unit="minutes",
        ),
        comparison_horizon=_positive_duration(
            values["comparison_horizon_hours"],
            field="comparison_horizon_hours",
            unit="hours",
        ),
        min_net_edge=_decimal(values["min_net_edge"], field="min_net_edge"),
        high_edge_threshold=_decimal(values["high_edge_threshold"], field="high_edge_threshold"),
        limit=limit,
        display_mode=display_mode,
        show_all_pairs=_bool(values["show_all_pairs"], field="show_all_pairs"),
        show_unknown_fee=_bool(values["show_unknown_fee"], field="show_unknown_fee"),
        reference_notional_usd=reference_notional,
        liquidity_policy=liquidity_policy,
        funding_time_tolerance=_optional_minutes(
            values["funding_time_tolerance_minutes"], field="funding_time_tolerance_minutes"
        ),
        max_entry_basis=_optional_decimal(
            values["max_entry_basis"], field="max_entry_basis", non_negative=True
        ),
        require_same_settlement_asset=_bool(
            values["require_same_settlement_asset"], field="require_same_settlement_asset"
        ),
        stale_policy=stale_policy,
        fee_overrides=_fee_overrides(toml.get("fees")),
        history=_history_config(toml.get("history")),
        skip_health_check=_bool(values["skip_health_check"], field="skip_health_check"),
    )
