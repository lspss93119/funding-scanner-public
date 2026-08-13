from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from funding_scanner.config import load_config


def test_cli_values_override_toml_values(tmp_path: Path) -> None:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        "venues = ['binance', 'hyperliquid']\n"
        "refresh_interval_seconds = 30\n"
        "min_net_edge = 0.002\n"
        "display_mode = 'detailed'\n",
        encoding="utf-8",
    )

    config = load_config(
        [
            "--config",
            str(config_path),
            "--refresh",
            "5",
            "--min-net-edge",
            "0.001",
            "--display",
            "compact",
        ]
    )

    assert config.refresh_interval == timedelta(seconds=5)
    assert config.min_net_edge == Decimal("0.001")
    assert config.display_mode == "compact"
    assert config.venues == ("binance", "hyperliquid")


def test_defaults_do_not_invent_fee_overrides() -> None:
    config = load_config([])

    assert config.refresh_interval == timedelta(seconds=10)
    assert config.market_refresh_interval == timedelta(minutes=30)
    assert config.comparison_horizon == timedelta(hours=8)
    assert config.min_net_edge == Decimal("0")
    assert config.high_edge_threshold == Decimal("0.001")
    assert config.show_unknown_fee is True
    assert config.liquidity_policy == "exclude"
    assert config.reference_notional_usd == Decimal("5000")
    assert config.fee_overrides == {}
    assert config.history.enabled is False


def test_cli_limit_and_skip_health_check_override_toml(tmp_path: Path) -> None:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        "limit = 50\nskip_health_check = false\n",
        encoding="utf-8",
    )

    config = load_config(["--config", str(config_path), "--limit", "3", "--skip-health-check"])

    assert config.limit == 3
    assert config.skip_health_check is True


def test_toml_financial_values_are_decimal_and_fee_overrides_are_read_only(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        "min_net_edge = 0.0005\n"
        "max_entry_basis = 0.002\n"
        "[fees.binance]\n"
        "taker = 0.0004\n"
        "[history]\n"
        "enabled = true\n"
        "path = 'history.jsonl'\n",
        encoding="utf-8",
    )

    config = load_config(["--config", str(config_path)])

    assert config.min_net_edge == Decimal("0.0005")
    assert config.max_entry_basis == Decimal("0.002")
    assert config.fee_overrides["binance"] == Decimal("0.0004")
    assert config.history.enabled is True
    assert config.history.path == Path("history.jsonl")

    with pytest.raises(TypeError):
        config.fee_overrides["hyperliquid"] = Decimal("0.001")  # type: ignore[index]


def test_toml_liquidity_policy_can_show_diagnostic_candidates(tmp_path: Path) -> None:
    config_path = tmp_path / "config.toml"
    config_path.write_text("liquidity_policy = 'show'\n", encoding="utf-8")

    config = load_config(["--config", str(config_path)])

    assert config.liquidity_policy == "show"


def test_invalid_decimal_and_interval_values_are_rejected(tmp_path: Path) -> None:
    config_path = tmp_path / "invalid.toml"
    config_path.write_text(
        "refresh_interval_seconds = 0\nmin_net_edge = 'not-a-decimal'\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        load_config(["--config", str(config_path)])


def test_invalid_limits_enum_and_negative_values_are_rejected(tmp_path: Path) -> None:
    config_path = tmp_path / "invalid.toml"
    config_path.write_text(
        "limit = 0\n"
        "display_mode = 'grid'\n"
        "stale_policy = 'ignore'\n"
        "reference_notional_usd = -1\n"
        "funding_time_tolerance_minutes = -2\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        load_config(["--config", str(config_path)])


def test_invalid_liquidity_policy_is_rejected(tmp_path: Path) -> None:
    config_path = tmp_path / "invalid.toml"
    config_path.write_text("liquidity_policy = 'ignore'\n", encoding="utf-8")

    with pytest.raises(ValueError, match="liquidity_policy must be exclude or show"):
        load_config(["--config", str(config_path)])


def test_scanner_and_history_configs_are_frozen() -> None:
    config = load_config([])

    with pytest.raises(FrozenInstanceError):
        config.limit = 1  # type: ignore[misc]
