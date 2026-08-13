from __future__ import annotations

import json
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest
from tests.support.fake_providers import (
    fake_provider_bundle_with_btc_on_two_venues,
    fixed_clock,
    scanner_config,
    stablecoin_policy,
)

from funding_scanner.history import HistoryWriter
from funding_scanner.presentation import render_compact
from funding_scanner.scan import LiquidityStatus, ScanEngine
from funding_scanner.universe import MarketUniverseManager


@pytest.mark.asyncio
async def test_network_free_funding_scanner_vertical_slice(tmp_path: Path) -> None:
    providers = fake_provider_bundle_with_btc_on_two_venues()
    config = replace(
        scanner_config(
            fee_overrides={
                "binance": Decimal("0.0005"),
                "hyperliquid": Decimal("0.0002"),
            },
            history_path=tmp_path / "funding-history.jsonl",
        ),
        liquidity_policy="show",
    )

    universe_manager = MarketUniverseManager(
        providers.registry,
        config.venues,
        matching_policy=stablecoin_policy(),
        clock=fixed_clock,
    )
    refresh = await universe_manager.refresh()
    assert refresh.universe is not None
    engine = ScanEngine(providers.registry, config, clock=fixed_clock)
    result = await engine.scan(refresh.universe)
    terminal = render_compact(result, config)
    writer = HistoryWriter(config.history.path)
    writer.append(result)
    writer.close()
    history_record = json.loads(config.history.path.read_text(encoding="utf-8").splitlines()[0])

    assert result.common_universe_count == 1
    assert result.usable_count == 1
    assert "BTC" in terminal
    assert "binance" in terminal
    assert "hyperliquid" in terminal
    opportunity = result.ranked_opportunities[0]
    assert opportunity.core.estimated_fee_adjusted_edge == Decimal("0.0066")
    assert opportunity.entry_basis == Decimal("-0.001")
    assert opportunity.liquidity is LiquidityStatus.PASS
    assert history_record["schema_version"] == 1
    assert history_record["net_edge"] == "0.0066"
    assert history_record["entry_basis"] == "-0.001"

    providers.registry.require("hyperliquid").errors["fetch_top_of_books"] = RuntimeError(
        "top of book unavailable"
    )
    partial_result = await engine.scan(refresh.universe)

    assert partial_result.collection_errors
    assert partial_result.ranked_opportunities[0].entry_basis is None
