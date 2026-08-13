from __future__ import annotations

from dataclasses import replace

import pytest
from tests.support.fake_providers import (
    btc_usdc_instrument,
    btc_usdt_instrument,
    fake_catalog_provider,
    fixed_clock,
)
from trading_core.exchanges import ProviderRegistry
from trading_core.matching import CompatibilityPolicy, MatchQuality
from trading_core.models import Instrument

from funding_scanner.universe import MarketUniverseManager


def stablecoin_policy() -> CompatibilityPolicy:
    return CompatibilityPolicy(
        allowed_quote_settlement_pairs=frozenset({frozenset({("USDT", "USDT"), ("USDC", "USDC")})})
    )


def manager_with_catalogs(
    *,
    binance: list[Instrument],
    hyperliquid: list[Instrument],
) -> MarketUniverseManager:
    registry = ProviderRegistry()
    registry.register(fake_catalog_provider("binance", tuple(binance)))
    registry.register(fake_catalog_provider("hyperliquid", tuple(hyperliquid)))
    return MarketUniverseManager(
        registry,
        ("binance", "hyperliquid"),
        matching_policy=stablecoin_policy(),
        clock=fixed_clock,
    )


def set_catalog_failure(manager: MarketUniverseManager, venue: str) -> None:
    provider = manager.registry.require(venue)
    provider.error = RuntimeError(f"{venue} catalog unavailable")


@pytest.mark.asyncio
async def test_common_universe_accepts_exact_and_explicit_stablecoin_matches() -> None:
    manager = manager_with_catalogs(
        binance=[btc_usdt_instrument("binance")],
        hyperliquid=[btc_usdc_instrument("hyperliquid")],
    )

    result = await manager.refresh()

    assert result.reused_previous is False
    assert result.universe is not None
    assert result.universe.symbols[0].symbol == "BTC"
    assert result.universe.symbols[0].matches[0].quality is MatchQuality.COMPATIBLE


@pytest.mark.asyncio
@pytest.mark.parametrize("active_status", [True, None])
async def test_catalog_keeps_active_and_unknown_instruments(
    active_status: bool | None,
) -> None:
    binance = replace(btc_usdt_instrument("binance"), is_active=active_status)
    hyperliquid = replace(btc_usdc_instrument("hyperliquid"), is_active=True)
    manager = manager_with_catalogs(binance=[binance], hyperliquid=[hyperliquid])

    batch = await manager.collect_catalogs()
    result = await manager.refresh()

    assert batch.errors == ()
    assert batch.instruments_by_venue["binance"] == (binance,)
    assert result.universe is not None
    assert result.universe.symbols[0].symbol == "BTC"


@pytest.mark.asyncio
async def test_explicitly_inactive_instruments_are_filtered_before_matching() -> None:
    active_binance = btc_usdt_instrument("binance")
    inactive_binance = replace(
        btc_usdt_instrument("binance"),
        venue_symbol="OLD/USDT:USDT",
        is_active=False,
    )
    active_hyperliquid = btc_usdc_instrument("hyperliquid")
    inactive_hyperliquid = replace(
        btc_usdc_instrument("hyperliquid"),
        venue_symbol="OLD/USDC:USDC",
        is_active=False,
    )
    manager = manager_with_catalogs(
        binance=[active_binance, inactive_binance],
        hyperliquid=[active_hyperliquid, inactive_hyperliquid],
    )

    batch = await manager.collect_catalogs()
    result = await manager.refresh()

    assert tuple(item.base for item in batch.instruments_by_venue["binance"]) == ("BTC",)
    assert tuple(item.base for item in batch.instruments_by_venue["hyperliquid"]) == ("BTC",)
    assert result.universe is not None
    assert tuple(symbol.symbol for symbol in result.universe.symbols) == ("BTC",)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("binance_active", "hyperliquid_active"),
    [(False, True), (True, False), (False, False)],
)
async def test_inactive_instrument_on_either_venue_breaks_common_pair(
    binance_active: bool,
    hyperliquid_active: bool,
) -> None:
    manager = manager_with_catalogs(
        binance=[replace(btc_usdt_instrument("binance"), is_active=binance_active)],
        hyperliquid=[replace(btc_usdc_instrument("hyperliquid"), is_active=hyperliquid_active)],
    )

    result = await manager.refresh()

    assert result.universe is None
    assert result.errors


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("binance_active", "hyperliquid_active"),
    [(None, True), (True, None), (None, None)],
)
async def test_unknown_and_active_statuses_remain_matchable(
    binance_active: bool | None,
    hyperliquid_active: bool | None,
) -> None:
    manager = manager_with_catalogs(
        binance=[replace(btc_usdt_instrument("binance"), is_active=binance_active)],
        hyperliquid=[replace(btc_usdc_instrument("hyperliquid"), is_active=hyperliquid_active)],
    )

    result = await manager.refresh()

    assert result.universe is not None
    assert tuple(symbol.symbol for symbol in result.universe.symbols) == ("BTC",)


@pytest.mark.asyncio
async def test_failed_refresh_retains_previous_catalog_only() -> None:
    manager = manager_with_catalogs(
        binance=[btc_usdt_instrument("binance")],
        hyperliquid=[btc_usdt_instrument("hyperliquid")],
    )
    first = await manager.refresh()
    set_catalog_failure(manager, "hyperliquid")

    second = await manager.refresh()

    assert first.universe is not None
    assert second.universe is first.universe
    assert second.reused_previous is True
    assert second.errors[0].venue == "hyperliquid"


@pytest.mark.asyncio
async def test_spot_only_catalog_is_not_a_common_perpetual_universe() -> None:
    manager = manager_with_catalogs(
        binance=[btc_usdt_instrument("binance")],
        hyperliquid=[],
    )

    result = await manager.refresh()

    assert result.universe is None
    assert result.reused_previous is False
    assert result.errors
