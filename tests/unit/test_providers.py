from __future__ import annotations

from dataclasses import replace
from datetime import timedelta

import pytest
from tests.support.fake_providers import FakeCatalogProvider, fake_catalog_provider
from trading_core.exchanges import Capability, ExchangeConfig, ProviderRegistry

from funding_scanner.config import load_config
from funding_scanner.providers import (
    build_provider_bundle,
    required_capability_errors,
)


def test_required_capabilities_are_checked_without_network() -> None:
    registry = ProviderRegistry()
    registry.register(fake_catalog_provider("binance"))

    errors = required_capability_errors(registry, ["binance"])

    assert "binance:funding_snapshot" in errors
    assert "binance:bulk_top_of_book_or_order_book_snapshot" in errors
    assert not any(error.endswith(":ticker_snapshot") for error in errors)
    assert "binance:instrument_catalog" not in errors


def test_required_capabilities_accept_bulk_top_of_book_without_order_books() -> None:
    registry = ProviderRegistry()
    registry.register(
        FakeCatalogProvider(
            venue="binance",
            capabilities=frozenset(
                {
                    Capability.INSTRUMENT_CATALOG,
                    Capability.FUNDING_SNAPSHOT,
                    Capability.BULK_TOP_OF_BOOK,
                }
            ),
        )
    )

    errors = required_capability_errors(registry, ["binance"])

    assert errors == ()


def test_required_capabilities_accept_order_book_fallback_without_bulk_top_of_book() -> None:
    registry = ProviderRegistry()
    registry.register(
        FakeCatalogProvider(
            venue="hyperliquid",
            capabilities=frozenset(
                {
                    Capability.INSTRUMENT_CATALOG,
                    Capability.FUNDING_SNAPSHOT,
                    Capability.ORDER_BOOK_SNAPSHOT,
                }
            ),
        )
    )

    errors = required_capability_errors(registry, ["hyperliquid"])

    assert errors == ()


def test_provider_bundle_uses_public_exchange_config_without_credentials() -> None:
    config = load_config([])
    received: list[tuple[str, ExchangeConfig]] = []

    def factory(exchange_id: str, exchange_config: ExchangeConfig) -> FakeCatalogProvider:
        received.append((exchange_id, exchange_config))
        return fake_catalog_provider(exchange_config.venue)

    bundle = build_provider_bundle(config, adapter_factory=factory)

    assert [exchange_id for exchange_id, _ in received] == ["binance", "hyperliquid"]
    assert all(exchange_config.credentials is None for _, exchange_config in received)
    assert all(exchange_config.timeout == timedelta(seconds=30) for _, exchange_config in received)
    assert bundle.registry.supports("binance", Capability.INSTRUMENT_CATALOG)
    assert len(bundle.closeables) == 2


def test_unknown_configured_venue_fails_before_adapter_creation() -> None:
    config = replace(load_config([]), venues=("binance", "unknown"))
    created: list[str] = []

    def factory(exchange_id: str, exchange_config: ExchangeConfig) -> FakeCatalogProvider:
        created.append(exchange_id)
        return fake_catalog_provider(exchange_config.venue)

    with pytest.raises(ValueError, match="unknown"):
        build_provider_bundle(config, adapter_factory=factory)

    assert created == []
