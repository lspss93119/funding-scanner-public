from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol, cast

from trading_core.exchanges import (
    Capability,
    ExchangeConfig,
    InstrumentCatalogProvider,
    ProviderRegistry,
)
from trading_core.exchanges.ccxt import CCXTAdapter

from funding_scanner.config import ScannerConfig


class CloseableProvider(Protocol):
    """Public provider shape plus the lifecycle method owned by the app edge."""

    venue: str
    capabilities: frozenset[Capability]

    async def close(self) -> None:
        """Release the provider's public market-data resources."""


@dataclass(frozen=True, slots=True)
class ProviderBundle:
    registry: ProviderRegistry
    closeables: tuple[CloseableProvider, ...]


def _default_adapter_factory(
    exchange_id: str,
    exchange_config: ExchangeConfig,
) -> CloseableProvider:
    return cast(CloseableProvider, CCXTAdapter(exchange_id, exchange_config))


def build_provider_bundle(
    config: ScannerConfig,
    *,
    adapter_factory: Callable[[str, ExchangeConfig], CloseableProvider] | None = None,
) -> ProviderBundle:
    """Compose configured public providers without reading credentials."""
    exchange_ids = {"binance": "binance", "hyperliquid": "hyperliquid"}
    unknown = tuple(venue for venue in config.venues if venue not in exchange_ids)
    if unknown:
        raise ValueError(f"unsupported configured venue: {unknown[0]}")

    factory = _default_adapter_factory if adapter_factory is None else adapter_factory
    registry = ProviderRegistry()
    closeables: list[CloseableProvider] = []
    for venue in config.venues:
        exchange_config = ExchangeConfig(
            venue=venue,
            credentials=None,
            timeout=timedelta(seconds=30),
        )
        provider = factory(exchange_ids[venue], exchange_config)
        registry.register(provider)
        closeables.append(provider)
    return ProviderBundle(registry=registry, closeables=tuple(closeables))


def required_capability_errors(
    registry: ProviderRegistry,
    venues: Sequence[str],
) -> tuple[str, ...]:
    """Return missing capability labels without contacting any provider."""
    required = (Capability.INSTRUMENT_CATALOG, Capability.FUNDING_SNAPSHOT)
    errors: list[str] = []
    for venue in venues:
        errors.extend(
            f"{venue}:{capability.value}"
            for capability in required
            if not registry.supports(venue, capability)
        )
        if not (
            registry.supports(venue, Capability.BULK_TOP_OF_BOOK)
            or registry.supports(venue, Capability.ORDER_BOOK_SNAPSHOT)
        ):
            errors.append(f"{venue}:bulk_top_of_book_or_order_book_snapshot")
    return tuple(errors)


def catalog_provider(
    registry: ProviderRegistry,
    venue: str,
) -> InstrumentCatalogProvider:
    """Resolve a catalog provider at the public protocol boundary."""
    provider = registry.require(venue)
    if not registry.supports(venue, Capability.INSTRUMENT_CATALOG):
        raise TypeError(f"provider {venue!r} does not support instrument catalogs")
    return cast(InstrumentCatalogProvider, provider)
