from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from trading_core.collectors import CollectionResult
from trading_core.exchanges import Capability, ProviderRegistry
from trading_core.matching import CompatibilityPolicy
from trading_core.models import (
    ContractType,
    FundingRate,
    Instrument,
    MarketType,
    OrderBook,
    OrderBookLevel,
    Ticker,
    TopOfBook,
)

from funding_scanner.config import HistoryConfig, ScannerConfig, load_config
from funding_scanner.providers import ProviderBundle
from funding_scanner.universe import STABLECOIN_COMPATIBILITY_POLICY


@dataclass(slots=True)
class FakeCatalogProvider:
    venue: str
    instruments: tuple[Instrument, ...] = ()
    capabilities: frozenset[Capability] = field(
        default_factory=lambda: frozenset({Capability.INSTRUMENT_CATALOG})
    )
    error: BaseException | None = None
    close_calls: int = 0

    async def list_instruments(self) -> tuple[Instrument, ...]:
        if self.error is not None:
            raise self.error
        return self.instruments

    async def close(self) -> None:
        self.close_calls += 1


def fake_catalog_provider(
    venue: str,
    instruments: tuple[Instrument, ...] = (),
    *,
    error: BaseException | None = None,
) -> FakeCatalogProvider:
    return FakeCatalogProvider(venue=venue, instruments=instruments, error=error)


def _instrument(
    venue: str,
    *,
    quote: str,
    settlement: str,
    venue_symbol: str,
    market_type: MarketType = MarketType.PERPETUAL,
) -> Instrument:
    return Instrument(
        venue=venue,
        venue_symbol=venue_symbol,
        base="BTC",
        quote=quote,
        settlement=settlement,
        market_type=market_type,
        contract_type=ContractType.LINEAR,
    )


def btc_usdt_instrument(venue: str) -> Instrument:
    return _instrument(
        venue,
        quote="USDT",
        settlement="USDT",
        venue_symbol="BTC/USDT:USDT",
    )


def btc_usdc_instrument(venue: str) -> Instrument:
    return _instrument(
        venue,
        quote="USDC",
        settlement="USDC",
        venue_symbol="BTC/USDC:USDC",
    )


def btc_spot_instrument(venue: str) -> Instrument:
    return _instrument(
        venue,
        quote="USDT",
        settlement="USDT",
        venue_symbol="BTC/USDT",
        market_type=MarketType.SPOT,
    )


def fixed_clock() -> datetime:
    return datetime(2026, 8, 11, 12, 0, tzinfo=UTC)


@dataclass(slots=True)
class FakeMarketProvider:
    venue: str
    instrument_value: Instrument
    capabilities: frozenset[Capability] = field(
        default_factory=lambda: frozenset(
            {
                Capability.INSTRUMENT_CATALOG,
                Capability.FUNDING_SNAPSHOT,
                Capability.BULK_FUNDING,
                Capability.BULK_TOP_OF_BOOK,
                Capability.TICKER_SNAPSHOT,
                Capability.ORDER_BOOK_SNAPSHOT,
            }
        )
    )
    errors: dict[str, BaseException] = field(default_factory=dict)
    close_calls: int = 0
    bulk_funding_requests: list[tuple[Instrument, ...]] = field(default_factory=list)
    bulk_top_of_book_requests: list[tuple[Instrument, ...]] = field(default_factory=list)

    def _check(self, operation: str) -> None:
        error = self.errors.get(operation)
        if error is not None:
            raise error

    async def list_instruments(self) -> tuple[Instrument, ...]:
        self._check("list_instruments")
        return (self.instrument_value,)

    async def fetch_funding_rate(self, instrument: Instrument) -> FundingRate:
        self._check("fetch_funding_rate")
        rate = Decimal("0.001") if self.venue == "binance" else Decimal("0.009")
        received_at = fixed_clock()
        return FundingRate(
            instrument=instrument,
            rate=rate,
            interval=timedelta(hours=8),
            next_funding_at=received_at + timedelta(hours=8),
            exchange_timestamp=received_at,
            received_at=received_at,
        )

    async def fetch_funding_rates(
        self, instruments: Sequence[Instrument]
    ) -> CollectionResult[FundingRate]:
        requested = tuple(instruments)
        self.bulk_funding_requests.append(requested)
        self._check("fetch_funding_rates")
        received_at = fixed_clock()
        return CollectionResult(
            data=tuple(
                FundingRate(
                    instrument=instrument,
                    rate=Decimal("0.001") if self.venue == "binance" else Decimal("0.009"),
                    interval=timedelta(hours=8),
                    next_funding_at=received_at + timedelta(hours=8),
                    exchange_timestamp=received_at,
                    received_at=received_at,
                )
                for instrument in requested
            ),
            errors=(),
            started_at=received_at,
            completed_at=received_at,
            requests_made=bool(requested),
        )

    async def fetch_ticker(self, instrument: Instrument) -> Ticker:
        self._check("fetch_ticker")
        received_at = fixed_clock()
        return Ticker(
            instrument=instrument,
            bid=Decimal("999"),
            ask=Decimal("1000"),
            last=Decimal("999.5"),
            mark=Decimal("999.5"),
            index=Decimal("999.5"),
            exchange_timestamp=received_at,
            received_at=received_at,
        )

    async def fetch_order_book(self, instrument: Instrument) -> OrderBook:
        self._check("fetch_order_book")
        received_at = fixed_clock()
        return OrderBook(
            instrument=instrument,
            bids=(OrderBookLevel(price=Decimal("999"), amount=Decimal("10")),),
            asks=(OrderBookLevel(price=Decimal("1000"), amount=Decimal("10")),),
            exchange_timestamp=received_at,
            received_at=received_at,
        )

    async def fetch_top_of_books(
        self, instruments: Sequence[Instrument]
    ) -> CollectionResult[TopOfBook]:
        requested = tuple(instruments)
        self.bulk_top_of_book_requests.append(requested)
        self._check("fetch_top_of_books")
        received_at = fixed_clock()
        return CollectionResult(
            data=tuple(
                TopOfBook(
                    instrument=instrument,
                    bid_price=Decimal("999"),
                    bid_amount=Decimal("10"),
                    ask_price=Decimal("1000"),
                    ask_amount=Decimal("10"),
                    received_at=received_at,
                )
                for instrument in requested
            ),
            errors=(),
            started_at=received_at,
            completed_at=received_at,
            requests_made=bool(requested),
        )

    async def close(self) -> None:
        self.close_calls += 1


def fake_provider_bundle_with_btc_on_two_venues() -> ProviderBundle:
    registry = ProviderRegistry()
    closeables: list[FakeMarketProvider] = []
    for venue in ("binance", "hyperliquid"):
        provider = FakeMarketProvider(venue, btc_usdt_instrument(venue))
        registry.register(provider)
        closeables.append(provider)
    return ProviderBundle(registry=registry, closeables=tuple(closeables))


def scanner_config(
    *,
    fee_overrides: dict[str, Decimal] | None = None,
    history_path: Any | None = None,
) -> ScannerConfig:
    config = load_config([])
    history = config.history
    if history_path is not None:
        history = HistoryConfig(enabled=True, path=history_path)
    return replace(
        config,
        fee_overrides={} if fee_overrides is None else fee_overrides,
        history=history,
    )


def stablecoin_policy() -> CompatibilityPolicy:
    return STABLECOIN_COMPATIBILITY_POLICY
