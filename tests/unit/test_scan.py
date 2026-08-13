from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import pytest
from tests.support.fake_providers import fake_catalog_provider
from trading_core.collectors import CollectionError, CollectionResult
from trading_core.exceptions import ExchangeUnavailable, InvalidExchangeData
from trading_core.exchanges import Capability, ProviderRegistry
from trading_core.matching import CompatibilityPolicy, match_instruments
from trading_core.models import (
    ContractType,
    FundingOpportunity,
    FundingRate,
    Instrument,
    MarketType,
    OrderBook,
    OrderBookLevel,
    Ticker,
    TopOfBook,
    TradingFee,
)
from trading_core.opportunities import FundingArbitrageFinder
from trading_core.policies import FreshnessPolicy

from funding_scanner.config import ScannerConfig, load_config
from funding_scanner.scan import (
    EnrichedOpportunity,
    LiquidityStatus,
    ScanEngine,
    filter_and_rank,
)
from funding_scanner.universe import MarketUniverse, MarketUniverseManager, UniverseSymbol

AS_OF = datetime(2026, 8, 11, 12, 0, tzinfo=UTC)
ALL_CAPABILITIES = frozenset(
    {
        Capability.INSTRUMENT_CATALOG,
        Capability.FUNDING_SNAPSHOT,
        Capability.BULK_FUNDING,
        Capability.BULK_TOP_OF_BOOK,
        Capability.TICKER_SNAPSHOT,
        Capability.ORDER_BOOK_SNAPSHOT,
    }
)


def config_with(**changes: Any) -> ScannerConfig:
    return replace(load_config([]), **changes)


def stablecoin_policy() -> CompatibilityPolicy:
    return CompatibilityPolicy(
        allowed_quote_settlement_pairs=frozenset({frozenset({("USDT", "USDT"), ("USDC", "USDC")})})
    )


def instrument(
    venue: str,
    *,
    base: str = "BTC",
    settlement: str = "USDT",
) -> Instrument:
    return Instrument(
        venue=venue,
        venue_symbol=f"{base}/{settlement}:{settlement}",
        base=base,
        quote=settlement,
        settlement=settlement,
        market_type=MarketType.PERPETUAL,
        contract_type=ContractType.LINEAR,
    )


class SnapshotProvider:
    def __init__(
        self,
        venue: str,
        instrument_value: Instrument,
        *,
        received_at: datetime = AS_OF,
        funding_received_at: datetime | None = None,
        market_received_at: datetime | None = None,
        next_funding_at: datetime | None = AS_OF + timedelta(hours=8),
        error_operations: set[str] | None = None,
        capabilities: frozenset[Capability] | None = None,
        bulk_result: CollectionResult[FundingRate] | None = None,
        bulk_top_of_book_result: CollectionResult[TopOfBook] | None = None,
        order_book_error_instruments: frozenset[Instrument] = frozenset(),
        top_bid_price: Decimal = Decimal("999"),
        top_bid_amount: Decimal = Decimal("10"),
        top_ask_price: Decimal = Decimal("1000"),
        top_ask_amount: Decimal = Decimal("10"),
    ) -> None:
        self.venue = venue
        self.capabilities = ALL_CAPABILITIES if capabilities is None else capabilities
        self.instrument_value = instrument_value
        self.funding_received_at = (
            received_at if funding_received_at is None else funding_received_at
        )
        self.market_received_at = received_at if market_received_at is None else market_received_at
        self.next_funding_at = next_funding_at
        self.error_operations = error_operations or set()
        self.bulk_result = bulk_result
        self.bulk_top_of_book_result = bulk_top_of_book_result
        self.order_book_error_instruments = order_book_error_instruments
        self.top_bid_price = top_bid_price
        self.top_bid_amount = top_bid_amount
        self.top_ask_price = top_ask_price
        self.top_ask_amount = top_ask_amount
        self.calls: list[str] = []
        self.single_funding_requests: list[Instrument] = []
        self.bulk_funding_requests: list[tuple[Instrument, ...]] = []
        self.bulk_top_of_book_requests: list[tuple[Instrument, ...]] = []
        self.ticker_requests: list[Instrument] = []
        self.order_book_requests: list[Instrument] = []

    def _check(self, operation: str) -> None:
        self.calls.append(operation)
        if operation in self.error_operations:
            raise RuntimeError(f"{self.venue} {operation} failed")

    async def list_instruments(self) -> tuple[Instrument, ...]:
        self._check("list_instruments")
        return (self.instrument_value,)

    async def fetch_funding_rate(self, instrument: Instrument) -> FundingRate:
        self.single_funding_requests.append(instrument)
        self._check("fetch_funding_rate")
        return self.funding_rate_for(instrument)

    def funding_rate_for(self, instrument: Instrument) -> FundingRate:
        rate = Decimal("0.001") if self.venue == "binance" else Decimal("0.009")
        return FundingRate(
            instrument=instrument,
            rate=rate,
            interval=timedelta(hours=8),
            next_funding_at=self.next_funding_at,
            exchange_timestamp=self.funding_received_at,
            received_at=self.funding_received_at,
        )

    async def fetch_funding_rates(
        self, instruments: Sequence[Instrument]
    ) -> CollectionResult[FundingRate]:
        requested = tuple(instruments)
        self.bulk_funding_requests.append(requested)
        self._check("fetch_funding_rates")
        if self.bulk_result is not None:
            return self.bulk_result
        data = tuple(self.funding_rate_for(instrument) for instrument in requested)
        return CollectionResult(
            data=data,
            errors=(),
            started_at=self.funding_received_at,
            completed_at=self.funding_received_at,
            requests_made=bool(requested),
        )

    async def fetch_ticker(self, instrument: Instrument) -> Ticker:
        self.ticker_requests.append(instrument)
        self._check("fetch_ticker")
        bid = Decimal("999") if self.venue == "hyperliquid" else Decimal("999")
        ask = Decimal("1000") if self.venue == "binance" else Decimal("1000")
        return Ticker(
            instrument=instrument,
            bid=bid,
            ask=ask,
            last=Decimal("1000"),
            mark=Decimal("1000"),
            index=Decimal("1000"),
            exchange_timestamp=self.market_received_at,
            received_at=self.market_received_at,
        )

    async def fetch_top_of_books(
        self, instruments: Sequence[Instrument]
    ) -> CollectionResult[TopOfBook]:
        requested = tuple(instruments)
        self.bulk_top_of_book_requests.append(requested)
        self._check("fetch_top_of_books")
        if self.bulk_top_of_book_result is not None:
            return self.bulk_top_of_book_result
        return CollectionResult(
            data=tuple(
                TopOfBook(
                    instrument=instrument,
                    bid_price=self.top_bid_price,
                    bid_amount=self.top_bid_amount,
                    ask_price=self.top_ask_price,
                    ask_amount=self.top_ask_amount,
                    received_at=self.market_received_at,
                )
                for instrument in requested
            ),
            errors=(),
            started_at=self.market_received_at,
            completed_at=self.market_received_at,
            requests_made=bool(requested),
        )

    async def fetch_order_book(self, instrument: Instrument) -> OrderBook:
        self.order_book_requests.append(instrument)
        self._check("fetch_order_book")
        if instrument in self.order_book_error_instruments:
            raise RuntimeError(f"{self.venue} order book unavailable")
        return OrderBook(
            instrument=instrument,
            bids=(OrderBookLevel(price=self.top_bid_price, amount=self.top_bid_amount),),
            asks=(OrderBookLevel(price=self.top_ask_price, amount=self.top_ask_amount),),
            exchange_timestamp=self.market_received_at,
            received_at=self.market_received_at,
        )


def btc_common_universe(
    *,
    long_instrument: Instrument | None = None,
    short_instrument: Instrument | None = None,
) -> MarketUniverse:
    left = long_instrument or instrument("binance")
    right = short_instrument or instrument("hyperliquid")
    match = match_instruments(left, right, policy=stablecoin_policy())
    return MarketUniverse(
        built_at=AS_OF,
        symbols=(
            UniverseSymbol(
                symbol="BTC",
                instruments=(left, right),
                matches=(match,),
            ),
        ),
        matching_policy=stablecoin_policy(),
    )


def scan_engine_with_fake_registry(
    config: ScannerConfig,
    *,
    received_at: datetime = AS_OF,
    funding_received_at: datetime | None = None,
    market_received_at: datetime | None = None,
    next_funding_at: datetime | None = AS_OF + timedelta(hours=8),
    error_operations: set[tuple[str, str]] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> ScanEngine:
    error_operations = error_operations or set()
    registry = ProviderRegistry()
    for venue in ("binance", "hyperliquid"):
        provider = SnapshotProvider(
            venue,
            instrument(venue),
            received_at=received_at,
            funding_received_at=funding_received_at,
            market_received_at=market_received_at,
            next_funding_at=next_funding_at,
            error_operations={
                operation
                for operation_venue, operation in error_operations
                if operation_venue == venue
            },
        )
        registry.register(provider)
    scan_clock = clock if clock is not None else lambda: AS_OF
    return ScanEngine(registry, config, clock=scan_clock)


class CollectionTimeline:
    def __init__(self, *, funding_as_of: datetime, enrichment_as_of: datetime) -> None:
        self.funding_as_of = funding_as_of
        self.enrichment_as_of = enrichment_as_of
        self.calls: list[datetime] = []

    def __call__(self) -> datetime:
        value = self.funding_as_of if not self.calls else self.enrichment_as_of
        self.calls.append(value)
        return value


class SelectiveFinder:
    def __init__(
        self,
        providers: Sequence[SnapshotProvider],
        *,
        selected_bases: frozenset[str],
        duplicate_first: bool = False,
    ) -> None:
        self.providers = tuple(providers)
        self.selected_bases = selected_bases
        self.duplicate_first = duplicate_first
        self.called_before_enrichment = False

    def find(
        self,
        funding_rates: Sequence[FundingRate],
        *,
        fees: Mapping[Instrument, TradingFee],
        as_of: datetime,
        comparison_horizon: timedelta,
        freshness_policy: FreshnessPolicy,
        compatibility_policy: CompatibilityPolicy,
    ) -> tuple[FundingOpportunity, ...]:
        self.called_before_enrichment = all(
            not provider.ticker_requests
            and not provider.order_book_requests
            and not provider.bulk_top_of_book_requests
            for provider in self.providers
        )
        selected = tuple(
            funding_rate
            for funding_rate in funding_rates
            if funding_rate.instrument.base in self.selected_bases
        )
        opportunities = cast(
            tuple[FundingOpportunity, ...],
            FundingArbitrageFinder().find(
                selected,
                fees=fees,
                as_of=as_of,
                comparison_horizon=comparison_horizon,
                freshness_policy=freshness_policy,
                compatibility_policy=compatibility_policy,
            ),
        )
        if self.duplicate_first and opportunities:
            return (*opportunities, opportunities[0])
        return opportunities


def common_universe_for_bases(bases: Sequence[str]) -> MarketUniverse:
    symbols: list[UniverseSymbol] = []
    for base in bases:
        left = instrument("binance", base=base)
        right = instrument("hyperliquid", base=base)
        symbols.append(
            UniverseSymbol(
                symbol=base,
                instruments=(left, right),
                matches=(match_instruments(left, right, policy=stablecoin_policy()),),
            )
        )
    return MarketUniverse(
        built_at=AS_OF,
        symbols=tuple(symbols),
        matching_policy=stablecoin_policy(),
    )


def registry_with_providers(
    *,
    bases: Sequence[str],
    capabilities: frozenset[Capability] = ALL_CAPABILITIES,
) -> tuple[ProviderRegistry, tuple[SnapshotProvider, SnapshotProvider]]:
    registry = ProviderRegistry()
    providers = tuple(
        SnapshotProvider(
            venue,
            instrument(venue, base=bases[0]),
            capabilities=capabilities,
        )
        for venue in ("binance", "hyperliquid")
    )
    for provider in providers:
        registry.register(provider)
    return registry, cast(tuple[SnapshotProvider, SnapshotProvider], providers)


@pytest.mark.asyncio
async def test_scan_uses_phase_specific_freshness_timestamps() -> None:
    funding_received_at = AS_OF + timedelta(seconds=1)
    funding_as_of = AS_OF + timedelta(seconds=2)
    market_received_at = AS_OF + timedelta(seconds=12)
    enrichment_as_of = AS_OF + timedelta(seconds=13)
    clock = CollectionTimeline(
        funding_as_of=funding_as_of,
        enrichment_as_of=enrichment_as_of,
    )
    engine = scan_engine_with_fake_registry(
        config_with(show_unknown_fee=True),
        received_at=funding_received_at,
        funding_received_at=funding_received_at,
        market_received_at=market_received_at,
        next_funding_at=funding_received_at + timedelta(hours=8),
        clock=clock,
    )

    result = await engine.scan(btc_common_universe())

    assert clock.calls[0] == funding_as_of
    assert clock.calls[-1] == enrichment_as_of
    assert result.as_of == funding_as_of
    assert result.ranked_opportunities
    opportunity = result.ranked_opportunities[0]
    assert opportunity.is_fresh is True
    assert opportunity.core.as_of == funding_as_of
    assert opportunity.entry_basis == Decimal("-0.001")
    assert opportunity.liquidity is LiquidityStatus.PASS
    assert result.filter_counts["accepted"] == 1
    assert "stale" not in result.filter_counts
    assert funding_received_at < funding_as_of < market_received_at < enrichment_as_of


@pytest.mark.asyncio
async def test_scan_excludes_funding_stale_at_funding_phase() -> None:
    funding_received_at = AS_OF
    funding_as_of = AS_OF + timedelta(seconds=11)
    enrichment_as_of = AS_OF + timedelta(seconds=12)
    clock = CollectionTimeline(
        funding_as_of=funding_as_of,
        enrichment_as_of=enrichment_as_of,
    )
    engine = scan_engine_with_fake_registry(
        config_with(show_unknown_fee=True),
        received_at=funding_received_at,
        funding_received_at=funding_received_at,
        clock=clock,
    )

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities == ()
    assert result.usable_count == 0


@pytest.mark.asyncio
async def test_scan_show_policy_marks_funding_stale_at_funding_phase() -> None:
    funding_received_at = AS_OF
    funding_as_of = AS_OF + timedelta(seconds=11)
    market_received_at = AS_OF + timedelta(seconds=12)
    enrichment_as_of = AS_OF + timedelta(seconds=13)
    clock = CollectionTimeline(
        funding_as_of=funding_as_of,
        enrichment_as_of=enrichment_as_of,
    )
    config = config_with(
        show_unknown_fee=True,
        stale_policy="show",
        liquidity_policy="show",
    )
    engine = scan_engine_with_fake_registry(
        config,
        received_at=funding_received_at,
        funding_received_at=funding_received_at,
        market_received_at=market_received_at,
        clock=clock,
    )

    result = await engine.scan(btc_common_universe())

    assert len(result.ranked_opportunities) == 1
    opportunity = result.ranked_opportunities[0]
    assert opportunity.is_fresh is False
    assert opportunity.entry_basis == Decimal("-0.001")
    assert opportunity.liquidity is LiquidityStatus.PASS


@pytest.mark.asyncio
async def test_scan_reports_market_stale_as_unknown_liquidity() -> None:
    funding_received_at = AS_OF + timedelta(seconds=1)
    funding_as_of = AS_OF + timedelta(seconds=2)
    market_received_at = AS_OF + timedelta(seconds=2)
    enrichment_as_of = AS_OF + timedelta(seconds=13)
    clock = CollectionTimeline(
        funding_as_of=funding_as_of,
        enrichment_as_of=enrichment_as_of,
    )
    show_config = config_with(show_unknown_fee=True, liquidity_policy="show")
    engine = scan_engine_with_fake_registry(
        show_config,
        received_at=funding_received_at,
        funding_received_at=funding_received_at,
        market_received_at=market_received_at,
        clock=clock,
    )

    result = await engine.scan(btc_common_universe())

    assert len(result.ranked_opportunities) == 1
    opportunity = result.ranked_opportunities[0]
    assert opportunity.is_fresh is True
    assert opportunity.entry_basis is None
    assert opportunity.liquidity is LiquidityStatus.UNKNOWN

    filtered = filter_and_rank([opportunity], config_with())

    assert filtered.ranked == ()
    assert filtered.filter_counts["liquidity_unknown"] == 1
    assert "stale" not in filtered.filter_counts


@pytest.mark.asyncio
async def test_scan_preserves_future_snapshot_protection_after_collection() -> None:
    received_at = AS_OF + timedelta(seconds=2)
    funding_as_of = AS_OF + timedelta(seconds=1)
    enrichment_as_of = AS_OF + timedelta(seconds=3)
    clock = CollectionTimeline(
        funding_as_of=funding_as_of,
        enrichment_as_of=enrichment_as_of,
    )
    engine = scan_engine_with_fake_registry(
        config_with(show_unknown_fee=True),
        received_at=received_at,
        next_funding_at=received_at + timedelta(hours=8),
        clock=clock,
    )

    with pytest.raises(ValueError, match="received_at cannot be in the future relative to as_of"):
        await engine.scan(btc_common_universe())


@pytest.mark.asyncio
async def test_scan_uses_one_bulk_funding_call_per_venue() -> None:
    engine = scan_engine_with_fake_registry(config_with(show_unknown_fee=True))

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities
    for venue in ("binance", "hyperliquid"):
        provider = cast(SnapshotProvider, engine.registry.require(venue))
        assert provider.calls.count("fetch_funding_rates") == 1
        assert "fetch_funding_rate" not in provider.calls
        assert len(provider.bulk_funding_requests) == 1
        assert len(provider.bulk_funding_requests[0]) == 1


@pytest.mark.asyncio
async def test_scan_falls_back_to_single_funding_provider_without_bulk_capability() -> None:
    registry, providers = registry_with_providers(
        bases=("BTC",),
        capabilities=ALL_CAPABILITIES - {Capability.BULK_FUNDING},
    )
    engine = ScanEngine(registry, config_with(show_unknown_fee=True), clock=lambda: AS_OF)

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities
    for provider in providers:
        assert provider.bulk_funding_requests == []
        assert len(provider.single_funding_requests) == 1
        assert provider.calls.count("fetch_funding_rate") == 1


@pytest.mark.asyncio
async def test_scan_falls_back_to_unique_order_books_without_bulk_top_of_book() -> None:
    registry, providers = registry_with_providers(
        bases=("BTC",),
        capabilities=ALL_CAPABILITIES - {Capability.BULK_TOP_OF_BOOK},
    )
    engine = ScanEngine(registry, config_with(show_unknown_fee=True), clock=lambda: AS_OF)

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities
    for provider in providers:
        assert provider.bulk_top_of_book_requests == []
        assert len(provider.order_book_requests) == 1
        assert provider.ticker_requests == []
    assert result.ranked_opportunities[0].entry_basis == Decimal("-0.001")
    assert result.ranked_opportunities[0].liquidity is LiquidityStatus.PASS


@pytest.mark.asyncio
async def test_scan_uses_hybrid_bulk_and_order_book_capabilities() -> None:
    registry, providers = registry_with_providers(bases=("BTC",))
    hyperliquid = providers[1]
    hyperliquid.capabilities -= {Capability.BULK_TOP_OF_BOOK}
    engine = ScanEngine(registry, config_with(show_unknown_fee=True), clock=lambda: AS_OF)

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities
    binance, hyperliquid = providers
    assert len(binance.bulk_top_of_book_requests) == 1
    assert binance.order_book_requests == []
    assert hyperliquid.bulk_top_of_book_requests == []
    assert len(hyperliquid.order_book_requests) == 1
    assert all(provider.ticker_requests == [] for provider in providers)
    assert result.ranked_opportunities[0].entry_basis == Decimal("-0.001")
    assert result.ranked_opportunities[0].liquidity is LiquidityStatus.PASS


@pytest.mark.asyncio
async def test_scan_finds_before_enrichment_and_requests_only_unique_candidates() -> None:
    bases = tuple(f"ASSET{index:03d}" for index in range(50))
    universe = common_universe_for_bases(bases)
    registry, providers = registry_with_providers(bases=bases)
    finder = SelectiveFinder(
        providers,
        selected_bases=frozenset({"ASSET000", "ASSET001"}),
        duplicate_first=True,
    )
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True, show_all_pairs=True),
        clock=lambda: AS_OF + timedelta(seconds=1),
        finder=finder,
    )

    result = await engine.scan(universe)

    assert finder.called_before_enrichment is True
    assert len(result.ranked_opportunities) == 3
    for provider in providers:
        assert len(provider.bulk_funding_requests) == 1
        assert len(provider.bulk_funding_requests[0]) == 50
        assert len(provider.bulk_top_of_book_requests) == 1
        assert {instrument.base for instrument in provider.bulk_top_of_book_requests[0]} == {
            "ASSET000",
            "ASSET001",
        }
        assert provider.ticker_requests == []
        assert provider.order_book_requests == []
        assert len(provider.bulk_top_of_book_requests[0]) == 2
    assert sum(len(provider.bulk_funding_requests[0]) for provider in providers) == 100
    assert sum(len(provider.bulk_top_of_book_requests[0]) for provider in providers) == 4


@pytest.mark.asyncio
async def test_scan_skips_market_enrichment_when_finder_returns_no_candidates() -> None:
    bases = tuple(f"ASSET{index:03d}" for index in range(10))
    universe = common_universe_for_bases(bases)
    registry, providers = registry_with_providers(bases=bases)
    finder = SelectiveFinder(providers, selected_bases=frozenset())
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True),
        clock=lambda: AS_OF + timedelta(seconds=1),
        finder=finder,
    )

    result = await engine.scan(universe)

    assert result.usable_count == 0
    assert result.ranked_opportunities == ()
    assert result.collection_errors == ()
    for provider in providers:
        assert len(provider.bulk_funding_requests) == 1
        assert provider.bulk_top_of_book_requests == []
        assert provider.ticker_requests == []
        assert provider.order_book_requests == []


@pytest.mark.asyncio
async def test_scan_excludes_inactive_catalog_instrument_from_requests() -> None:
    active_binance = instrument("binance", base="BTC")
    active_hyperliquid = instrument("hyperliquid", base="BTC")
    inactive_binance = replace(instrument("binance", base="OLD"), is_active=False)
    inactive_hyperliquid = replace(instrument("hyperliquid", base="OLD"), is_active=False)

    catalog_registry = ProviderRegistry()
    catalog_registry.register(fake_catalog_provider("binance", (active_binance, inactive_binance)))
    catalog_registry.register(
        fake_catalog_provider("hyperliquid", (active_hyperliquid, inactive_hyperliquid))
    )
    manager = MarketUniverseManager(
        catalog_registry,
        ("binance", "hyperliquid"),
        matching_policy=stablecoin_policy(),
        clock=lambda: AS_OF,
    )
    refresh = await manager.refresh()
    assert refresh.universe is not None
    assert tuple(symbol.symbol for symbol in refresh.universe.symbols) == ("BTC",)

    registry, providers = registry_with_providers(bases=("BTC",))
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True),
        clock=lambda: AS_OF,
    )

    result = await engine.scan(refresh.universe)

    assert result.ranked_opportunities
    for provider in providers:
        assert {item.base for request in provider.bulk_funding_requests for item in request} == {
            "BTC"
        }
        assert {
            item.base for request in provider.bulk_top_of_book_requests for item in request
        } == {"BTC"}
        assert all(item.base != "OLD" for item in provider.single_funding_requests)
        assert all(item.base != "OLD" for item in provider.order_book_requests)


@pytest.mark.asyncio
async def test_scan_retains_partial_bulk_errors_without_dropping_successful_rates() -> None:
    binance = SnapshotProvider("binance", instrument("binance", base="BTC"))
    hyperliquid = SnapshotProvider("hyperliquid", instrument("hyperliquid", base="BTC"))
    sol_binance = instrument("binance", base="SOL")
    btc_binance = instrument("binance", base="BTC")
    btc_hyperliquid = instrument("hyperliquid", base="BTC")
    sol_hyperliquid = instrument("hyperliquid", base="SOL")
    binance.bulk_result = CollectionResult(
        data=(binance.funding_rate_for(btc_binance),),
        errors=(
            CollectionError(
                venue="binance",
                operation="fetch_funding_rates",
                instrument=sol_binance,
                error=InvalidExchangeData("binance", "fetch_funding_rates"),
            ),
        ),
        started_at=AS_OF,
        completed_at=AS_OF,
        requests_made=True,
    )
    hyperliquid.bulk_result = CollectionResult(
        data=(
            hyperliquid.funding_rate_for(btc_hyperliquid),
            hyperliquid.funding_rate_for(sol_hyperliquid),
        ),
        errors=(),
        started_at=AS_OF,
        completed_at=AS_OF,
        requests_made=True,
    )
    registry = ProviderRegistry()
    registry.register(binance)
    registry.register(hyperliquid)
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True),
        clock=lambda: AS_OF + timedelta(seconds=1),
    )

    result = await engine.scan(common_universe_for_bases(("BTC", "SOL")))

    assert result.ranked_opportunities
    assert any(
        error.instrument == sol_binance and error.venue == "binance"
        for error in result.collection_errors
    )
    assert all(
        provider.calls.count("fetch_funding_rates") == 1 for provider in (binance, hyperliquid)
    )


@pytest.mark.asyncio
async def test_scan_retains_partial_bulk_top_of_book_errors() -> None:
    binance = SnapshotProvider("binance", instrument("binance", base="BTC"))
    hyperliquid = SnapshotProvider("hyperliquid", instrument("hyperliquid", base="BTC"))
    btc_binance = instrument("binance", base="BTC")
    sol_binance = instrument("binance", base="SOL")
    binance.bulk_top_of_book_result = CollectionResult(
        data=(
            TopOfBook(
                instrument=btc_binance,
                bid_price=Decimal("999"),
                bid_amount=Decimal("10"),
                ask_price=Decimal("1000"),
                ask_amount=Decimal("10"),
                received_at=AS_OF,
            ),
        ),
        errors=(
            CollectionError(
                venue="binance",
                operation="fetch_top_of_books",
                instrument=sol_binance,
                error=InvalidExchangeData("binance", "fetch_top_of_books"),
            ),
        ),
        started_at=AS_OF,
        completed_at=AS_OF,
        requests_made=True,
    )
    registry = ProviderRegistry()
    registry.register(binance)
    registry.register(hyperliquid)
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True, show_all_pairs=True, liquidity_policy="show"),
        clock=lambda: AS_OF + timedelta(seconds=1),
    )

    result = await engine.scan(common_universe_for_bases(("BTC", "SOL")))

    assert len(result.ranked_opportunities) == 2
    complete = next(item for item in result.ranked_opportunities if item.symbol == "BTC")
    partial = next(item for item in result.ranked_opportunities if item.symbol == "SOL")
    assert complete.entry_basis == Decimal("-0.001")
    assert complete.liquidity is LiquidityStatus.PASS
    assert partial.entry_basis is None
    assert partial.liquidity is LiquidityStatus.UNKNOWN
    assert any(
        error.operation == "fetch_top_of_books" and error.instrument == sol_binance
        for error in result.collection_errors
    )
    assert len(binance.bulk_top_of_book_requests) == 1
    assert binance.order_book_requests == []


@pytest.mark.asyncio
async def test_scan_keeps_other_fallback_order_books_after_one_failure() -> None:
    fallback_capabilities = ALL_CAPABILITIES - {Capability.BULK_TOP_OF_BOOK}
    sol_hyperliquid = instrument("hyperliquid", base="SOL")
    binance = SnapshotProvider(
        "binance",
        instrument("binance", base="BTC"),
        capabilities=fallback_capabilities,
    )
    hyperliquid = SnapshotProvider(
        "hyperliquid",
        instrument("hyperliquid", base="BTC"),
        capabilities=fallback_capabilities,
        order_book_error_instruments=frozenset({sol_hyperliquid}),
    )
    registry = ProviderRegistry()
    registry.register(binance)
    registry.register(hyperliquid)
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True, show_all_pairs=True, liquidity_policy="show"),
        clock=lambda: AS_OF + timedelta(seconds=1),
    )

    result = await engine.scan(common_universe_for_bases(("BTC", "SOL")))

    assert len(result.ranked_opportunities) == 2
    complete = next(item for item in result.ranked_opportunities if item.symbol == "BTC")
    partial = next(item for item in result.ranked_opportunities if item.symbol == "SOL")
    assert complete.entry_basis == Decimal("-0.001")
    assert complete.liquidity is LiquidityStatus.PASS
    assert partial.entry_basis is None
    assert partial.liquidity is LiquidityStatus.UNKNOWN
    assert any(
        error.operation == "fetch_order_book" and error.instrument == sol_hyperliquid
        for error in result.collection_errors
    )
    assert all(len(provider.order_book_requests) == 2 for provider in (binance, hyperliquid))
    assert all(provider.bulk_top_of_book_requests == [] for provider in (binance, hyperliquid))
    assert all(provider.ticker_requests == [] for provider in (binance, hyperliquid))


@pytest.mark.asyncio
async def test_scan_normalizes_whole_bulk_failure_without_creating_opportunities() -> None:
    registry = ProviderRegistry()
    binance = SnapshotProvider("binance", instrument("binance", base="BTC"))
    hyperliquid = SnapshotProvider(
        "hyperliquid",
        instrument("hyperliquid", base="BTC"),
        error_operations={"fetch_funding_rates"},
    )
    registry.register(binance)
    registry.register(hyperliquid)
    engine = ScanEngine(
        registry,
        config_with(show_unknown_fee=True),
        clock=lambda: AS_OF + timedelta(seconds=1),
    )

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities == ()
    failures = [
        error
        for error in result.collection_errors
        if error.venue == "hyperliquid" and error.operation == "fetch_funding_rates"
    ]
    assert len(failures) == 1
    assert failures[0].instrument is None
    assert isinstance(failures[0].error, ExchangeUnavailable)
    assert binance.ticker_requests == []
    assert hyperliquid.ticker_requests == []


@pytest.mark.asyncio
async def test_scan_uses_later_enrichment_as_of_for_market_snapshot_freshness() -> None:
    funding_received_at = AS_OF
    funding_as_of = AS_OF + timedelta(seconds=2)
    market_received_at = AS_OF + timedelta(seconds=3)
    enrichment_as_of = AS_OF + timedelta(seconds=4)
    clock = CollectionTimeline(
        funding_as_of=funding_as_of,
        enrichment_as_of=enrichment_as_of,
    )
    engine = scan_engine_with_fake_registry(
        config_with(show_unknown_fee=True),
        received_at=AS_OF,
        funding_received_at=funding_received_at,
        market_received_at=market_received_at,
        clock=clock,
    )

    result = await engine.scan(btc_common_universe())

    opportunity = result.ranked_opportunities[0]
    assert result.as_of == funding_as_of
    assert opportunity.core.as_of == funding_as_of
    assert opportunity.entry_basis == Decimal("-0.001")
    assert opportunity.liquidity is LiquidityStatus.PASS
    assert funding_received_at < funding_as_of < market_received_at < enrichment_as_of


@pytest.mark.asyncio
async def test_scan_fails_closed_for_future_market_snapshot() -> None:
    clock = CollectionTimeline(
        funding_as_of=AS_OF + timedelta(seconds=1),
        enrichment_as_of=AS_OF + timedelta(seconds=2),
    )
    engine = scan_engine_with_fake_registry(
        config_with(show_unknown_fee=True, liquidity_policy="show"),
        received_at=AS_OF,
        market_received_at=AS_OF + timedelta(seconds=3),
        clock=clock,
    )

    result = await engine.scan(btc_common_universe())

    opportunity = result.ranked_opportunities[0]
    assert opportunity.entry_basis is None
    assert opportunity.liquidity is LiquidityStatus.UNKNOWN


@pytest.mark.asyncio
async def test_scan_uses_core_finder_and_keeps_unknown_fee_as_none() -> None:
    config = config_with(show_unknown_fee=True, fee_overrides={})
    engine = scan_engine_with_fake_registry(config)

    result = await engine.scan(btc_common_universe())

    assert len(result.ranked_opportunities) == 1
    opportunity = result.ranked_opportunities[0]
    assert opportunity.core.estimated_fee_adjusted_edge is None
    assert opportunity.is_high_edge is False


@pytest.mark.asyncio
async def test_basis_and_liquidity_do_not_change_core_net_edge() -> None:
    config = config_with(
        fee_overrides={"binance": Decimal("0.0005"), "hyperliquid": Decimal("0.0005")}
    )
    engine = scan_engine_with_fake_registry(config)

    result = await engine.scan(btc_common_universe())

    opportunity = result.ranked_opportunities[0]
    assert opportunity.entry_basis == Decimal("-0.001")
    assert opportunity.liquidity is LiquidityStatus.PASS
    assert opportunity.core.gross_edge == Decimal("0.008")
    assert opportunity.core.estimated_fee_adjusted_edge == Decimal("0.006")


def test_filter_and_rank_admits_liquidity_pass_by_default() -> None:
    opportunity = _manual_enriched(Decimal("0.006"), symbol="BTC")

    filtered = filter_and_rank([opportunity], config_with())

    assert len(filtered.ranked) == 1
    assert filtered.ranked[0].core == opportunity.core
    assert filtered.ranked[0].liquidity is LiquidityStatus.PASS
    assert filtered.filter_counts["accepted"] == 1


def test_filter_and_rank_excludes_liquidity_fail_on_long_side() -> None:
    opportunity = _manual_enriched(
        Decimal("0.006"),
        symbol="BTC",
        liquidity=LiquidityStatus.FAIL,
        long_notional=Decimal("4999"),
        short_notional=Decimal("10000"),
    )

    filtered = filter_and_rank([opportunity], config_with())

    assert filtered.ranked == ()
    assert filtered.filter_counts["liquidity_below_reference"] == 1


def test_filter_and_rank_excludes_liquidity_fail_on_short_side() -> None:
    opportunity = _manual_enriched(
        Decimal("0.006"),
        symbol="BTC",
        liquidity=LiquidityStatus.FAIL,
        long_notional=Decimal("10000"),
        short_notional=Decimal("4999"),
    )

    filtered = filter_and_rank([opportunity], config_with())

    assert filtered.ranked == ()
    assert filtered.filter_counts["liquidity_below_reference"] == 1


@pytest.mark.asyncio
async def test_scan_accepts_exact_reference_notional_threshold() -> None:
    registry = ProviderRegistry()
    binance = SnapshotProvider(
        "binance",
        instrument("binance"),
        top_ask_price=Decimal("1000"),
        top_ask_amount=Decimal("5"),
    )
    hyperliquid = SnapshotProvider(
        "hyperliquid",
        instrument("hyperliquid"),
        top_bid_price=Decimal("1000"),
        top_bid_amount=Decimal("5"),
    )
    registry.register(binance)
    registry.register(hyperliquid)
    engine = ScanEngine(registry, config_with(), clock=lambda: AS_OF)

    result = await engine.scan(btc_common_universe())

    assert len(result.ranked_opportunities) == 1
    opportunity = result.ranked_opportunities[0]
    assert opportunity.liquidity is LiquidityStatus.PASS
    assert opportunity.long_top_level_usd_notional == Decimal("5000")
    assert opportunity.short_top_level_usd_notional == Decimal("5000")


def test_filter_and_rank_excludes_unknown_liquidity_by_default() -> None:
    opportunity = _manual_enriched(
        Decimal("0.006"), symbol="BTC", liquidity=LiquidityStatus.UNKNOWN
    )

    filtered = filter_and_rank([opportunity], config_with())

    assert filtered.ranked == ()
    assert filtered.filter_counts["liquidity_unknown"] == 1


def test_zero_reference_notional_does_not_disable_unknown_gate() -> None:
    opportunity = _manual_enriched(
        Decimal("0.006"), symbol="BTC", liquidity=LiquidityStatus.UNKNOWN
    )

    filtered = filter_and_rank([opportunity], config_with(reference_notional_usd=Decimal("0")))

    assert filtered.ranked == ()
    assert filtered.filter_counts["liquidity_unknown"] == 1


def test_filter_and_rank_show_policy_preserves_liquidity_fail() -> None:
    opportunity = _manual_enriched(Decimal("0.006"), symbol="BTC", liquidity=LiquidityStatus.FAIL)

    filtered = filter_and_rank([opportunity], config_with(liquidity_policy="show"))

    assert len(filtered.ranked) == 1
    assert filtered.ranked[0].core == opportunity.core
    assert filtered.ranked[0].liquidity is LiquidityStatus.FAIL
    assert "liquidity_below_reference" not in filtered.filter_counts


def test_filter_and_rank_show_policy_preserves_liquidity_unknown() -> None:
    opportunity = _manual_enriched(
        Decimal("0.006"), symbol="BTC", liquidity=LiquidityStatus.UNKNOWN
    )

    filtered = filter_and_rank([opportunity], config_with(liquidity_policy="show"))

    assert len(filtered.ranked) == 1
    assert filtered.ranked[0].core == opportunity.core
    assert filtered.ranked[0].liquidity is LiquidityStatus.UNKNOWN
    assert "liquidity_unknown" not in filtered.filter_counts


def test_filter_and_rank_puts_unknown_fees_after_numeric_edges() -> None:
    config = config_with(min_net_edge=Decimal("0"))
    known = _manual_enriched(Decimal("0.006"), symbol="BTC")
    unknown = _manual_enriched(None, symbol="ETH")

    filtered = filter_and_rank([unknown, known], config)

    assert filtered.ranked[0].core.estimated_fee_adjusted_edge is not None
    assert filtered.ranked[1].core.estimated_fee_adjusted_edge is None


@pytest.mark.asyncio
async def test_basis_filter_excludes_unavailable_basis() -> None:
    config = config_with(max_entry_basis=Decimal("0.001"))
    engine = scan_engine_with_fake_registry(config)
    result = await engine.scan(btc_common_universe())
    unavailable = replace(result.ranked_opportunities[0], entry_basis=None)

    filtered = filter_and_rank([unavailable], config)

    assert filtered.ranked == ()
    assert filtered.filter_counts["basis_unavailable"] == 1


def test_timing_filter_excludes_unknown_timing() -> None:
    config = config_with(funding_time_tolerance=timedelta(minutes=5))
    opportunity = _manual_enriched(Decimal("0.006"), symbol="BTC", timing=None)

    filtered = filter_and_rank([opportunity], config)

    assert filtered.ranked == ()
    assert filtered.filter_counts["timing_unknown"] == 1


def test_settlement_filter_excludes_unequal_settlement() -> None:
    config = config_with(require_same_settlement_asset=True)
    opportunity = _manual_enriched(Decimal("0.006"), symbol="BTC", settlements=("USDT", "USDC"))

    filtered = filter_and_rank([opportunity], config)

    assert filtered.ranked == ()
    assert filtered.filter_counts["settlement_mismatch"] == 1


def test_minimum_edge_is_strict_and_high_edge_is_inclusive() -> None:
    opportunity = _manual_enriched(Decimal("0.006"), symbol="BTC")
    config = config_with(min_net_edge=Decimal("0.006"), high_edge_threshold=Decimal("0.006"))

    filtered = filter_and_rank([opportunity], config)

    assert filtered.ranked == ()
    assert filtered.filter_counts["net_edge_below_minimum"] == 1

    accepted = filter_and_rank([opportunity], replace(config, min_net_edge=Decimal("0.005")))
    assert accepted.ranked[0].is_high_edge is True


@pytest.mark.asyncio
async def test_non_default_refresh_interval_is_used_for_finder_freshness() -> None:
    config = config_with(refresh_interval=timedelta(seconds=3))
    engine = scan_engine_with_fake_registry(
        config,
        received_at=AS_OF - timedelta(seconds=4),
    )

    result = await engine.scan(btc_common_universe())

    assert result.ranked_opportunities == ()


@pytest.mark.asyncio
async def test_snapshot_failure_is_reported_without_reusing_previous_data() -> None:
    config = config_with(show_unknown_fee=True, liquidity_policy="show")
    engine = scan_engine_with_fake_registry(
        config,
        error_operations={("hyperliquid", "fetch_top_of_books")},
    )

    result = await engine.scan(btc_common_universe())

    assert result.collection_errors
    assert result.ranked_opportunities[0].entry_basis is None
    assert result.ranked_opportunities[0].liquidity is LiquidityStatus.UNKNOWN


def _manual_enriched(
    net_edge: Decimal | None,
    *,
    symbol: str,
    timing: tuple[timedelta | None, timedelta | None] | None = (
        timedelta(hours=1),
        timedelta(hours=1),
    ),
    settlements: tuple[str, str] = ("USDT", "USDT"),
    liquidity: LiquidityStatus = LiquidityStatus.PASS,
    long_notional: Decimal = Decimal("10000"),
    short_notional: Decimal = Decimal("10000"),
) -> EnrichedOpportunity:
    left = instrument("binance", base=symbol, settlement=settlements[0])
    right = instrument("hyperliquid", base=symbol, settlement=settlements[1])

    def future(delta: timedelta | None) -> datetime | None:
        return None if timing is None or delta is None else AS_OF + delta

    left_funding = FundingRate(
        instrument=left,
        rate=Decimal("0.001"),
        interval=timedelta(hours=8),
        next_funding_at=future(timing[0] if timing is not None else None),
        exchange_timestamp=AS_OF,
        received_at=AS_OF,
    )
    right_funding = FundingRate(
        instrument=right,
        rate=Decimal("0.009"),
        interval=timedelta(hours=8),
        next_funding_at=future(timing[1] if timing is not None else None),
        exchange_timestamp=AS_OF,
        received_at=AS_OF,
    )
    from trading_core.models import FeeSource, FundingOpportunity, TradingFee

    unknown_fee = TradingFee(
        venue="binance",
        maker_fee=None,
        taker_fee=None,
        source=FeeSource.UNKNOWN,
        instrument=left,
    )
    core = FundingOpportunity(
        long_funding=left_funding,
        short_funding=right_funding,
        as_of=AS_OF,
        comparison_horizon=timedelta(hours=8),
        long_normalized_rate=Decimal("0.001"),
        short_normalized_rate=Decimal("0.009"),
        gross_edge=Decimal("0.008"),
        estimated_fee_adjusted_edge=net_edge,
        long_open_fee=unknown_fee,
        short_open_fee=unknown_fee,
        long_close_fee=unknown_fee,
        short_close_fee=unknown_fee,
        round_trip_fee_rate=None,
        long_next_funding_at=left_funding.next_funding_at,
        short_next_funding_at=right_funding.next_funding_at,
        long_time_until_next_funding=timing[0] if timing is not None else None,
        short_time_until_next_funding=timing[1] if timing is not None else None,
        match_quality=match_instruments(left, right, policy=stablecoin_policy()).quality,
    )
    return EnrichedOpportunity(
        core=core,
        entry_basis=Decimal("-0.001"),
        liquidity=liquidity,
        long_best_price=Decimal("1000"),
        short_best_price=Decimal("999"),
        long_top_level_usd_notional=long_notional,
        short_top_level_usd_notional=short_notional,
        is_fresh=True,
        is_high_edge=False,
    )
