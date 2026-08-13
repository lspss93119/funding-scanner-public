from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType
from typing import cast

from trading_core.collectors import (
    CollectionError,
    CollectionResult,
    FundingCollector,
    OrderBookCollector,
)
from trading_core.exceptions import (
    ExchangeTimeout,
    ExchangeUnavailable,
    InvalidExchangeData,
    TradingCoreError,
    UnsupportedCapability,
)
from trading_core.exchanges import (
    BulkFundingProvider,
    BulkTopOfBookProvider,
    Capability,
    FundingProvider,
    OrderBookProvider,
    Provider,
    ProviderRegistry,
)
from trading_core.fees import resolve_taker_fee
from trading_core.models import (
    FeeSource,
    FundingOpportunity,
    FundingRate,
    Instrument,
    OrderBook,
    TopOfBook,
    TradingFee,
)
from trading_core.opportunities import FundingArbitrageFinder
from trading_core.policies import FreshnessPolicy

from funding_scanner.config import ScannerConfig
from funding_scanner.universe import MarketUniverse


class LiquidityStatus(StrEnum):
    PASS = "pass"
    FAIL = "fail"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class _LevelOne:
    """Internal level-one enrichment shared by bulk and fallback providers."""

    instrument: Instrument
    bid_price: Decimal | None
    bid_amount: Decimal | None
    ask_price: Decimal | None
    ask_amount: Decimal | None
    received_at: datetime


@dataclass(frozen=True, slots=True)
class EnrichedOpportunity:
    core: FundingOpportunity
    entry_basis: Decimal | None
    liquidity: LiquidityStatus
    long_best_price: Decimal | None
    short_best_price: Decimal | None
    long_top_level_usd_notional: Decimal | None
    short_top_level_usd_notional: Decimal | None
    is_fresh: bool
    is_high_edge: bool

    @property
    def symbol(self) -> str:
        return cast(str, self.core.long_funding.instrument.base)

    @property
    def net_edge(self) -> Decimal | None:
        return cast(Decimal | None, self.core.estimated_fee_adjusted_edge)

    @property
    def long_instrument(self) -> Instrument:
        return self.core.long_funding.instrument

    @property
    def short_instrument(self) -> Instrument:
        return self.core.short_funding.instrument


@dataclass(frozen=True, slots=True)
class ScanResult:
    as_of: datetime
    common_universe_count: int
    usable_count: int
    ranked_opportunities: tuple[EnrichedOpportunity, ...]
    collection_errors: tuple[CollectionError, ...]
    filter_counts: Mapping[str, int]

    def __post_init__(self) -> None:
        object.__setattr__(self, "filter_counts", MappingProxyType(dict(self.filter_counts)))


@dataclass(frozen=True, slots=True)
class FilteredOpportunities:
    ranked: tuple[EnrichedOpportunity, ...]
    filter_counts: Mapping[str, int]

    def __post_init__(self) -> None:
        object.__setattr__(self, "filter_counts", MappingProxyType(dict(self.filter_counts)))


def resolve_instrument_fees(
    instruments: Sequence[Instrument],
    config: ScannerConfig,
) -> dict[Instrument, TradingFee]:
    """Resolve only explicit user fee overrides for the public-only scanner."""
    resolved: dict[Instrument, TradingFee] = {}
    for instrument in instruments:
        override = config.fee_overrides.get(instrument.venue)
        config_fee = (
            None
            if override is None
            else TradingFee(
                venue=instrument.venue,
                maker_fee=None,
                taker_fee=override,
                source=FeeSource.CONFIG,
                instrument=instrument,
            )
        )
        resolved[instrument] = resolve_taker_fee(
            venue=instrument.venue,
            instrument=instrument,
            config_fee=config_fee,
            api_fee=None,
            default_fee=None,
        )
    return resolved


_SNAPSHOT_TIMEOUT = timedelta(seconds=10)


def _instrument_sort_key(instrument: Instrument) -> tuple[str, str, str]:
    return instrument.base, instrument.venue, instrument.venue_symbol


def _empty_collection_result(as_of: datetime) -> CollectionResult[object]:
    return CollectionResult(
        data=(),
        errors=(),
        started_at=as_of,
        completed_at=as_of,
        requests_made=False,
    )


def _failed_bulk_result(
    provider: Provider,
    *,
    error: TradingCoreError,
    as_of: datetime,
) -> CollectionResult[FundingRate]:
    operation = "fetch_funding_rates"
    return CollectionResult(
        data=(),
        errors=(
            CollectionError(
                venue=provider.venue,
                operation=operation,
                instrument=None,
                error=error,
            ),
        ),
        started_at=as_of,
        completed_at=as_of,
        requests_made=True,
    )


async def _collect_funding_for_venue(
    provider: Provider,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> CollectionResult[FundingRate]:
    if Capability.BULK_FUNDING not in provider.capabilities:
        requests = tuple(
            (cast(FundingProvider, provider), instrument) for instrument in instruments
        )
        return await FundingCollector(timeout=_SNAPSHOT_TIMEOUT, clock=clock).collect(requests)

    operation = "fetch_funding_rates"
    try:
        result = await asyncio.wait_for(
            cast(BulkFundingProvider, provider).fetch_funding_rates(instruments),
            timeout=_SNAPSHOT_TIMEOUT.total_seconds(),
        )
    except TimeoutError as error:
        return _failed_bulk_result(
            provider,
            error=ExchangeTimeout(provider.venue, operation, cause=error),
            as_of=clock(),
        )
    except asyncio.CancelledError as error:
        current_task = asyncio.current_task()
        if current_task is not None and current_task.cancelling():
            raise
        return _failed_bulk_result(
            provider,
            error=ExchangeUnavailable(provider.venue, operation, cause=error),
            as_of=clock(),
        )
    except TradingCoreError as error:
        return _failed_bulk_result(provider, error=error, as_of=clock())
    except Exception as error:
        return _failed_bulk_result(
            provider,
            error=ExchangeUnavailable(provider.venue, operation, cause=error),
            as_of=clock(),
        )

    if not isinstance(result, CollectionResult):
        return _failed_bulk_result(
            provider,
            error=InvalidExchangeData(provider.venue, operation),
            as_of=clock(),
        )
    return result


async def _collect_funding(
    registry: ProviderRegistry,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> CollectionResult[FundingRate]:
    grouped: dict[str, list[Instrument]] = {}
    providers: dict[str, Provider] = {}
    missing_errors: list[CollectionError] = []
    for instrument in instruments:
        provider = registry.resolve(instrument.venue)
        if provider is None:
            missing_errors.append(
                CollectionError(
                    venue=instrument.venue,
                    operation="fetch_funding_rates",
                    instrument=instrument,
                    error=UnsupportedCapability(instrument.venue, "fetch_funding_rates"),
                )
            )
            continue
        providers[instrument.venue] = provider
        grouped.setdefault(instrument.venue, []).append(instrument)

    results = await asyncio.gather(
        *(
            _collect_funding_for_venue(
                providers[venue],
                tuple(grouped[venue]),
                clock=clock,
            )
            for venue in sorted(grouped)
        )
    )
    timestamps = [
        timestamp for result in results for timestamp in (result.started_at, result.completed_at)
    ]
    if missing_errors:
        missing_at = clock()
        timestamps.extend((missing_at, missing_at))
    if not timestamps:
        empty_at = clock()
        return cast(CollectionResult[FundingRate], _empty_collection_result(empty_at))

    return CollectionResult(
        data=tuple(item for result in results for item in result.data),
        errors=(
            *missing_errors,
            *(error for result in results for error in result.errors),
        ),
        started_at=min(timestamps),
        completed_at=max(timestamps),
        requests_made=bool(instruments),
    )


def _level_one_from_top_of_book(snapshot: TopOfBook) -> _LevelOne:
    return _LevelOne(
        instrument=snapshot.instrument,
        bid_price=snapshot.bid_price,
        bid_amount=snapshot.bid_amount,
        ask_price=snapshot.ask_price,
        ask_amount=snapshot.ask_amount,
        received_at=snapshot.received_at,
    )


def _level_one_from_order_book(snapshot: OrderBook) -> _LevelOne:
    bid = snapshot.bids[0] if snapshot.bids else None
    ask = snapshot.asks[0] if snapshot.asks else None
    return _LevelOne(
        instrument=snapshot.instrument,
        bid_price=None if bid is None else bid.price,
        bid_amount=None if bid is None else bid.amount,
        ask_price=None if ask is None else ask.price,
        ask_amount=None if ask is None else ask.amount,
        received_at=snapshot.received_at,
    )


def _failed_top_of_book_result(
    provider: Provider,
    *,
    error: TradingCoreError,
    as_of: datetime,
) -> CollectionResult[_LevelOne]:
    return CollectionResult(
        data=(),
        errors=(
            CollectionError(
                venue=provider.venue,
                operation="fetch_top_of_books",
                instrument=None,
                error=error,
            ),
        ),
        started_at=as_of,
        completed_at=as_of,
        requests_made=True,
    )


async def _collect_level_one_for_venue(
    provider: Provider,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> CollectionResult[_LevelOne]:
    if Capability.BULK_TOP_OF_BOOK in provider.capabilities:
        operation = "fetch_top_of_books"
        try:
            result = await asyncio.wait_for(
                cast(BulkTopOfBookProvider, provider).fetch_top_of_books(instruments),
                timeout=_SNAPSHOT_TIMEOUT.total_seconds(),
            )
        except TimeoutError as error:
            return _failed_top_of_book_result(
                provider,
                error=ExchangeTimeout(provider.venue, operation, cause=error),
                as_of=clock(),
            )
        except asyncio.CancelledError as error:
            current_task = asyncio.current_task()
            if current_task is not None and current_task.cancelling():
                raise
            return _failed_top_of_book_result(
                provider,
                error=ExchangeUnavailable(provider.venue, operation, cause=error),
                as_of=clock(),
            )
        except TradingCoreError as error:
            return _failed_top_of_book_result(provider, error=error, as_of=clock())
        except Exception as error:
            return _failed_top_of_book_result(
                provider,
                error=ExchangeUnavailable(provider.venue, operation, cause=error),
                as_of=clock(),
            )

        if not isinstance(result, CollectionResult):
            return _failed_top_of_book_result(
                provider,
                error=InvalidExchangeData(provider.venue, operation),
                as_of=clock(),
            )
        return CollectionResult(
            data=tuple(
                _level_one_from_top_of_book(cast(TopOfBook, snapshot)) for snapshot in result.data
            ),
            errors=result.errors,
            started_at=result.started_at,
            completed_at=result.completed_at,
            requests_made=result.requests_made,
        )

    requests = tuple((cast(OrderBookProvider, provider), instrument) for instrument in instruments)
    result = await OrderBookCollector(timeout=_SNAPSHOT_TIMEOUT, clock=clock).collect(requests)
    return CollectionResult(
        data=tuple(_level_one_from_order_book(snapshot) for snapshot in result.data),
        errors=result.errors,
        started_at=result.started_at,
        completed_at=result.completed_at,
        requests_made=result.requests_made,
    )


async def _collect_level_one(
    registry: ProviderRegistry,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> CollectionResult[_LevelOne]:
    grouped: dict[str, list[Instrument]] = {}
    providers: dict[str, Provider] = {}
    missing_errors: list[CollectionError] = []
    for instrument in instruments:
        provider = registry.resolve(instrument.venue)
        if provider is None:
            missing_errors.append(
                CollectionError(
                    venue=instrument.venue,
                    operation="fetch_top_of_books",
                    instrument=instrument,
                    error=UnsupportedCapability(instrument.venue, "fetch_top_of_books"),
                )
            )
            continue
        providers[instrument.venue] = provider
        grouped.setdefault(instrument.venue, []).append(instrument)

    results = await asyncio.gather(
        *(
            _collect_level_one_for_venue(
                providers[venue],
                tuple(grouped[venue]),
                clock=clock,
            )
            for venue in sorted(grouped)
        )
    )
    timestamps = [
        timestamp for result in results for timestamp in (result.started_at, result.completed_at)
    ]
    if missing_errors:
        missing_at = clock()
        timestamps.extend((missing_at, missing_at))
    if not timestamps:
        empty_at = clock()
        return cast(CollectionResult[_LevelOne], _empty_collection_result(empty_at))

    return CollectionResult(
        data=tuple(item for result in results for item in result.data),
        errors=(
            *missing_errors,
            *(error for result in results for error in result.errors),
        ),
        started_at=min(timestamps),
        completed_at=max(timestamps),
        requests_made=bool(instruments),
    )


def _candidate_instruments(
    opportunities: Sequence[FundingOpportunity],
) -> tuple[Instrument, ...]:
    return tuple(
        sorted(
            {
                instrument
                for opportunity in opportunities
                for instrument in (
                    opportunity.long_funding.instrument,
                    opportunity.short_funding.instrument,
                )
            },
            key=_instrument_sort_key,
        )
    )


def _is_fresh(policy: FreshnessPolicy, received_at: datetime, as_of: datetime) -> bool:
    try:
        return bool(policy.is_fresh(received_at=received_at, as_of=as_of))
    except ValueError:
        return False


def _usd_quote(instrument: Instrument) -> bool:
    return bool(instrument.quote in {"USDT", "USDC"} and instrument.settlement in {"USDT", "USDC"})


def _top_level_notional(
    level_one: _LevelOne | None,
    *,
    side: str,
    instrument: Instrument,
    policy: FreshnessPolicy,
    as_of: datetime,
) -> Decimal | None:
    if level_one is None or not _usd_quote(instrument):
        return None
    if not _is_fresh(policy, level_one.received_at, as_of):
        return None
    price = level_one.ask_price if side == "ask" else level_one.bid_price
    amount = level_one.ask_amount if side == "ask" else level_one.bid_amount
    if price is None or amount is None:
        return None
    return price * amount


def _enrich(
    opportunity: FundingOpportunity,
    *,
    level_one: Mapping[Instrument, _LevelOne],
    freshness_policy: FreshnessPolicy,
    funding_as_of: datetime,
    market_as_of: datetime,
    reference_notional: Decimal,
) -> EnrichedOpportunity:
    long_instrument = opportunity.long_funding.instrument
    short_instrument = opportunity.short_funding.instrument
    long_snapshot = level_one.get(long_instrument)
    short_snapshot = level_one.get(short_instrument)

    long_fresh = _is_fresh(
        freshness_policy,
        opportunity.long_funding.received_at,
        funding_as_of,
    )
    short_fresh = _is_fresh(
        freshness_policy,
        opportunity.short_funding.received_at,
        funding_as_of,
    )
    long_snapshot_fresh = long_snapshot is not None and _is_fresh(
        freshness_policy, long_snapshot.received_at, market_as_of
    )
    short_snapshot_fresh = short_snapshot is not None and _is_fresh(
        freshness_policy, short_snapshot.received_at, market_as_of
    )
    long_ask = (
        long_snapshot.ask_price if long_snapshot_fresh and long_snapshot is not None else None
    )
    short_bid = (
        short_snapshot.bid_price if short_snapshot_fresh and short_snapshot is not None else None
    )
    basis = None
    if long_ask is not None and short_bid is not None:
        basis = (short_bid - long_ask) / long_ask

    long_notional = _top_level_notional(
        long_snapshot,
        side="ask",
        instrument=long_instrument,
        policy=freshness_policy,
        as_of=market_as_of,
    )
    short_notional = _top_level_notional(
        short_snapshot,
        side="bid",
        instrument=short_instrument,
        policy=freshness_policy,
        as_of=market_as_of,
    )
    if long_notional is None or short_notional is None:
        liquidity = LiquidityStatus.UNKNOWN
    elif long_notional >= reference_notional and short_notional >= reference_notional:
        liquidity = LiquidityStatus.PASS
    else:
        liquidity = LiquidityStatus.FAIL

    return EnrichedOpportunity(
        core=opportunity,
        entry_basis=basis,
        liquidity=liquidity,
        long_best_price=long_ask,
        short_best_price=short_bid,
        long_top_level_usd_notional=long_notional,
        short_top_level_usd_notional=short_notional,
        # Funding freshness is evaluated at the end of funding collection. Market
        # freshness is represented by unavailable basis/liquidity below instead
        # of retroactively making the funding pair stale.
        is_fresh=long_fresh and short_fresh,
        is_high_edge=False,
    )


def _rank_key(opportunity: EnrichedOpportunity) -> tuple[object, ...]:
    net_edge = opportunity.core.estimated_fee_adjusted_edge
    return (
        0 if opportunity.is_fresh else 1,
        0 if net_edge is not None else 1,
        -net_edge if net_edge is not None else Decimal("0"),
        -opportunity.core.gross_edge,
        opportunity.symbol,
        opportunity.long_instrument.venue,
        opportunity.long_instrument.venue_symbol,
        opportunity.short_instrument.venue,
        opportunity.short_instrument.venue_symbol,
    )


def filter_and_rank(
    opportunities: Sequence[EnrichedOpportunity],
    config: ScannerConfig,
) -> FilteredOpportunities:
    """Apply scanner-only policy filters and deterministic ordering."""
    counts: Counter[str] = Counter({"candidates": len(opportunities)})
    accepted: list[EnrichedOpportunity] = []
    for opportunity in opportunities:
        net_edge = opportunity.core.estimated_fee_adjusted_edge
        if net_edge is None:
            if not config.show_unknown_fee:
                counts["unknown_fee"] += 1
                continue
        elif net_edge <= config.min_net_edge:
            counts["net_edge_below_minimum"] += 1
            continue

        if config.max_entry_basis is not None:
            if opportunity.entry_basis is None:
                counts["basis_unavailable"] += 1
                continue
            if opportunity.entry_basis > config.max_entry_basis:
                counts["basis_above_maximum"] += 1
                continue

        if config.funding_time_tolerance is not None:
            long_time = opportunity.core.long_time_until_next_funding
            short_time = opportunity.core.short_time_until_next_funding
            if long_time is None or short_time is None:
                counts["timing_unknown"] += 1
                continue
            if abs(long_time - short_time) > config.funding_time_tolerance:
                counts["timing_mismatch"] += 1
                continue

        if config.require_same_settlement_asset and (
            opportunity.long_instrument.settlement != opportunity.short_instrument.settlement
        ):
            counts["settlement_mismatch"] += 1
            continue

        if config.stale_policy == "exclude" and not opportunity.is_fresh:
            counts["stale"] += 1
            continue

        if config.liquidity_policy == "exclude":
            if opportunity.liquidity is LiquidityStatus.FAIL:
                counts["liquidity_below_reference"] += 1
                continue
            if opportunity.liquidity is LiquidityStatus.UNKNOWN:
                counts["liquidity_unknown"] += 1
                continue
        accepted.append(opportunity)

    accepted.sort(key=_rank_key)
    if not config.show_all_pairs:
        best_by_symbol: dict[str, EnrichedOpportunity] = {}
        for opportunity in accepted:
            best_by_symbol.setdefault(opportunity.symbol, opportunity)
        accepted = sorted(best_by_symbol.values(), key=_rank_key)

    ranked = tuple(
        replace(
            opportunity,
            is_high_edge=(
                opportunity.core.estimated_fee_adjusted_edge is not None
                and opportunity.core.estimated_fee_adjusted_edge >= config.high_edge_threshold
            ),
        )
        for opportunity in accepted
    )
    counts["accepted"] = len(ranked)
    return FilteredOpportunities(ranked=ranked, filter_counts=counts)


class ScanEngine:
    """One-shot REST scan over a current immutable metadata universe."""

    def __init__(
        self,
        registry: ProviderRegistry,
        config: ScannerConfig,
        *,
        clock: Callable[[], datetime],
        finder: FundingArbitrageFinder | None = None,
    ) -> None:
        self.registry = registry
        self.config = config
        self.clock = clock
        self.finder = FundingArbitrageFinder() if finder is None else finder

    async def scan(self, universe: MarketUniverse) -> ScanResult:
        instruments = tuple(
            sorted(
                {instrument for symbol in universe.symbols for instrument in symbol.instruments},
                key=_instrument_sort_key,
            )
        )
        funding_result = await _collect_funding(
            self.registry,
            instruments,
            clock=self.clock,
        )
        funding_as_of = self.clock()

        configured_freshness = FreshnessPolicy(max_age=self.config.refresh_interval)
        finder_freshness = (
            configured_freshness
            if self.config.stale_policy == "exclude"
            else FreshnessPolicy(max_age=timedelta.max)
        )
        opportunities = self.finder.find(
            funding_result.data,
            fees=resolve_instrument_fees(instruments, self.config),
            as_of=funding_as_of,
            comparison_horizon=self.config.comparison_horizon,
            freshness_policy=finder_freshness,
            compatibility_policy=universe.matching_policy,
        )
        candidate_instruments = _candidate_instruments(opportunities)
        if candidate_instruments:
            level_one_result = await _collect_level_one(
                self.registry,
                candidate_instruments,
                clock=self.clock,
            )
            market_as_of = self.clock()
        else:
            empty_result = _empty_collection_result(funding_as_of)
            level_one_result = cast(CollectionResult[_LevelOne], empty_result)
            market_as_of = funding_as_of

        level_one = {snapshot.instrument: snapshot for snapshot in level_one_result.data}
        enriched = tuple(
            _enrich(
                opportunity,
                level_one=level_one,
                freshness_policy=configured_freshness,
                funding_as_of=funding_as_of,
                market_as_of=market_as_of,
                reference_notional=self.config.reference_notional_usd,
            )
            for opportunity in opportunities
        )
        filtered = filter_and_rank(enriched, self.config)
        return ScanResult(
            # Keep the public scan timestamp aligned with the funding finder.
            # Funding and market enrichment retain their phase-specific timestamps.
            as_of=funding_as_of,
            common_universe_count=len(universe.symbols),
            usable_count=len(filtered.ranked),
            ranked_opportunities=filtered.ranked,
            collection_errors=(
                *funding_result.errors,
                *level_one_result.errors,
            ),
            filter_counts=filtered.filter_counts,
        )


__all__ = [
    "EnrichedOpportunity",
    "FilteredOpportunities",
    "LiquidityStatus",
    "ScanEngine",
    "ScanResult",
    "filter_and_rank",
    "resolve_instrument_fees",
]
