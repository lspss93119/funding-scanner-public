from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import cast

from trading_core.collectors import CollectionError, CollectionResult, OrderBookCollector
from trading_core.exceptions import (
    ExchangeTimeout,
    ExchangeUnavailable,
    InvalidExchangeData,
    TradingCoreError,
    UnsupportedCapability,
)
from trading_core.exchanges import (
    BulkTopOfBookProvider,
    Capability,
    OrderBookProvider,
    Provider,
    ProviderRegistry,
)
from trading_core.models import Instrument, OrderBook, TopOfBook

from funding_scanner.recorder.models import QuoteObservation

_SNAPSHOT_TIMEOUT = timedelta(seconds=10)
_ORDER_BOOK_MAX_CONCURRENCY = 10


@dataclass(frozen=True, slots=True)
class _VenueCollection:
    observations: tuple[QuoteObservation, ...]
    errors: tuple[CollectionError, ...]


def required_capability_errors(
    registry: ProviderRegistry,
    venues: Sequence[str],
) -> tuple[str, ...]:
    """Check only capabilities needed for raw quote recording."""
    errors: list[str] = []
    for venue in venues:
        if not registry.supports(venue, Capability.INSTRUMENT_CATALOG):
            errors.append(f"{venue}:{Capability.INSTRUMENT_CATALOG.value}")
        if not (
            registry.supports(venue, Capability.BULK_TOP_OF_BOOK)
            or registry.supports(venue, Capability.ORDER_BOOK_SNAPSHOT)
        ):
            errors.append(f"{venue}:bulk_top_of_book_or_order_book_snapshot")
    return tuple(errors)


def _error(
    venue: str,
    operation: str,
    instrument: Instrument | None,
    error: TradingCoreError,
) -> CollectionError:
    return CollectionError(
        venue=venue,
        operation=operation,
        instrument=instrument,
        error=error,
    )


def _failed(
    provider: Provider,
    *,
    operation: str,
    error: TradingCoreError,
    clock: Callable[[], datetime],
) -> _VenueCollection:
    return _VenueCollection(
        observations=(),
        errors=(_error(provider.venue, operation, None, error),),
    )


def _from_top_of_book(snapshot: TopOfBook) -> QuoteObservation:
    return QuoteObservation(
        instrument=snapshot.instrument,
        received_at=snapshot.received_at,
        exchange_timestamp=None,
        bid_price=snapshot.bid_price,
        bid_amount=snapshot.bid_amount,
        ask_price=snapshot.ask_price,
        ask_amount=snapshot.ask_amount,
    )


def _from_order_book(snapshot: OrderBook) -> QuoteObservation | None:
    if not snapshot.bids or not snapshot.asks:
        return None
    bid = snapshot.bids[0]
    ask = snapshot.asks[0]
    return QuoteObservation(
        instrument=snapshot.instrument,
        received_at=snapshot.received_at,
        exchange_timestamp=snapshot.exchange_timestamp,
        bid_price=bid.price,
        bid_amount=bid.amount,
        ask_price=ask.price,
        ask_amount=ask.amount,
    )


async def _collect_bulk(
    provider: Provider,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> _VenueCollection:
    operation = "fetch_top_of_books"
    try:
        result = await asyncio.wait_for(
            cast(BulkTopOfBookProvider, provider).fetch_top_of_books(instruments),
            timeout=_SNAPSHOT_TIMEOUT.total_seconds(),
        )
    except TimeoutError as error:
        return _failed(
            provider,
            operation=operation,
            error=ExchangeTimeout(provider.venue, operation, cause=error),
            clock=clock,
        )
    except asyncio.CancelledError as error:
        current_task = asyncio.current_task()
        if current_task is not None and current_task.cancelling():
            raise
        return _failed(
            provider,
            operation=operation,
            error=ExchangeUnavailable(provider.venue, operation, cause=error),
            clock=clock,
        )
    except TradingCoreError as error:
        return _failed(provider, operation=operation, error=error, clock=clock)
    except Exception as error:
        return _failed(
            provider,
            operation=operation,
            error=ExchangeUnavailable(provider.venue, operation, cause=error),
            clock=clock,
        )

    if not isinstance(result, CollectionResult):
        return _failed(
            provider,
            operation=operation,
            error=InvalidExchangeData(provider.venue, operation),
            clock=clock,
        )

    observations: list[QuoteObservation] = []
    errors = list(result.errors)
    requested = set(instruments)
    for value in result.data:
        if not isinstance(value, TopOfBook):
            errors.append(
                _error(
                    provider.venue,
                    operation,
                    None,
                    InvalidExchangeData(provider.venue, operation),
                )
            )
            continue
        if value.instrument not in requested:
            errors.append(
                _error(
                    provider.venue,
                    operation,
                    value.instrument,
                    InvalidExchangeData(provider.venue, operation),
                )
            )
            continue
        observations.append(_from_top_of_book(value))
    return _VenueCollection(tuple(observations), tuple(errors))


async def _collect_order_books(
    provider: Provider,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> _VenueCollection:
    semaphore = asyncio.Semaphore(_ORDER_BOOK_MAX_CONCURRENCY)

    async def collect_one(instrument: Instrument) -> _VenueCollection:
        async with semaphore:
            result = await OrderBookCollector(
                timeout=_SNAPSHOT_TIMEOUT,
                clock=clock,
            ).collect(((cast(OrderBookProvider, provider), instrument),))
        observations: list[QuoteObservation] = []
        errors = list(result.errors)
        for value in result.data:
            if value.instrument != instrument:
                errors.append(
                    _error(
                        provider.venue,
                        "fetch_order_book",
                        value.instrument,
                        InvalidExchangeData(provider.venue, "fetch_order_book"),
                    )
                )
                continue
            observation = _from_order_book(value)
            if observation is None:
                errors.append(
                    _error(
                        provider.venue,
                        "fetch_order_book",
                        value.instrument,
                        InvalidExchangeData(provider.venue, "fetch_order_book"),
                    )
                )
                continue
            observations.append(observation)
        return _VenueCollection(tuple(observations), tuple(errors))

    results = await asyncio.gather(*(collect_one(instrument) for instrument in instruments))
    return _VenueCollection(
        observations=tuple(
            observation for result in results for observation in result.observations
        ),
        errors=tuple(error for result in results for error in result.errors),
    )


async def _collect_for_venue(
    provider: Provider,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> _VenueCollection:
    if Capability.BULK_TOP_OF_BOOK in provider.capabilities:
        return await _collect_bulk(provider, instruments, clock=clock)
    if Capability.ORDER_BOOK_SNAPSHOT in provider.capabilities:
        return await _collect_order_books(provider, instruments, clock=clock)
    return _VenueCollection(
        observations=(),
        errors=tuple(
            _error(
                provider.venue,
                "fetch_top_of_books",
                instrument,
                UnsupportedCapability(provider.venue, "fetch_top_of_books"),
            )
            for instrument in instruments
        ),
    )


async def collect_quotes(
    registry: ProviderRegistry,
    instruments: Sequence[Instrument],
    *,
    clock: Callable[[], datetime],
) -> _VenueCollection:
    """Collect each unique instrument once using the provider's public path."""
    grouped: dict[str, list[Instrument]] = defaultdict(list)
    providers: dict[str, Provider] = {}
    errors: list[CollectionError] = []
    unique_instruments = tuple(dict.fromkeys(instruments))
    for instrument in unique_instruments:
        provider = registry.resolve(instrument.venue)
        if provider is None:
            errors.append(
                _error(
                    instrument.venue,
                    "fetch_top_of_books",
                    instrument,
                    UnsupportedCapability(instrument.venue, "fetch_top_of_books"),
                )
            )
            continue
        providers[instrument.venue] = provider
        grouped[instrument.venue].append(instrument)

    results = await asyncio.gather(
        *(
            _collect_for_venue(
                providers[venue],
                tuple(grouped[venue]),
                clock=clock,
            )
            for venue in sorted(grouped)
        )
    )
    return _VenueCollection(
        observations=tuple(
            observation for result in results for observation in result.observations
        ),
        errors=tuple(errors + [error for result in results for error in result.errors]),
    )


__all__ = ["collect_quotes", "required_capability_errors"]
