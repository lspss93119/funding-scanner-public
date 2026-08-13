from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import cast

from trading_core.collectors import CollectionError
from trading_core.exceptions import TradingCoreError
from trading_core.exchanges import ProviderRegistry
from trading_core.models import Instrument

from funding_scanner.config import ScannerConfig
from funding_scanner.providers import ProviderBundle
from funding_scanner.recorder.collection import collect_quotes
from funding_scanner.recorder.config import RecorderConfig
from funding_scanner.recorder.models import CaptureSummary, QuoteObservation
from funding_scanner.recorder.schedule import next_hourly_sample
from funding_scanner.recorder.storage import MarketHistoryStore
from funding_scanner.universe import (
    STABLECOIN_COMPATIBILITY_POLICY,
    CatalogError,
    MarketUniverse,
    MarketUniverseManager,
)


class RecorderCatalogError(Exception):
    """A catalog or common-universe refresh error persisted by the recorder."""

    def __init__(self, message: str) -> None:
        super().__init__(message)


def _instrument_sort_key(instrument: Instrument) -> tuple[str, str, str, str, str]:
    return (
        instrument.venue,
        instrument.venue_symbol,
        instrument.quote,
        instrument.settlement,
        instrument.contract_type.value,
    )


def _catalog_collection_error(error: CatalogError) -> CollectionError:
    return CollectionError(
        venue=error.venue,
        operation=error.operation,
        instrument=None,
        error=cast(
            TradingCoreError,
            RecorderCatalogError(error.message or "catalog refresh failed"),
        ),
    )


def _unique_instruments(universe: MarketUniverse) -> tuple[Instrument, ...]:
    instruments = {instrument for symbol in universe.symbols for instrument in symbol.instruments}
    return tuple(sorted(instruments, key=_instrument_sort_key))


class RecorderService:
    """Capture raw common-universe quotes without scanner strategy semantics."""

    def __init__(
        self,
        config: RecorderConfig,
        providers: ProviderBundle,
        store: MarketHistoryStore,
        *,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
    ) -> None:
        self.config = config
        self.providers = providers
        self.store = store
        self.clock = clock
        self.sleep = sleep
        scanner_config = ScannerConfig(venues=config.venues)
        self.registry: ProviderRegistry = providers.registry
        self.universe_manager = MarketUniverseManager(
            self.registry,
            scanner_config.venues,
            matching_policy=STABLECOIN_COMPATIBILITY_POLICY,
            clock=clock,
        )

    async def capture(self, *, sample_at: datetime) -> CaptureSummary:
        """Refresh metadata, collect raw quotes, and commit one partial batch."""
        started_at = self.clock()
        refresh = await self.universe_manager.refresh()
        errors = [_catalog_collection_error(error) for error in refresh.errors]
        universe = refresh.universe
        instruments: tuple[Instrument, ...] = ()
        observations: tuple[QuoteObservation, ...] = ()
        if universe is not None:
            instruments = _unique_instruments(universe)
            quote_collection = await collect_quotes(
                self.registry,
                instruments,
                clock=self.clock,
            )
            observations = quote_collection.observations
            errors.extend(quote_collection.errors)

        completed_at = self.clock()
        self.store.write_capture(
            sample_at=sample_at,
            seen_at=started_at,
            occurred_at=completed_at,
            instruments=instruments,
            observations=observations,
            errors=errors,
        )
        return CaptureSummary(
            sample_at=sample_at,
            started_at=started_at,
            completed_at=completed_at,
            common_symbol_count=0 if universe is None else len(universe.symbols),
            instrument_count=len(instruments),
            observations=tuple(observations),
            errors=tuple(errors),
        )

    async def run_once(self) -> CaptureSummary:
        """Capture exactly one immediate sample for tests and manual checks."""
        return await self.capture(sample_at=self.clock())

    async def run(
        self,
        stop_event: asyncio.Event | None = None,
        *,
        report: Callable[[CaptureSummary], None] | None = None,
    ) -> None:
        """Wait for aligned UTC samples and continue without completion drift."""
        while stop_event is None or not stop_event.is_set():
            now = self.clock()
            sample_at = next_hourly_sample(
                now,
                sample_minute_utc=self.config.sample_minute_utc,
            )
            delay = max(0.0, (sample_at - now.astimezone(UTC)).total_seconds())
            await self.sleep(delay)
            if stop_event is not None and stop_event.is_set():
                break
            summary = await self.capture(sample_at=sample_at)
            if report is not None:
                report(summary)


__all__ = ["RecorderCatalogError", "RecorderService"]
