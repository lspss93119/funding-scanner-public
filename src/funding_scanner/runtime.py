from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Protocol

from funding_scanner.config import ScannerConfig
from funding_scanner.history import HistoryWriter
from funding_scanner.presentation import render_compact, render_detailed
from funding_scanner.providers import ProviderBundle
from funding_scanner.scan import ScanEngine, ScanResult
from funding_scanner.universe import (
    STABLECOIN_COMPATIBILITY_POLICY,
    MarketUniverse,
    MarketUniverseManager,
    UniverseRefreshResult,
)


class StartupError(RuntimeError):
    """A critical pre-scan condition prevents the application from starting."""


class _HistorySink(Protocol):
    def append(self, result: ScanResult) -> None:
        """Append the current post-filter result."""

    def flush(self) -> None:
        """Flush buffered history data."""

    def close(self) -> None:
        """Close the history sink."""


class _UniverseManager(Protocol):
    current: MarketUniverse | None

    async def refresh(self) -> UniverseRefreshResult:
        """Refresh metadata and return the current valid universe."""


class _ScanEngine(Protocol):
    async def scan(self, universe: MarketUniverse) -> ScanResult:
        """Run one snapshot scan."""


class ScannerApplication:
    """Own the scan loop and exactly-once resource cleanup."""

    def __init__(
        self,
        config: ScannerConfig,
        providers: ProviderBundle,
        *,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
    ) -> None:
        self.config = config
        self.providers = providers
        self.clock = clock
        self.sleep = sleep
        self.universe_manager: _UniverseManager = MarketUniverseManager(
            providers.registry,
            config.venues,
            matching_policy=STABLECOIN_COMPATIBILITY_POLICY,
            clock=clock,
        )
        self.scan_engine: _ScanEngine = ScanEngine(
            providers.registry,
            config,
            clock=clock,
        )
        self.history: _HistorySink | None = (
            HistoryWriter(config.history.path) if config.history.enabled else None
        )
        self._shutdown_complete = False

    @staticmethod
    def _report(message: str) -> None:
        print(f"funding-scanner: {message}")

    async def run(self, stop_event: asyncio.Event) -> None:
        """Refresh metadata, scan, render, and sleep until the event is set."""
        last_market_refresh: datetime | None = None
        catalog_error_count = 0
        try:
            while not stop_event.is_set():
                now = self.clock()
                needs_market_refresh = (
                    last_market_refresh is None
                    or now - last_market_refresh >= self.config.market_refresh_interval
                )
                if needs_market_refresh:
                    refresh = await self.universe_manager.refresh()
                    last_market_refresh = now
                    catalog_error_count = len(refresh.errors)
                    if refresh.universe is None:
                        raise StartupError(
                            "initial common perpetual universe unavailable: "
                            + "; ".join(error.message for error in refresh.errors)
                        )
                    if refresh.errors:
                        self._report(
                            "catalog refresh retained previous universe "
                            f"({len(refresh.errors)} error(s))"
                        )

                universe = self.universe_manager.current
                if universe is None:
                    raise StartupError("no valid common perpetual universe is available")
                if stop_event.is_set():
                    break

                result = await self.scan_engine.scan(universe)
                if self.history is not None:
                    try:
                        self.history.append(result)
                    except Exception as error:
                        self._report(f"history append failed: {error}")
                renderer = (
                    render_detailed if self.config.display_mode == "detailed" else render_compact
                )
                print(renderer(result, self.config, catalog_error_count=catalog_error_count))
                catalog_error_count = 0
                await self.sleep(self.config.refresh_interval.total_seconds())
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        """Flush history and close every public provider once."""
        if self._shutdown_complete:
            return
        self._shutdown_complete = True
        if self.history is not None:
            try:
                self.history.flush()
            except Exception as error:
                self._report(f"history flush failed: {error}")
            try:
                self.history.close()
            except Exception as error:
                self._report(f"history close failed: {error}")
        for provider in self.providers.closeables:
            try:
                await provider.close()
            except Exception as error:
                self._report(f"provider {provider.venue} close failed: {error}")


__all__ = ["ScannerApplication", "StartupError"]
