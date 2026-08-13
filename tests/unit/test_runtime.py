from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from tests.unit.test_scan import AS_OF, _manual_enriched, btc_common_universe
from trading_core.exchanges import Capability, ProviderRegistry

from funding_scanner.config import load_config
from funding_scanner.providers import ProviderBundle
from funding_scanner.runtime import ScannerApplication
from funding_scanner.scan import ScanResult
from funding_scanner.universe import MarketUniverse, UniverseRefreshResult


class CloseableDouble:
    venue = "test"
    capabilities: frozenset[Capability] = frozenset()

    def __init__(self) -> None:
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1


class HistoryDouble:
    def __init__(self, *, fail_append: bool = False) -> None:
        self.flush_calls = 0
        self.close_calls = 0
        self.append_calls = 0
        self.fail_append = fail_append

    def append(self, result: ScanResult) -> None:
        self.append_calls += 1
        if self.fail_append:
            raise OSError("history unavailable")

    def flush(self) -> None:
        self.flush_calls += 1

    def close(self) -> None:
        self.close_calls += 1


class UniverseDouble:
    def __init__(self, universe: MarketUniverse) -> None:
        self.current: MarketUniverse | None = universe
        self.refresh_calls = 0

    async def refresh(self) -> UniverseRefreshResult:
        self.refresh_calls += 1
        return UniverseRefreshResult(universe=self.current, errors=(), reused_previous=False)


class ScanDouble:
    def __init__(self, result: ScanResult) -> None:
        self.result = result
        self.scan_calls = 0

    async def scan(self, universe: MarketUniverse) -> ScanResult:
        self.scan_calls += 1
        return self.result


def application_with_test_doubles() -> tuple[ScannerApplication, CloseableDouble, HistoryDouble]:
    config = load_config([])
    closeable = CloseableDouble()
    history = HistoryDouble()
    application = ScannerApplication(
        config,
        ProviderBundle(registry=ProviderRegistry(), closeables=(closeable,)),
        clock=lambda: AS_OF,
        sleep=asyncio.sleep,
    )
    application.history = history
    return application, closeable, history


@pytest.mark.asyncio
async def test_shutdown_closes_providers_and_flushes_history_once() -> None:
    application, closeable, history = application_with_test_doubles()

    await application.shutdown()
    await application.shutdown()

    assert closeable.close_calls == 1
    assert history.flush_calls == 1
    assert history.close_calls == 1


@pytest.mark.asyncio
async def test_stop_event_prevents_a_new_scan() -> None:
    application, _, _ = application_with_test_doubles()
    stop_event = asyncio.Event()
    stop_event.set()
    scan = ScanDouble(
        ScanResult(
            as_of=AS_OF,
            common_universe_count=0,
            usable_count=0,
            ranked_opportunities=(),
            collection_errors=(),
            filter_counts={},
        )
    )
    application.universe_manager = UniverseDouble(btc_common_universe())
    application.scan_engine = scan

    await application.run(stop_event)

    assert scan.scan_calls == 0


@pytest.mark.asyncio
async def test_runtime_uses_configured_scan_and_market_refresh_intervals() -> None:
    config = replace(
        load_config([]),
        refresh_interval=timedelta(seconds=3),
        market_refresh_interval=timedelta(seconds=7),
    )
    closeable = CloseableDouble()
    application = ScannerApplication(
        config,
        ProviderBundle(registry=ProviderRegistry(), closeables=(closeable,)),
        clock=lambda: AS_OF,
        sleep=asyncio.sleep,
    )
    universe = btc_common_universe()
    universe_double = UniverseDouble(universe)
    scan_double = ScanDouble(
        ScanResult(
            as_of=AS_OF,
            common_universe_count=1,
            usable_count=0,
            ranked_opportunities=(),
            collection_errors=(),
            filter_counts={},
        )
    )
    application.universe_manager = universe_double
    application.scan_engine = scan_double
    application.history = None
    now = [AS_OF]
    slept: list[float] = []
    stop_event = asyncio.Event()

    def clock() -> datetime:
        return now[0]

    async def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += timedelta(seconds=seconds)
        if len(slept) == 2:
            now[0] += config.market_refresh_interval
        if len(slept) == 3:
            stop_event.set()

    application.clock = clock
    application.sleep = sleep

    await application.run(stop_event)

    assert slept[:3] == [3.0, 3.0, 3.0]
    assert universe_double.refresh_calls == 2
    assert scan_double.scan_calls == 3


@pytest.mark.asyncio
async def test_history_failure_does_not_abort_next_scan() -> None:
    application, _, history = application_with_test_doubles()
    history.fail_append = True
    result = ScanResult(
        as_of=AS_OF,
        common_universe_count=0,
        usable_count=0,
        ranked_opportunities=(_manual_enriched(Decimal("0.006"), symbol="BTC"),),
        collection_errors=(),
        filter_counts={},
    )
    application.universe_manager = UniverseDouble(btc_common_universe())
    application.scan_engine = ScanDouble(result)
    stop_event = asyncio.Event()

    async def stop_after_one(_: float) -> None:
        stop_event.set()

    application.sleep = stop_after_one

    await application.run(stop_event)

    assert history.append_calls == 1
