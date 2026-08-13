from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from tests.support.fake_providers import (
    FakeMarketProvider,
    btc_usdt_instrument,
    fixed_clock,
)
from trading_core.collectors import CollectionError, CollectionResult
from trading_core.exceptions import ExchangeTimeout, ExchangeUnavailable
from trading_core.exchanges import Capability, ProviderRegistry
from trading_core.matching import CompatibilityPolicy
from trading_core.models import Instrument, OrderBook, OrderBookLevel, TopOfBook

from funding_scanner.providers import ProviderBundle
from funding_scanner.recorder.collection import _ORDER_BOOK_MAX_CONCURRENCY, collect_quotes
from funding_scanner.recorder.config import RecorderConfig, load_recorder_config
from funding_scanner.recorder.models import QuoteObservation
from funding_scanner.recorder.schedule import next_hourly_sample
from funding_scanner.recorder.service import RecorderService, _unique_instruments
from funding_scanner.recorder.storage import MarketHistoryStore
from funding_scanner.universe import MarketUniverse, UniverseSymbol

AS_OF = datetime(2026, 8, 13, 15, 5, tzinfo=UTC)


def _observation(instrument: Instrument, *, received_at: datetime = AS_OF) -> QuoteObservation:
    return QuoteObservation(
        instrument=instrument,
        received_at=received_at,
        exchange_timestamp=None,
        bid_price=Decimal("63696.0"),
        bid_amount=Decimal("0.000000123456789"),
        ask_price=Decimal("63696.5"),
        ask_amount=Decimal("1.2300"),
    )


def test_recorder_config_defaults_and_toml(tmp_path: Path) -> None:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        '[recorder]\ndatabase_path = "data/custom.duckdb"\nsample_minute_utc = 5\n',
        encoding="utf-8",
    )

    config = load_recorder_config(config_path=config_path)

    assert config.venues == ("binance", "hyperliquid")
    assert config.database_path == Path("data/custom.duckdb")
    assert config.sample_minute_utc == 5
    assert load_recorder_config().database_path == Path("data/market-history.duckdb")


def test_market_history_schema_has_only_raw_quote_columns(tmp_path: Path) -> None:
    with MarketHistoryStore(tmp_path / "market.duckdb") as store:
        tables = {row[0] for row in store.connection.execute("SHOW TABLES").fetchall()}
        assert tables == {"instruments", "quote_observations", "collection_errors"}
        columns = {
            row[1]
            for row in store.connection.execute(
                "PRAGMA table_info('quote_observations')"
            ).fetchall()
        }
        assert columns == {
            "sample_at",
            "instrument_id",
            "received_at",
            "exchange_timestamp",
            "bid_price",
            "bid_amount",
            "ask_price",
            "ask_amount",
        }
        assert not columns & {
            "mid_price",
            "spread",
            "entry_basis",
            "funding_edge",
            "liquidity_notional",
        }


def test_instrument_upsert_updates_last_seen_without_duplicate(tmp_path: Path) -> None:
    instrument = btc_usdt_instrument("binance")
    first_seen = AS_OF
    second_seen = AS_OF + timedelta(hours=1)

    with MarketHistoryStore(tmp_path / "market.duckdb") as store:
        store.write_capture(
            sample_at=first_seen,
            seen_at=first_seen,
            occurred_at=first_seen,
            instruments=(instrument,),
            observations=(),
            errors=(),
        )
        store.write_capture(
            sample_at=second_seen,
            seen_at=second_seen,
            occurred_at=second_seen,
            instruments=(instrument,),
            observations=(),
            errors=(),
        )
        row = store.connection.execute(
            """
            SELECT COUNT(*), MIN(first_seen_at), MAX(last_seen_at)
            FROM instruments
            """
        ).fetchone()

    assert row is not None
    assert row[0] == 1
    assert row[1] == first_seen
    assert row[2] == second_seen
    assert row[1].tzinfo is not None
    assert row[1].utcoffset() == timedelta(0)
    assert row[2].tzinfo is not None
    assert row[2].utcoffset() == timedelta(0)


def test_quote_decimal_round_trip_and_idempotent_sample(tmp_path: Path) -> None:
    instrument = btc_usdt_instrument("binance")
    observation = _observation(instrument)

    with MarketHistoryStore(tmp_path / "market.duckdb") as store:
        for _ in range(2):
            store.write_capture(
                sample_at=AS_OF,
                seen_at=AS_OF,
                occurred_at=AS_OF,
                instruments=(instrument,),
                observations=(observation,),
                errors=(),
            )
        row = store.connection.execute(
            """
            SELECT bid_price, bid_amount, ask_price, ask_amount, exchange_timestamp
            FROM quote_observations
            """
        ).fetchone()

    assert row is not None
    assert Decimal(row[0]) == observation.bid_price
    assert Decimal(row[1]) == observation.bid_amount
    assert Decimal(row[2]) == observation.ask_price
    assert Decimal(row[3]) == observation.ask_amount
    assert row[4] is None


def test_partial_batch_persists_quote_and_collection_error(tmp_path: Path) -> None:
    instrument = btc_usdt_instrument("binance")
    error = CollectionError(
        venue="hyperliquid",
        operation="fetch_order_book",
        instrument=instrument,
        error=ExchangeUnavailable("hyperliquid", "fetch_order_book"),
    )

    with MarketHistoryStore(tmp_path / "market.duckdb") as store:
        store.write_capture(
            sample_at=AS_OF,
            seen_at=AS_OF,
            occurred_at=AS_OF,
            instruments=(instrument,),
            observations=(_observation(instrument),),
            errors=(error,),
        )
        assert store.count("quote_observations") == 1
        assert store.count("collection_errors") == 1
        row = store.connection.execute(
            "SELECT venue, venue_symbol, operation, error_type FROM collection_errors"
        ).fetchone()

    assert row == (
        "hyperliquid",
        instrument.venue_symbol,
        "fetch_order_book",
        "ExchangeUnavailable",
    )


def test_schedule_aligns_to_next_hour_without_drift() -> None:
    startup = datetime(2026, 8, 13, 14, 17, tzinfo=UTC)
    completed = datetime(2026, 8, 13, 15, 5, 20, tzinfo=UTC)

    assert next_hourly_sample(startup) == datetime(2026, 8, 13, 15, 5, tzinfo=UTC)
    assert next_hourly_sample(completed) == datetime(2026, 8, 13, 16, 5, tzinfo=UTC)


def test_schedule_converts_aware_input_to_utc() -> None:
    taipei_time = datetime(2026, 8, 13, 22, 17, tzinfo=timezone(timedelta(hours=8)))

    assert next_hourly_sample(taipei_time) == datetime(2026, 8, 13, 15, 5, tzinfo=UTC)


def test_unique_instruments_deduplicates_pair_relationships() -> None:
    binance = btc_usdt_instrument("binance")
    hyperliquid = btc_usdt_instrument("hyperliquid")
    universe = MarketUniverse(
        built_at=AS_OF,
        symbols=(
            UniverseSymbol("BTC", (binance, hyperliquid), ()),
            UniverseSymbol("BTC-alias", (binance, hyperliquid), ()),
        ),
        matching_policy=CompatibilityPolicy(),
    )

    assert _unique_instruments(universe) == (binance, hyperliquid)


@pytest.mark.asyncio
async def test_once_capture_collects_each_instrument_once_and_persists(tmp_path: Path) -> None:
    providers = []
    registry = ProviderRegistry()
    for venue in ("binance", "hyperliquid"):
        provider = FakeMarketProvider(venue, btc_usdt_instrument(venue))
        if venue == "hyperliquid":
            provider.capabilities = provider.capabilities - {Capability.BULK_TOP_OF_BOOK}
        registry.register(provider)
        providers.append(provider)
    bundle = ProviderBundle(registry=registry, closeables=tuple(providers))
    config = RecorderConfig(database_path=tmp_path / "market.duckdb")

    with MarketHistoryStore(config.database_path) as store:
        service = RecorderService(
            config,
            bundle,
            store,
            clock=fixed_clock,
            sleep=_never_sleep,
        )
        summary = await service.run_once()
        assert summary.instrument_count == 2
        assert len(summary.observations) == 2
        assert len(summary.errors) == 0
        assert store.count("instruments") == 2
        assert store.count("quote_observations") == 2

    assert len(providers[0].bulk_top_of_book_requests) == 1
    assert len(providers[1].bulk_top_of_book_requests) == 0


async def _never_sleep(_: float) -> None:
    raise AssertionError("--once must not enter the scheduler")


def _many_instruments(venue: str, count: int) -> tuple[Instrument, ...]:
    template = btc_usdt_instrument(venue)
    return tuple(
        Instrument(
            venue=venue,
            venue_symbol=f"ASSET{index}/USDT:USDT",
            base=f"ASSET{index}",
            quote=template.quote,
            settlement=template.settlement,
            market_type=template.market_type,
            contract_type=template.contract_type,
        )
        for index in range(count)
    )


class ManyInstrumentProvider:
    def __init__(
        self,
        venue: str,
        instruments: tuple[Instrument, ...],
        *,
        bulk: bool,
        delay_seconds: float = 0.0,
        timeout_instrument: Instrument | None = None,
    ) -> None:
        self.venue = venue
        self.instruments = instruments
        self.delay_seconds = delay_seconds
        self.timeout_instrument = timeout_instrument
        self.capabilities = frozenset(
            {
                Capability.INSTRUMENT_CATALOG,
                Capability.BULK_TOP_OF_BOOK if bulk else Capability.ORDER_BOOK_SNAPSHOT,
            }
        )
        self.current_in_flight = 0
        self.max_in_flight = 0
        self.order_book_calls: dict[Instrument, int] = {}
        self.bulk_calls = 0

    async def list_instruments(self) -> tuple[Instrument, ...]:
        return self.instruments

    async def fetch_top_of_books(
        self,
        instruments: tuple[Instrument, ...],
    ) -> CollectionResult[TopOfBook]:
        self.bulk_calls += 1
        return CollectionResult(
            data=tuple(
                TopOfBook(
                    instrument=instrument,
                    bid_price=Decimal("100"),
                    bid_amount=Decimal("10"),
                    ask_price=Decimal("101"),
                    ask_amount=Decimal("10"),
                    received_at=AS_OF,
                )
                for instrument in instruments
            ),
            errors=(),
            started_at=AS_OF,
            completed_at=AS_OF,
            requests_made=bool(instruments),
        )

    async def fetch_order_book(self, instrument: Instrument) -> OrderBook:
        self.order_book_calls[instrument] = self.order_book_calls.get(instrument, 0) + 1
        self.current_in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.current_in_flight)
        try:
            if instrument == self.timeout_instrument:
                raise TimeoutError("deterministic timeout")
            await asyncio.sleep(self.delay_seconds)
            return OrderBook(
                instrument=instrument,
                bids=(OrderBookLevel(price=Decimal("100"), amount=Decimal("10")),),
                asks=(OrderBookLevel(price=Decimal("101"), amount=Decimal("10")),),
                exchange_timestamp=AS_OF,
                received_at=AS_OF,
            )
        finally:
            self.current_in_flight -= 1

    async def close(self) -> None:
        return None


@pytest.mark.asyncio
async def test_non_bulk_collection_is_bounded_and_delayed_quotes_persist(tmp_path: Path) -> None:
    count = 50
    binance = ManyInstrumentProvider("binance", _many_instruments("binance", count), bulk=True)
    hyperliquid = ManyInstrumentProvider(
        "hyperliquid",
        _many_instruments("hyperliquid", count),
        bulk=False,
        delay_seconds=0.005,
    )
    registry = ProviderRegistry()
    registry.register(binance)
    registry.register(hyperliquid)

    with MarketHistoryStore(tmp_path / "market.duckdb") as store:
        result = await collect_quotes(
            registry,
            (*binance.instruments, *hyperliquid.instruments),
            clock=fixed_clock,
        )
        store.write_capture(
            sample_at=AS_OF,
            seen_at=AS_OF,
            occurred_at=AS_OF,
            instruments=(*binance.instruments, *hyperliquid.instruments),
            observations=result.observations,
            errors=result.errors,
        )
        assert store.count("quote_observations") == count * 2
        assert store.count("collection_errors") == 0

    assert len(result.observations) == count * 2
    assert not result.errors
    assert hyperliquid.max_in_flight <= _ORDER_BOOK_MAX_CONCURRENCY
    assert len(hyperliquid.order_book_calls) == count
    assert set(hyperliquid.order_book_calls.values()) == {1}
    assert binance.bulk_calls == 1


@pytest.mark.asyncio
async def test_non_bulk_timeout_is_persisted_once_without_retry(tmp_path: Path) -> None:
    instruments = _many_instruments("hyperliquid", 5)
    provider = ManyInstrumentProvider(
        "hyperliquid",
        instruments,
        bulk=False,
        timeout_instrument=instruments[2],
    )
    registry = ProviderRegistry()
    registry.register(provider)

    with MarketHistoryStore(tmp_path / "market.duckdb") as store:
        result = await collect_quotes(registry, instruments, clock=fixed_clock)
        store.write_capture(
            sample_at=AS_OF,
            seen_at=AS_OF,
            occurred_at=AS_OF,
            instruments=instruments,
            observations=result.observations,
            errors=result.errors,
        )
        assert store.count("quote_observations") == 4
        assert store.count("collection_errors") == 1

    assert len(result.observations) == 4
    assert len(result.errors) == 1
    assert isinstance(result.errors[0].error, ExchangeTimeout)
    assert provider.order_book_calls[instruments[2]] == 1
    assert set(provider.order_book_calls.values()) == {1}
