from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from itertools import combinations
from types import MappingProxyType

from trading_core.exchanges import InstrumentCatalogProvider, ProviderRegistry
from trading_core.matching import (
    CompatibilityPolicy,
    InstrumentMatch,
    MatchQuality,
    match_instruments,
)
from trading_core.models import Instrument, MarketType

from funding_scanner.providers import catalog_provider

STABLECOIN_COMPATIBILITY_POLICY = CompatibilityPolicy(
    allowed_quote_settlement_pairs=frozenset({frozenset({("USDT", "USDT"), ("USDC", "USDC")})})
)


@dataclass(frozen=True, slots=True)
class CatalogError:
    venue: str
    operation: str = "list_instruments"
    message: str = ""


@dataclass(frozen=True, slots=True)
class CatalogBatch:
    instruments_by_venue: Mapping[str, tuple[Instrument, ...]]
    errors: tuple[CatalogError, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "instruments_by_venue",
            MappingProxyType(dict(self.instruments_by_venue)),
        )


@dataclass(frozen=True, slots=True)
class UniverseSymbol:
    symbol: str
    instruments: tuple[Instrument, ...]
    matches: tuple[InstrumentMatch, ...]


@dataclass(frozen=True, slots=True)
class MarketUniverse:
    built_at: datetime
    symbols: tuple[UniverseSymbol, ...]
    matching_policy: CompatibilityPolicy


@dataclass(frozen=True, slots=True)
class UniverseRefreshResult:
    universe: MarketUniverse | None
    errors: tuple[CatalogError, ...]
    reused_previous: bool


def _instrument_sort_key(instrument: Instrument) -> tuple[str, str, str, str, str]:
    return (
        instrument.venue,
        instrument.venue_symbol,
        instrument.quote,
        instrument.settlement,
        instrument.contract_type.value,
    )


def _match_sort_key(match: InstrumentMatch) -> tuple[str, str, str, str]:
    return (
        match.left.venue,
        match.right.venue,
        match.left.venue_symbol,
        match.right.venue_symbol,
    )


def _is_eligible_instrument(instrument: Instrument) -> bool:
    """Keep perpetuals unless the provider explicitly marks them inactive."""
    return instrument.market_type is MarketType.PERPETUAL and instrument.is_active is not False


class MarketUniverseManager:
    """Atomically refresh canonical metadata without retaining data snapshots."""

    def __init__(
        self,
        registry: ProviderRegistry,
        venues: Sequence[str],
        *,
        matching_policy: CompatibilityPolicy,
        clock: Callable[[], datetime],
    ) -> None:
        self.registry = registry
        self.venues = tuple(venues)
        self.matching_policy = matching_policy
        self.clock = clock
        self.current: MarketUniverse | None = None

    async def _load_catalog(
        self,
        venue: str,
    ) -> tuple[str, tuple[Instrument, ...], CatalogError | None]:
        provider: InstrumentCatalogProvider
        try:
            provider = catalog_provider(self.registry, venue)
            instruments = await provider.list_instruments()
            perpetuals = tuple(
                sorted(
                    (
                        instrument
                        for instrument in instruments
                        if _is_eligible_instrument(instrument)
                    ),
                    key=_instrument_sort_key,
                )
            )
            if not perpetuals:
                return (
                    venue,
                    (),
                    CatalogError(venue, message="catalog returned no perpetual instruments"),
                )
            return venue, perpetuals, None
        except Exception as exc:
            return venue, (), CatalogError(venue, message=f"catalog unavailable: {exc}")

    async def collect_catalogs(self) -> CatalogBatch:
        results = await asyncio.gather(*(self._load_catalog(venue) for venue in self.venues))
        instruments_by_venue: dict[str, tuple[Instrument, ...]] = {}
        errors: list[CatalogError] = []
        for venue, instruments, error in results:
            if error is not None:
                errors.append(error)
            else:
                instruments_by_venue[venue] = instruments
        return CatalogBatch(instruments_by_venue=instruments_by_venue, errors=tuple(errors))

    def _build_universe(
        self,
        batch: CatalogBatch,
    ) -> MarketUniverse | None:
        by_symbol: dict[str, dict[str, tuple[Instrument, ...]]] = defaultdict(dict)
        for venue, instruments in batch.instruments_by_venue.items():
            for instrument in instruments:
                by_symbol[instrument.base].setdefault(venue, ())
                by_symbol[instrument.base][venue] = (
                    *by_symbol[instrument.base][venue],
                    instrument,
                )

        symbols: list[UniverseSymbol] = []
        for symbol, venue_groups in sorted(by_symbol.items()):
            matches: list[InstrumentMatch] = []
            accepted: set[Instrument] = set()
            for left_venue, right_venue in combinations(sorted(venue_groups), 2):
                for left in venue_groups[left_venue]:
                    for right in venue_groups[right_venue]:
                        match = match_instruments(left, right, policy=self.matching_policy)
                        if match.quality in {MatchQuality.EXACT, MatchQuality.COMPATIBLE}:
                            matches.append(match)
                            accepted.update((left, right))
            if len({instrument.venue for instrument in accepted}) < 2:
                continue
            symbols.append(
                UniverseSymbol(
                    symbol=symbol,
                    instruments=tuple(sorted(accepted, key=_instrument_sort_key)),
                    matches=tuple(sorted(matches, key=_match_sort_key)),
                )
            )

        if not symbols:
            return None
        return MarketUniverse(
            built_at=self.clock(),
            symbols=tuple(symbols),
            matching_policy=self.matching_policy,
        )

    async def refresh(self) -> UniverseRefreshResult:
        batch = await self.collect_catalogs()
        if batch.errors:
            return UniverseRefreshResult(
                universe=self.current,
                errors=batch.errors,
                reused_previous=self.current is not None,
            )

        universe = self._build_universe(batch)
        if universe is None:
            errors = (
                CatalogError("universe", message="catalogs have no common perpetual universe"),
            )
            return UniverseRefreshResult(
                universe=self.current,
                errors=errors,
                reused_previous=self.current is not None,
            )

        self.current = universe
        return UniverseRefreshResult(universe=universe, errors=(), reused_previous=False)
