from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from trading_core.collectors import CollectionError
from trading_core.models import Instrument


@dataclass(frozen=True, slots=True)
class QuoteObservation:
    """One canonical level-one observation ready for raw persistence."""

    instrument: Instrument
    received_at: datetime
    exchange_timestamp: datetime | None
    bid_price: Decimal
    bid_amount: Decimal
    ask_price: Decimal
    ask_amount: Decimal


@dataclass(frozen=True, slots=True)
class CaptureSummary:
    """The bounded result of one recorder capture."""

    sample_at: datetime
    started_at: datetime
    completed_at: datetime
    common_symbol_count: int
    instrument_count: int
    observations: tuple[QuoteObservation, ...]
    errors: tuple[CollectionError, ...]

    @property
    def duration_seconds(self) -> float:
        return (self.completed_at - self.started_at).total_seconds()


__all__ = ["CaptureSummary", "QuoteObservation"]
