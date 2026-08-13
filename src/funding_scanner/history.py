from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from funding_scanner.scan import EnrichedOpportunity, ScanResult


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if hasattr(value, "total_seconds"):
        return value.total_seconds()
    return str(value)


def _decimal(value: Any) -> str | None:
    return None if value is None else str(value)


def _fee_record(opportunity: EnrichedOpportunity) -> dict[str, Any]:
    core = opportunity.core
    return {
        "long_open": _decimal(core.long_open_fee.taker_fee),
        "short_open": _decimal(core.short_open_fee.taker_fee),
        "long_close": _decimal(core.long_close_fee.taker_fee),
        "short_close": _decimal(core.short_close_fee.taker_fee),
        "round_trip": _decimal(core.round_trip_fee_rate),
        "sources": {
            "long_open": core.long_open_fee.source.value,
            "short_open": core.short_open_fee.source.value,
            "long_close": core.long_close_fee.source.value,
            "short_close": core.short_close_fee.source.value,
        },
    }


def _record(result: ScanResult, opportunity: EnrichedOpportunity) -> dict[str, Any]:
    core = opportunity.core
    long_instrument = opportunity.long_instrument
    short_instrument = opportunity.short_instrument
    return {
        "schema_version": 1,
        "scan_timestamp": result.as_of.isoformat(),
        "symbol": opportunity.symbol,
        "long": {
            "venue": long_instrument.venue,
            "venue_symbol": long_instrument.venue_symbol,
            "quote": long_instrument.quote,
            "settlement": long_instrument.settlement,
            "raw_funding": _decimal(core.long_funding.rate),
            "normalized_funding": _decimal(core.long_normalized_rate),
            "next_funding_at": _json_value(core.long_next_funding_at),
            "time_until_next_funding": _json_value(core.long_time_until_next_funding),
            "best_price": _decimal(opportunity.long_best_price),
            "top_level_usd_notional": _decimal(opportunity.long_top_level_usd_notional),
            "received_at": _json_value(core.long_funding.received_at),
        },
        "short": {
            "venue": short_instrument.venue,
            "venue_symbol": short_instrument.venue_symbol,
            "quote": short_instrument.quote,
            "settlement": short_instrument.settlement,
            "raw_funding": _decimal(core.short_funding.rate),
            "normalized_funding": _decimal(core.short_normalized_rate),
            "next_funding_at": _json_value(core.short_next_funding_at),
            "time_until_next_funding": _json_value(core.short_time_until_next_funding),
            "best_price": _decimal(opportunity.short_best_price),
            "top_level_usd_notional": _decimal(opportunity.short_top_level_usd_notional),
            "received_at": _json_value(core.short_funding.received_at),
        },
        "gross_edge": _decimal(core.gross_edge),
        "net_edge": _decimal(core.estimated_fee_adjusted_edge),
        "fees": _fee_record(opportunity),
        "entry_basis": _decimal(opportunity.entry_basis),
        "liquidity": opportunity.liquidity.value,
        "is_fresh": opportunity.is_fresh,
        "is_high_edge": opportunity.is_high_edge,
        "comparison_horizon": _json_value(core.comparison_horizon),
        "filter_counts": dict(result.filter_counts),
        "common_universe_count": result.common_universe_count,
        "usable_count": result.usable_count,
    }


class HistoryWriter:
    """Append structured post-filter opportunities as schema-versioned JSONL."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._handle: Any = None

    def _ensure_open(self) -> Any:
        if self._handle is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._handle = self.path.open("a", encoding="utf-8")
        return self._handle

    def append(self, result: ScanResult) -> None:
        handle = self._ensure_open()
        for opportunity in result.ranked_opportunities:
            handle.write(json.dumps(_record(result, opportunity), ensure_ascii=False))
            handle.write("\n")

    def flush(self) -> None:
        if self._handle is not None:
            self._handle.flush()

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None


__all__ = ["HistoryWriter"]
