from __future__ import annotations

from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from funding_scanner.config import ScannerConfig
from funding_scanner.scan import EnrichedOpportunity, LiquidityStatus, ScanResult


def _percent(value: Decimal | None) -> str:
    if value is None:
        return "N/A"
    return f"{value * Decimal('100'):.2f}%"


def _decimal(value: Decimal | None) -> str:
    return "N/A" if value is None else str(value)


def _time(value: Any) -> str:
    return "N/A" if value is None else value.isoformat()


def _liquidity(value: LiquidityStatus) -> str:
    return {
        LiquidityStatus.PASS: "✓",
        LiquidityStatus.FAIL: "✗",
        LiquidityStatus.UNKNOWN: "N/A",
    }[value]


def _fees(opportunity: EnrichedOpportunity) -> str:
    return _percent(opportunity.core.round_trip_fee_rate)


def _header(result: ScanResult, config: ScannerConfig, catalog_error_count: int) -> str:
    errors = len(result.collection_errors) + catalog_error_count
    return (
        "Funding Scanner\n"
        f"Scan: {result.as_of.isoformat()} | Venues: {', '.join(config.venues)} | "
        f"Common: {result.common_universe_count} | Usable: {result.usable_count} | "
        f"Errors: {errors} | Horizon: {config.comparison_horizon} | "
        f"Refresh: {config.refresh_interval.total_seconds():g}s | "
        f"Min Net Edge: {_percent(config.min_net_edge)} | "
        f"Reference: ${config.reference_notional_usd}"
    )


def _compact_row(index: int, opportunity: EnrichedOpportunity) -> str:
    high_edge = "HIGH EDGE" if opportunity.is_high_edge else ""
    return " | ".join(
        (
            str(index),
            opportunity.symbol,
            opportunity.long_instrument.venue,
            opportunity.short_instrument.venue,
            _percent(opportunity.core.gross_edge),
            _fees(opportunity),
            _percent(opportunity.core.estimated_fee_adjusted_edge),
            _percent(opportunity.entry_basis),
            _liquidity(opportunity.liquidity),
            high_edge,
        )
    )


def render_compact(
    result: ScanResult,
    config: ScannerConfig,
    *,
    catalog_error_count: int = 0,
) -> str:
    """Render the bounded terminal table without changing scanner state."""
    rows = [
        _compact_row(index, opportunity)
        for index, opportunity in enumerate(result.ranked_opportunities[: config.limit], start=1)
    ]
    header = _header(result, config, catalog_error_count)
    columns = (
        "# | Symbol | Long Venue | Short Venue | Funding Edge | Fees | Net Edge | "
        "Entry Basis | Liquidity | HIGH EDGE"
    )
    return "\n".join((header, columns, *rows))


def _detailed_opportunity(opportunity: EnrichedOpportunity) -> Iterable[str]:
    core = opportunity.core
    long_instrument = opportunity.long_instrument
    short_instrument = opportunity.short_instrument
    yield f"{opportunity.symbol}: {long_instrument.venue} LONG / {short_instrument.venue} SHORT"
    yield (
        f"  Raw Funding: {_decimal(core.long_funding.rate)} / "
        f"{_decimal(core.short_funding.rate)} | "
        f"Normalized: {_decimal(core.long_normalized_rate)} / "
        f"{_decimal(core.short_normalized_rate)} | "
        f"Funding Edge: {_percent(core.gross_edge)}"
    )
    yield (
        f"  Next Funding: {_time(core.long_next_funding_at)} / "
        f"{_time(core.short_next_funding_at)} | "
        f"Time Until: {core.long_time_until_next_funding or 'N/A'} / "
        f"{core.short_time_until_next_funding or 'N/A'}"
    )
    yield (
        f"  Bid/Ask: {_decimal(opportunity.short_best_price)} / "
        f"{_decimal(opportunity.long_best_price)} | Basis: {_percent(opportunity.entry_basis)} | "
        f"Liquidity: {_liquidity(opportunity.liquidity)}"
    )
    yield (
        f"  Top Notional: {_decimal(opportunity.long_top_level_usd_notional)} / "
        f"{_decimal(opportunity.short_top_level_usd_notional)} | "
        f"Quote/Settlement: {long_instrument.quote}/{long_instrument.settlement} / "
        f"{short_instrument.quote}/{short_instrument.settlement}"
    )
    yield (
        f"  Fees: {_percent(core.round_trip_fee_rate)} | Fee Source: "
        f"{core.long_open_fee.source.value} / {core.short_open_fee.source.value} | "
        f"Net Edge: {_percent(core.estimated_fee_adjusted_edge)} | "
        f"Fresh: {'YES' if opportunity.is_fresh else 'STALE'}"
    )


def render_detailed(
    result: ScanResult,
    config: ScannerConfig,
    *,
    catalog_error_count: int = 0,
) -> str:
    """Render reliable canonical and enrichment fields for inspection."""
    lines = [_header(result, config, catalog_error_count), "Detailed Opportunities"]
    for opportunity in result.ranked_opportunities[: config.limit]:
        lines.extend(_detailed_opportunity(opportunity))
    return "\n".join(lines)


__all__ = ["render_compact", "render_detailed"]
