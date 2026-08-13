from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

from tests.unit.test_scan import AS_OF, _manual_enriched

from funding_scanner.config import ScannerConfig, load_config
from funding_scanner.presentation import render_compact, render_detailed
from funding_scanner.scan import ScanResult


def scanner_config() -> ScannerConfig:
    return replace(load_config([]), limit=5)


def scan_result_with_unknown_fee() -> ScanResult:
    unknown = _manual_enriched(None, symbol="BTC")
    known = _manual_enriched(Decimal("0.006"), symbol="ETH")
    return ScanResult(
        as_of=AS_OF,
        common_universe_count=2,
        usable_count=2,
        ranked_opportunities=(unknown, known),
        collection_errors=(),
        filter_counts={"candidates": 2, "accepted": 2},
    )


def test_compact_renderer_includes_header_columns_and_na() -> None:
    text = render_compact(scan_result_with_unknown_fee(), scanner_config())

    assert "Symbol" in text
    assert "Net Edge" in text
    assert "N/A" in text
    assert "HIGH EDGE" in text
    assert "BTC" in text
    assert "hyperliquid" in text


def test_detailed_renderer_includes_canonical_and_enrichment_fields() -> None:
    text = render_detailed(scan_result_with_unknown_fee(), scanner_config())

    assert "Raw Funding" in text
    assert "Normalized" in text
    assert "Next Funding" in text
    assert "Fee Source" in text
    assert "Quote/Settlement" in text
    assert "Bid/Ask" in text
    assert "-0.10%" in text
