from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from tests.unit.test_scan import AS_OF, _manual_enriched

from funding_scanner.history import HistoryWriter
from funding_scanner.scan import ScanResult


def scan_result_with_known_edge() -> ScanResult:
    return ScanResult(
        as_of=AS_OF,
        common_universe_count=1,
        usable_count=1,
        ranked_opportunities=(_manual_enriched(Decimal("0.006"), symbol="BTC"),),
        collection_errors=(),
        filter_counts={"candidates": 1, "accepted": 1},
    )


def test_history_writer_serializes_decimal_and_datetime_as_json(tmp_path: Path) -> None:
    writer = HistoryWriter(tmp_path / "history.jsonl")

    writer.append(scan_result_with_known_edge())
    writer.flush()

    record = json.loads((tmp_path / "history.jsonl").read_text(encoding="utf-8"))
    assert record["schema_version"] == 1
    assert record["net_edge"] == "0.006"
    assert record["scan_timestamp"].endswith("+00:00")


def test_history_writer_writes_all_ranked_records_before_display_limit(tmp_path: Path) -> None:
    first = _manual_enriched(Decimal("0.006"), symbol="BTC")
    second = _manual_enriched(Decimal("0.005"), symbol="ETH")
    result = ScanResult(
        as_of=AS_OF,
        common_universe_count=2,
        usable_count=2,
        ranked_opportunities=(first, second),
        collection_errors=(),
        filter_counts={"accepted": 2},
    )
    writer = HistoryWriter(tmp_path / "history.jsonl")

    writer.append(result)
    writer.close()

    assert len((tmp_path / "history.jsonl").read_text(encoding="utf-8").splitlines()) == 2
