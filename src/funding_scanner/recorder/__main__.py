from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from funding_scanner.config import ScannerConfig
from funding_scanner.providers import build_provider_bundle
from funding_scanner.recorder.collection import required_capability_errors
from funding_scanner.recorder.config import load_recorder_config
from funding_scanner.recorder.models import CaptureSummary
from funding_scanner.recorder.schedule import next_hourly_sample
from funding_scanner.recorder.service import RecorderService
from funding_scanner.recorder.storage import MarketHistoryStore


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="funding-recorder",
        description="Record hourly raw canonical top-of-book observations.",
    )
    parser.add_argument("--config", type=Path, default=None, help="Optional TOML config path")
    parser.add_argument(
        "--database",
        type=Path,
        default=None,
        help="DuckDB output path (default: data/market-history.duckdb)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Capture one immediate sample and exit",
    )
    return parser


def _utc_text(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _render_summary(
    summary: CaptureSummary,
    *,
    database_path: Path,
    next_sample: datetime | None,
) -> str:
    next_text = "N/A" if next_sample is None else _utc_text(next_sample)
    return "\n".join(
        (
            f"Recorder {_utc_text(summary.sample_at)}",
            f"Universe: {summary.common_symbol_count} common symbols",
            f"Instruments: {summary.instrument_count}",
            f"Quotes: {len(summary.observations)}/{summary.instrument_count}",
            f"Errors: {len(summary.errors)}",
            f"Duration: {summary.duration_seconds:.1f}s",
            f"Database: {database_path}",
            f"Next: {next_text}",
        )
    )


async def _run(config_path: Path | None, database_path: Path | None, once: bool) -> int:
    recorder_config = load_recorder_config(
        config_path=config_path,
        database_path=database_path,
    )
    scanner_config = ScannerConfig(venues=recorder_config.venues)
    providers = build_provider_bundle(scanner_config)
    missing = required_capability_errors(providers.registry, recorder_config.venues)
    if missing:
        print("funding-recorder: missing provider capabilities: " + ", ".join(missing))
        await asyncio.gather(*(provider.close() for provider in providers.closeables))
        return 2

    store = MarketHistoryStore(recorder_config.database_path)
    service = RecorderService(
        recorder_config,
        providers,
        store,
        clock=lambda: datetime.now(UTC),
        sleep=asyncio.sleep,
    )
    try:
        if once:
            summary = await service.run_once()
            print(
                _render_summary(
                    summary,
                    database_path=recorder_config.database_path,
                    next_sample=None,
                )
            )
        else:
            await service.run(
                report=lambda summary: print(
                    _render_summary(
                        summary,
                        database_path=recorder_config.database_path,
                        next_sample=next_hourly_sample(
                            summary.completed_at,
                            sample_minute_utc=recorder_config.sample_minute_utc,
                        ),
                    )
                )
            )
    finally:
        store.close()
        await asyncio.gather(*(provider.close() for provider in providers.closeables))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    arguments = parser.parse_args(list(argv) if argv is not None else None)
    try:
        return asyncio.run(_run(arguments.config, arguments.database, arguments.once))
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError) as error:
        print(f"funding-recorder: {error}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["main"]
