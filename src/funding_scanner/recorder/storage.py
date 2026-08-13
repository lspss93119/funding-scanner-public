from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
from trading_core.collectors import CollectionError
from trading_core.models import Instrument

from funding_scanner.recorder.models import QuoteObservation


def _utc(value: datetime, *, field: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must be timezone-aware")
    return value.astimezone(UTC)


def _decimal_string(value: Any, *, field: str) -> str:
    from decimal import Decimal

    if not isinstance(value, Decimal):
        raise TypeError(f"{field} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{field} must be finite")
    return str(value)


class MarketHistoryStore:
    """DuckDB persistence for venue-agnostic raw instrument observations."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        if str(self.path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = duckdb.connect(str(self.path))
        self._connection.execute("SET TimeZone='UTC'")
        self._initialize_schema()

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """Expose the read/write connection for focused local verification."""
        return self._connection

    def _initialize_schema(self) -> None:
        self._connection.execute("CREATE SEQUENCE IF NOT EXISTS instrument_id_sequence START 1")
        self._connection.execute(
            "CREATE SEQUENCE IF NOT EXISTS collection_error_id_sequence START 1"
        )
        self._connection.execute(
            """
            CREATE TABLE IF NOT EXISTS instruments (
                instrument_id BIGINT PRIMARY KEY DEFAULT nextval('instrument_id_sequence'),
                venue VARCHAR NOT NULL,
                venue_symbol VARCHAR NOT NULL,
                base VARCHAR NOT NULL,
                quote VARCHAR NOT NULL,
                settlement VARCHAR NOT NULL,
                instrument_type VARCHAR NOT NULL,
                first_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
                last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
                UNIQUE (venue, venue_symbol)
            )
            """
        )
        self._connection.execute(
            """
            CREATE TABLE IF NOT EXISTS quote_observations (
                sample_at TIMESTAMP WITH TIME ZONE NOT NULL,
                instrument_id BIGINT NOT NULL,
                received_at TIMESTAMP WITH TIME ZONE NOT NULL,
                exchange_timestamp TIMESTAMP WITH TIME ZONE,
                bid_price VARCHAR NOT NULL,
                bid_amount VARCHAR NOT NULL,
                ask_price VARCHAR NOT NULL,
                ask_amount VARCHAR NOT NULL,
                PRIMARY KEY (instrument_id, sample_at)
            )
            """
        )
        self._connection.execute(
            """
            CREATE TABLE IF NOT EXISTS collection_errors (
                error_id BIGINT PRIMARY KEY DEFAULT nextval('collection_error_id_sequence'),
                occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
                sample_at TIMESTAMP WITH TIME ZONE,
                venue VARCHAR NOT NULL,
                venue_symbol VARCHAR,
                operation VARCHAR NOT NULL,
                error_type VARCHAR NOT NULL,
                message VARCHAR NOT NULL
            )
            """
        )

    def _upsert_instrument(self, instrument: Instrument, seen_at: datetime) -> int:
        row = self._connection.execute(
            """
            SELECT instrument_id
            FROM instruments
            WHERE venue = ? AND venue_symbol = ?
            """,
            [instrument.venue, instrument.venue_symbol],
        ).fetchone()
        if row is None:
            self._connection.execute(
                """
                INSERT INTO instruments (
                    venue,
                    venue_symbol,
                    base,
                    quote,
                    settlement,
                    instrument_type,
                    first_seen_at,
                    last_seen_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    instrument.venue,
                    instrument.venue_symbol,
                    instrument.base,
                    instrument.quote,
                    instrument.settlement,
                    instrument.market_type.value,
                    seen_at,
                    seen_at,
                ],
            )
            row = self._connection.execute(
                """
                SELECT instrument_id
                FROM instruments
                WHERE venue = ? AND venue_symbol = ?
                """,
                [instrument.venue, instrument.venue_symbol],
            ).fetchone()
            if row is None:
                raise RuntimeError("inserted instrument could not be read back")
        else:
            self._connection.execute(
                """
                UPDATE instruments
                SET last_seen_at = ?
                WHERE instrument_id = ?
                """,
                [seen_at, row[0]],
            )
        return int(row[0])

    def write_capture(
        self,
        *,
        sample_at: datetime,
        seen_at: datetime,
        occurred_at: datetime,
        instruments: Iterable[Instrument],
        observations: Iterable[QuoteObservation],
        errors: Iterable[CollectionError],
    ) -> None:
        """Commit one capture, retaining successful rows alongside errors."""
        sample_at = _utc(sample_at, field="sample_at")
        seen_at = _utc(seen_at, field="seen_at")
        occurred_at = _utc(occurred_at, field="occurred_at")
        instrument_ids: dict[Instrument, int] = {}
        unique_instruments = tuple(dict.fromkeys(instruments))
        self._connection.execute("BEGIN TRANSACTION")
        try:
            for instrument in unique_instruments:
                instrument_ids[instrument] = self._upsert_instrument(instrument, seen_at)

            for observation in observations:
                instrument_id = instrument_ids.get(observation.instrument)
                if instrument_id is None:
                    raise ValueError("observation instrument was not part of the capture")
                exchange_timestamp = (
                    None
                    if observation.exchange_timestamp is None
                    else _utc(observation.exchange_timestamp, field="exchange_timestamp")
                )
                self._connection.execute(
                    """
                    INSERT INTO quote_observations (
                        sample_at,
                        instrument_id,
                        received_at,
                        exchange_timestamp,
                        bid_price,
                        bid_amount,
                        ask_price,
                        ask_amount
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (instrument_id, sample_at) DO NOTHING
                    """,
                    [
                        sample_at,
                        instrument_id,
                        _utc(observation.received_at, field="received_at"),
                        exchange_timestamp,
                        _decimal_string(observation.bid_price, field="bid_price"),
                        _decimal_string(observation.bid_amount, field="bid_amount"),
                        _decimal_string(observation.ask_price, field="ask_price"),
                        _decimal_string(observation.ask_amount, field="ask_amount"),
                    ],
                )

            for collection_error in errors:
                instrument = collection_error.instrument
                self._connection.execute(
                    """
                    INSERT INTO collection_errors (
                        occurred_at,
                        sample_at,
                        venue,
                        venue_symbol,
                        operation,
                        error_type,
                        message
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        occurred_at,
                        sample_at,
                        collection_error.venue,
                        None if instrument is None else instrument.venue_symbol,
                        collection_error.operation,
                        type(collection_error.error).__name__,
                        str(collection_error.error),
                    ],
                )
            self._connection.execute("COMMIT")
        except Exception:
            self._connection.execute("ROLLBACK")
            raise

    def count(self, table: str) -> int:
        if table not in {"instruments", "quote_observations", "collection_errors"}:
            raise ValueError("unsupported table")
        row = self._connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        return 0 if row is None else int(row[0])

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> MarketHistoryStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


__all__ = ["MarketHistoryStore"]
