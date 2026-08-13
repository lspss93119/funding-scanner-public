from __future__ import annotations

from datetime import UTC, datetime, timedelta


def next_hourly_sample(now: datetime, *, sample_minute_utc: int = 5) -> datetime:
    """Return the next aligned UTC wall-clock sample without schedule drift."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    if not 0 <= sample_minute_utc <= 59:
        raise ValueError("sample_minute_utc must be between 0 and 59")

    current_utc = now.astimezone(UTC)
    candidate = current_utc.replace(
        minute=sample_minute_utc,
        second=0,
        microsecond=0,
    )
    if candidate < current_utc:
        candidate += timedelta(hours=1)
    return candidate


__all__ = ["next_hourly_sample"]
