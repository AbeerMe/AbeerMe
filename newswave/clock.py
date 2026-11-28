"""Injectable clock. The only module allowed to call datetime.now()."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol


class Clock(Protocol):
    def now(self) -> datetime:
        """Current time, tz-aware UTC."""
        ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class FakeClock:
    """Manually controlled clock for tests and replay."""

    def __init__(self, start: datetime | None = None) -> None:
        start = start or datetime(2026, 1, 5, 14, 30, tzinfo=UTC)
        self._now = self._check(start)

    @staticmethod
    def _check(dt: datetime) -> datetime:
        if dt.tzinfo is None:
            raise ValueError("FakeClock requires tz-aware datetimes")
        return dt.astimezone(UTC)

    def now(self) -> datetime:
        return self._now

    def set(self, dt: datetime) -> None:
        self._now = self._check(dt)

    def advance(self, delta: timedelta | float) -> datetime:
        """Advance by a timedelta or a number of seconds; returns the new time."""
        if not isinstance(delta, timedelta):
            delta = timedelta(seconds=delta)
        self._now += delta
        return self._now
