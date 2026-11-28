"""Persisted, human-readable decision timeline (Spec §27): system_events with kind='timeline'."""
from __future__ import annotations

from typing import Any

from newswave.clock import Clock
from newswave.db.repo import Repository
from newswave.logging import get_logger

TIMELINE_KIND = "timeline"


class Timeline:
    def __init__(self, repo: Repository, clock: Clock) -> None:
        self.repo = repo
        self.clock = clock
        self._log = get_logger("newswave.timeline")

    def log(self, symbol: str | None, message: str, /, **data: Any) -> None:
        """Persist a timeline line (ts from the injected clock) and emit a structlog line.

        symbol/message are positional-only so `data` may use any key name.
        """
        ts = self.clock.now()
        self.repo.insert("system_events", ts=ts, kind=TIMELINE_KIND, symbol=symbol,
                         message=message, data=data or None)
        # Extra data is nested so keys like ts/symbol/message/event can never collide.
        self._log.info("timeline", ts=ts.isoformat(), symbol=symbol, message=message,
                       data=data or None)

    def recent(self, limit: int = 50) -> list[dict[str, Any]]:
        """Most recent timeline rows, newest first. `data` is returned as stored (JSON text)."""
        return self.repo.fetch("system_events", kind=TIMELINE_KIND, order_by="id", desc=True,
                               limit=limit)
