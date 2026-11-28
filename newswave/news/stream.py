"""Alpaca news stream -> NewsEvent (Spec §4)."""
from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from newswave.clock import Clock, SystemClock
from newswave.config import Settings
from newswave.domain import NewsEvent
from newswave.logging import get_logger
from newswave.streams.ws import ConnectFactory, Message, ResilientWebSocket

_FRACTION = re.compile(r"(\.\d{6})\d+")


def parse_ts(value: Any) -> datetime:
    """Parse an Alpaca RFC3339 timestamp (possibly nanosecond precision) to tz-aware UTC."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"bad timestamp {value!r}")
    dt = datetime.fromisoformat(_FRACTION.sub(r"\1", value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def parse_news(msg: Message, received_at: datetime) -> NewsEvent:
    """Build a NewsEvent from an Alpaca `T == "n"` message. Raises ValueError/KeyError/TypeError."""
    created = parse_ts(msg["created_at"])
    updated = parse_ts(msg["updated_at"]) if msg.get("updated_at") else created
    symbols = msg.get("symbols") or []
    if not isinstance(symbols, list):
        raise TypeError("symbols must be a list")
    headline = msg["headline"]
    if not isinstance(headline, str) or not headline.strip():
        raise ValueError("empty headline")
    return NewsEvent(
        article_id=int(msg["id"]), received_at=received_at, created_at=created, updated_at=updated,
        headline=headline, summary=str(msg.get("summary") or ""),
        content=str(msg.get("content") or ""),
        symbols=tuple(str(s).upper() for s in symbols), source=str(msg.get("source") or ""),
        url=str(msg.get("url") or ""),
    )


class NewsStream:
    def __init__(
        self,
        settings: Settings,
        on_news: Callable[[NewsEvent], Awaitable[None]],
        clock: Clock | None = None,
        *,
        connect: ConnectFactory | None = None,
        **ws_kwargs: Any,
    ) -> None:
        # NOTE: on_news runs inline in the websocket read loop and must not block (do the work
        # elsewhere, e.g. enqueue onto an asyncio.Queue); a slow callback stalls the stream.
        self.settings = settings
        self.on_news = on_news
        self.clock: Clock = clock or SystemClock()
        self._log = get_logger("newswave.news")
        ws_kwargs.setdefault("stale_timeout", 600.0)  # news can be quiet; Alpaca sends no heartbeat
        self.ws = ResilientWebSocket(
            settings.news_ws_url, self._auth, self._subscribe, self._handle,
            connect=connect, name="news", **ws_kwargs,
        )

    def _auth(self) -> Message:
        return {"action": "auth", "key": self.settings.alpaca_api_key,
                "secret": self.settings.alpaca_secret_key}

    @staticmethod
    def _subscribe() -> Message:
        return {"action": "subscribe", "news": ["*"]}

    async def _handle(self, msg: Message) -> None:
        if msg.get("T") != "n":
            return
        received_at = self.clock.now()
        try:
            event = parse_news(msg, received_at)
        except (KeyError, ValueError, TypeError) as exc:
            self._log.warning("bad_news_message", error=repr(exc), id=msg.get("id"))
            return
        await self.on_news(event)

    def start(self):
        return self.ws.start()

    async def run(self) -> None:
        await self.ws.run()

    async def stop(self) -> None:
        await self.ws.stop()
