"""IEX market-data stream (Spec §7): trades, quotes, 1-minute bars, trading-status (halt) messages.

Built on ResilientWebSocket. The subscribe message is regenerated from the current active set on every
(re)connect, so subscriptions survive reconnects. Dynamic changes go out via `apply_diff()`.
Callbacks run inline in the read loop and must not block.
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from newswave.config import Settings
from newswave.domain import Bar, Tick
from newswave.logging import get_logger
from newswave.news.stream import parse_ts
from newswave.streams.ws import ConnectFactory, Message, ResilientWebSocket

IEX_WS_URL = "wss://stream.data.alpaca.markets/v2/iex"
HALT_STATUS_CODE = "H"


@dataclass(frozen=True)
class Quote:
    symbol: str
    ts: datetime
    bid: float
    ask: float
    bid_size: int
    ask_size: int


@dataclass(frozen=True)
class TradingStatus:
    symbol: str
    ts: datetime
    status_code: str
    status_message: str
    reason_code: str
    reason_message: str

    @property
    def halted(self) -> bool:
        return self.status_code == HALT_STATUS_CODE


def parse_tick(m: Message) -> Tick:
    return Tick(str(m["S"]).upper(), parse_ts(m["t"]), float(m["p"]), int(m["s"]))


def parse_quote(m: Message) -> Quote:
    return Quote(str(m["S"]).upper(), parse_ts(m["t"]), float(m["bp"]), float(m["ap"]),
                 int(m["bs"]), int(m["as"]))


def parse_bar(m: Message) -> Bar:
    return Bar(
        symbol=str(m["S"]).upper(), start=parse_ts(m["t"]), timeframe_minutes=1,
        open=float(m["o"]), high=float(m["h"]), low=float(m["l"]), close=float(m["c"]),
        volume=int(m["v"]), vwap=None if m.get("vw") is None else float(m["vw"]),
        trade_count=None if m.get("n") is None else int(m["n"]),
    )


def parse_status(m: Message) -> TradingStatus:
    return TradingStatus(str(m["S"]).upper(), parse_ts(m["t"]), str(m.get("sc", "")),
                         str(m.get("sm", "")), str(m.get("rc", "")), str(m.get("rm", "")))


class MarketDataStream:
    def __init__(
        self,
        settings: Settings,
        active_symbols: Callable[[], Iterable[str]],
        *,
        on_tick: Callable[[Tick], Awaitable[None]] | None = None,
        on_quote: Callable[[Quote], Awaitable[None]] | None = None,
        on_bar: Callable[[Bar], Awaitable[None]] | None = None,
        on_status: Callable[[TradingStatus], Awaitable[None]] | None = None,
        connect: ConnectFactory | None = None,
        **ws_kwargs: Any,
    ) -> None:
        self.settings = settings
        self._active = active_symbols
        self.on_tick, self.on_quote, self.on_bar, self.on_status = on_tick, on_quote, on_bar, on_status
        self._log = get_logger("newswave.marketdata")
        ws_kwargs.setdefault("stale_timeout", 600.0)
        self.ws = ResilientWebSocket(
            settings.data_ws_url, self._auth, self._subscribe, self._handle,
            connect=connect, name="iex", **ws_kwargs,
        )

    def _auth(self) -> Message:
        return {"action": "auth", "key": self.settings.alpaca_api_key,
                "secret": self.settings.alpaca_secret_key}

    @staticmethod
    def _sub_message(action: str, symbols: list[str]) -> Message:
        return {"action": action, "trades": symbols, "quotes": symbols, "bars": symbols, "statuses": symbols}

    def _subscribe(self) -> Message | None:
        symbols = sorted({s.upper() for s in self._active()})
        return self._sub_message("subscribe", symbols) if symbols else None

    async def apply_diff(self, to_subscribe: Iterable[str], to_unsubscribe: Iterable[str]) -> bool:
        """Send incremental (un)subscribes on the live connection. If not connected, the full current set
        is sent on the next (re)connect, so a False return needs no retry."""
        sub, unsub = sorted({s.upper() for s in to_subscribe}), sorted({s.upper() for s in to_unsubscribe})
        ok = True
        if unsub:
            ok = await self.ws.send(self._sub_message("unsubscribe", unsub)) and ok
        if sub:
            ok = await self.ws.send(self._sub_message("subscribe", sub)) and ok
        return ok

    def start(self) -> Any:
        return self.ws.start()

    async def stop(self) -> None:
        await self.ws.stop()

    async def _handle(self, msg: Message) -> None:
        kind = msg.get("T")
        try:
            if kind == "t" and self.on_tick:
                await self.on_tick(parse_tick(msg))
            elif kind == "q" and self.on_quote:
                await self.on_quote(parse_quote(msg))
            elif kind == "b" and self.on_bar:
                await self.on_bar(parse_bar(msg))
            elif kind == "s" and self.on_status:
                await self.on_status(parse_status(msg))
        except (KeyError, ValueError, TypeError) as exc:
            self._log.warning("bad_market_message", kind=kind, error=repr(exc))
