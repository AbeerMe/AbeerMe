"""Broker data interfaces (Protocols) and their Alpaca implementations (paper trading, IEX feed only).

The Alpaca implementations are synchronous/blocking; call them via `asyncio.to_thread` from async code.
They are constructed only after `assert_paper_only(settings)`; `url_override` is never passed.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from newswave.domain import Bar
from newswave.safety import assert_paper_only


@dataclass(frozen=True)
class AssetInfo:
    symbol: str
    tradable: bool
    shortable: bool
    easy_to_borrow: bool
    exchange: str
    asset_class: str
    status: str


class AssetProvider(Protocol):
    def get_asset(self, symbol: str) -> AssetInfo | None:
        """Asset details, or None if the broker does not know the symbol."""
        ...


class HistoricalBars(Protocol):
    def get_bars(
        self, symbol: str, start: datetime, end: datetime, timeframe_minutes: int, feed: str = "iex"
    ) -> list[Bar]: ...


def _enum_str(value: Any) -> str:
    return str(getattr(value, "value", value))


class AlpacaAssetProvider:
    def __init__(self, settings: Any, client: Any | None = None) -> None:
        assert_paper_only(settings)
        if client is None:
            from alpaca.trading.client import TradingClient

            client = TradingClient(settings.alpaca_api_key, settings.alpaca_secret_key, paper=True)
        self._client = client

    def get_asset(self, symbol: str) -> AssetInfo | None:
        from alpaca.common.exceptions import APIError

        try:
            a = self._client.get_asset(symbol.upper())
        except APIError as exc:
            if getattr(exc, "status_code", None) == 404:
                return None
            raise
        return AssetInfo(
            symbol=str(a.symbol), tradable=bool(a.tradable), shortable=bool(a.shortable),
            easy_to_borrow=bool(a.easy_to_borrow), exchange=_enum_str(a.exchange),
            asset_class=_enum_str(a.asset_class), status=_enum_str(a.status),
        )


class AlpacaHistoricalBars:
    def __init__(self, settings: Any, client: Any | None = None) -> None:
        assert_paper_only(settings)
        if client is None:
            from alpaca.data.historical import StockHistoricalDataClient

            client = StockHistoricalDataClient(settings.alpaca_api_key, settings.alpaca_secret_key)
        self._client = client

    def get_bars(
        self, symbol: str, start: datetime, end: datetime, timeframe_minutes: int, feed: str = "iex"
    ) -> list[Bar]:
        if feed != "iex":
            raise ValueError("only the IEX feed is allowed (never mix SIP baselines)")
        from alpaca.data.enums import DataFeed
        from alpaca.data.requests import StockBarsRequest
        from alpaca.data.timeframe import TimeFrame, TimeFrameUnit

        req = StockBarsRequest(
            symbol_or_symbols=symbol.upper(), start=start, end=end,
            timeframe=TimeFrame(timeframe_minutes, TimeFrameUnit.Minute), feed=DataFeed.IEX,
        )
        result = self._client.get_stock_bars(req)
        raw = result.data.get(symbol.upper(), []) if hasattr(result, "data") else []
        out: list[Bar] = []
        for b in raw:
            ts = b.timestamp if b.timestamp.tzinfo else b.timestamp.replace(tzinfo=UTC)
            out.append(Bar(
                symbol=symbol.upper(), start=ts.astimezone(UTC), timeframe_minutes=timeframe_minutes,
                open=float(b.open), high=float(b.high), low=float(b.low), close=float(b.close),
                volume=int(b.volume), vwap=None if b.vwap is None else float(b.vwap),
                trade_count=None if b.trade_count is None else int(b.trade_count),
            ))
        return out
