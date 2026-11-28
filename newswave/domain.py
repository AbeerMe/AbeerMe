"""Shared domain types. Later tasks import these; do not redefine them elsewhere."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class Direction(StrEnum):
    BULLISH = "BULLISH"
    NEUTRAL = "NEUTRAL"
    BEARISH = "BEARISH"


class Side(StrEnum):
    LONG = "LONG"
    SHORT = "SHORT"


class SetupStage(StrEnum):
    NEWS = "NEWS"
    WAITING_FOR_VOLUME = "WAITING_FOR_VOLUME"
    WAITING_FOR_IMPULSE = "WAITING_FOR_IMPULSE"
    WAITING_FOR_PULLBACK = "WAITING_FOR_PULLBACK"
    WAITING_FOR_BREAKOUT = "WAITING_FOR_BREAKOUT"
    IN_POSITION = "IN_POSITION"
    CLOSED = "CLOSED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"


class RejectReason(StrEnum):
    AI_NEUTRAL = "AI_NEUTRAL"
    AI_BEARISH = "AI_BEARISH"
    AI_LOW_CONFIDENCE = "AI_LOW_CONFIDENCE"
    AI_NOT_MATERIAL = "AI_NOT_MATERIAL"
    AI_ERROR = "AI_ERROR"
    NEWS_TOO_OLD = "NEWS_TOO_OLD"
    NO_VOLUME = "NO_VOLUME"
    NO_MOMENTUM = "NO_MOMENTUM"
    NO_PULLBACK = "NO_PULLBACK"
    SETUP_EXPIRED = "SETUP_EXPIRED"
    ILLIQUID = "ILLIQUID"
    RISK_LIMIT = "RISK_LIMIT"
    DUPLICATE_NEWS = "DUPLICATE_NEWS"
    NO_MARKET_DATA = "NO_MARKET_DATA"
    SHORT_UNAVAILABLE = "SHORT_UNAVAILABLE"
    HALTED = "HALTED"
    NOT_TRADABLE = "NOT_TRADABLE"
    OUTSIDE_HOURS = "OUTSIDE_HOURS"
    IMPULSE_LOST = "IMPULSE_LOST"
    CONTRADICTORY_NEWS = "CONTRADICTORY_NEWS"
    KILL_SWITCH = "KILL_SWITCH"
    PRICE_OUT_OF_RANGE = "PRICE_OUT_OF_RANGE"
    NOT_US_EQUITY = "NOT_US_EQUITY"
    NO_SYMBOLS = "NO_SYMBOLS"
    SUBSCRIPTION_FULL = "SUBSCRIPTION_FULL"


class ExitReason(StrEnum):
    STOP = "STOP"
    TRAIL = "TRAIL"
    PARTIAL_PROFIT = "PARTIAL_PROFIT"
    TIME_STOP = "TIME_STOP"
    EOD = "EOD"
    RISK_KILL = "RISK_KILL"
    OPPOSITE_NEWS = "OPPOSITE_NEWS"
    NOT_TRADABLE = "NOT_TRADABLE"
    STATE_CORRUPT = "STATE_CORRUPT"


@dataclass(frozen=True)
class NewsEvent:
    article_id: int
    received_at: datetime  # when we received it (UTC)
    created_at: datetime  # Alpaca/Benzinga creation time (UTC)
    updated_at: datetime
    headline: str
    summary: str
    content: str
    symbols: tuple[str, ...]
    source: str
    url: str

    @property
    def latency_seconds(self) -> float:
        """Seconds between publication (created_at) and our receipt."""
        return (self.received_at - self.created_at).total_seconds()


@dataclass(frozen=True)
class Classification:
    direction: Direction
    confidence: float
    material: bool
    catalyst: str
    reason: str
    raw: str  # raw model output, persisted verbatim
    model: str
    latency_ms: int
    error: str | None = None  # set on fail-safe classifications (caller records AI_ERROR)


@dataclass(frozen=True)
class Bar:
    symbol: str
    start: datetime  # UTC, bar open time
    timeframe_minutes: int
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float | None = None
    trade_count: int | None = None


@dataclass(frozen=True)
class Tick:
    symbol: str
    ts: datetime
    price: float
    size: int


@dataclass(frozen=True)
class EntrySignal:
    setup_id: int
    symbol: str
    side: Side
    trigger_price: float
    pullback_high: float
    pullback_low: float
    atr: float
    signal_ts: datetime


@dataclass(frozen=True)
class OrderIntent:
    setup_id: int
    symbol: str
    side: Side
    qty: int
    entry_price: float
    stop_price: float
    risk_dollars: float
    client_order_id: str
    reason: str


@dataclass(frozen=True)
class ExitIntent:
    position_id: int
    symbol: str
    qty: int
    reason: ExitReason
    ts: datetime
