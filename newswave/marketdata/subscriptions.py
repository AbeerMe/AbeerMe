"""Dynamic IEX subscription manager (Spec §7).

Free Alpaca feed allows 30 simultaneous symbols. SPY/QQQ are reserved and always subscribed; the other
slots are event-driven. When full, priority is OPEN_POSITION > ARMED_SETUP > CATALYST (catalysts ranked by
confidence, then recency). A request may only evict a symbol of STRICTLY lower priority; reserved symbols and
open positions are never evicted. A rejected request means the caller records RejectReason.SUBSCRIPTION_FULL.

State is in-memory only: open positions / armed setups are re-derivable from the DB on restart.
Changes are accumulated as a diff (`take_diff()`) that the stream applies; a symbol subscribed and released
before the diff is taken cancels out.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import IntEnum


class Priority(IntEnum):
    CATALYST = 1
    ARMED_SETUP = 2
    OPEN_POSITION = 3


@dataclass(frozen=True)
class SubscribeResult:
    accepted: bool
    evicted: str | None = None


@dataclass(frozen=True)
class SubscriptionDiff:
    to_subscribe: tuple[str, ...] = ()
    to_unsubscribe: tuple[str, ...] = ()

    def __bool__(self) -> bool:
        return bool(self.to_subscribe or self.to_unsubscribe)


@dataclass
class _Entry:
    priority: Priority
    confidence: float
    last_used: datetime | None


@dataclass
class SubscriptionManager:
    max_total: int = 30
    reserved: tuple[str, ...] = ("SPY", "QQQ")
    _entries: dict[str, _Entry] = field(default_factory=dict, init=False, repr=False)
    _add: set[str] = field(default_factory=set, init=False, repr=False)
    _remove: set[str] = field(default_factory=set, init=False, repr=False)
    _seq: int = field(default=0, init=False, repr=False)

    def __post_init__(self) -> None:
        self.reserved = tuple(s.upper() for s in self.reserved)
        if len(self.reserved) > self.max_total:
            raise ValueError("more reserved symbols than max_total")
        self._order: dict[str, int] = {}
        for s in self.reserved:
            self._entries[s] = _Entry(Priority.OPEN_POSITION, 1.0, None)
            self._add.add(s)

    # ---- queries
    def active(self) -> set[str]:
        return set(self._entries)

    def is_active(self, symbol: str) -> bool:
        return symbol.upper() in self._entries

    def priority_of(self, symbol: str) -> Priority | None:
        e = self._entries.get(symbol.upper())
        return None if e is None or symbol.upper() in self.reserved else e.priority

    # ---- mutations
    def request(self, symbol: str, priority: Priority | int, confidence: float, ts: datetime) -> SubscribeResult:
        symbol = symbol.upper()
        priority = Priority(priority)
        existing = self._entries.get(symbol)
        if existing is not None:
            if symbol not in self.reserved:
                existing.priority = max(existing.priority, priority)
                existing.confidence = max(existing.confidence, confidence)
            existing.last_used = ts
            self._touch(symbol)
            return SubscribeResult(True)
        evicted: str | None = None
        if len(self._entries) >= self.max_total:
            evicted = self._pick_victim(priority)
            if evicted is None:
                return SubscribeResult(False)
            self._drop(evicted)
        self._entries[symbol] = _Entry(priority, confidence, ts)
        self._touch(symbol)
        if symbol in self._remove:
            self._remove.discard(symbol)  # unsubscribed earlier in the same diff window: still live
        else:
            self._add.add(symbol)
        return SubscribeResult(True, evicted)

    def promote(self, symbol: str, priority: Priority | int) -> bool:
        """Raise a subscribed symbol's priority (never lowers). False if not subscribed."""
        symbol = symbol.upper()
        e = self._entries.get(symbol)
        if e is None:
            return False
        if symbol not in self.reserved:
            e.priority = max(e.priority, Priority(priority))
        self._touch(symbol)
        return True

    def demote(self, symbol: str, priority: Priority | int) -> bool:
        """Set a (non-reserved) symbol's priority, e.g. position closed -> back to CATALYST."""
        e = self._entries.get(symbol.upper())
        if e is None or symbol.upper() in self.reserved:
            return False
        e.priority = Priority(priority)
        return True

    def release(self, symbol: str) -> bool:
        """Free the slot (setup expired / trade closed). Reserved symbols are never released."""
        symbol = symbol.upper()
        if symbol not in self._entries or symbol in self.reserved:
            return False
        self._drop(symbol)
        return True

    def take_diff(self) -> SubscriptionDiff:
        diff = SubscriptionDiff(tuple(sorted(self._add)), tuple(sorted(self._remove)))
        self._add.clear()
        self._remove.clear()
        return diff

    # ---- internals
    def _touch(self, symbol: str) -> None:
        self._seq += 1
        self._order[symbol] = self._seq

    def _drop(self, symbol: str) -> None:
        del self._entries[symbol]
        self._order.pop(symbol, None)
        if symbol in self._add:
            self._add.discard(symbol)  # never sent: cancel out
        else:
            self._remove.add(symbol)

    def _pick_victim(self, requester: Priority) -> str | None:
        candidates = [
            (e.priority, e.confidence, e.last_used or datetime.min.replace(tzinfo=UTC), self._order.get(s, 0), s)
            for s, e in self._entries.items()
            if s not in self.reserved and e.priority < requester and e.priority < Priority.OPEN_POSITION
        ]
        if not candidates:
            return None
        # lowest priority, then lowest confidence, then least recently used (by event timestamp)
        return min(candidates)[4]
