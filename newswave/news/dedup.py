"""News de-duplication (Spec §4).

Layer 1 (article level, BEFORE classification, so duplicates cost no tokens): article_id already
seen (in-memory LRU, then DB `news_events`).
Layer 2 (ticker level, AFTER classification): same symbol had the same catalyst, or a near-identical
headline (token Jaccard >= 0.6), within the cooldown. Layer 2 state is rebuilt lazily per symbol from the DB (recent news_events headlines and
persisted catalyst marks), so cooldowns survive restarts. Layer 1 and layer 2 are separate entry
points: call check_article before classification and check_ticker after.
"""
from __future__ import annotations

import json
import re
from collections import OrderedDict
from datetime import datetime, timedelta

from newswave.clock import Clock
from newswave.db.repo import Repository
from newswave.domain import NewsEvent, RejectReason

JACCARD_THRESHOLD = 0.6
CATALYST_KIND = "catalyst_cooldown"  # system_events kind used to persist cooldowns
_TOKEN = re.compile(r"[a-z0-9]+")


def headline_tokens(headline: str) -> frozenset[str]:
    return frozenset(_TOKEN.findall(headline.lower()))


def jaccard(a: frozenset[str], b: frozenset[str]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _norm(catalyst: str) -> str:
    return " ".join(catalyst.lower().split())


class NewsDeduplicator:
    def __init__(self, repo: Repository, clock: Clock, cooldown_minutes: float = 60,
                 lru_size: int = 10_000) -> None:
        self.repo = repo
        self.clock = clock
        self.cooldown = timedelta(minutes=cooldown_minutes)
        self._lru_size = lru_size
        self._seen: OrderedDict[int, None] = OrderedDict()
        self._catalysts: dict[tuple[str, str], datetime] = {}
        self._loaded: set[str] = set()
        self._headlines: dict[str, list[tuple[datetime, frozenset[str], int]]] = {}

    # ---- layer 1 ----
    def check_article(self, event: NewsEvent) -> RejectReason | None:
        """Layer 1. Claims the article_id: a second call for the same id returns DUPLICATE_NEWS."""
        aid = event.article_id
        if aid in self._seen:
            self._seen.move_to_end(aid)
            return RejectReason.DUPLICATE_NEWS
        if self.repo.fetch("news_events", article_id=aid, limit=1):
            self._remember(aid)
            return RejectReason.DUPLICATE_NEWS
        self._remember(aid)
        return None

    def _remember(self, aid: int) -> None:
        self._seen[aid] = None
        self._seen.move_to_end(aid)
        while len(self._seen) > self._lru_size:
            self._seen.popitem(last=False)

    # ---- layer 2 ----
    def _load_symbol(self, symbol: str, now: datetime) -> None:
        """Lazily rebuild this symbol's cooldown state from the DB (survives restarts)."""
        if symbol in self._loaded:
            return
        self._loaded.add(symbol)
        since = now - self.cooldown
        entries = self._headlines.setdefault(symbol, [])
        known = {aid for _, _, aid in entries}
        for row in self.repo.fetch_since("news_events", "received_at", since):
            try:
                syms = json.loads(row["symbols"] or "[]")
                ts = datetime.fromisoformat(row["received_at"])
            except (ValueError, TypeError):
                continue
            if symbol in syms and row["article_id"] not in known:
                entries.append((ts, headline_tokens(row["headline"] or ""), row["article_id"]))
        for row in self.repo.fetch_since("system_events", "ts", since, kind=CATALYST_KIND,
                                         symbol=symbol):
            key = (symbol, _norm(row["message"]))
            ts = datetime.fromisoformat(row["ts"])
            if ts > self._catalysts.get(key, ts - self.cooldown):
                self._catalysts[key] = ts

    def _prune(self, now: datetime) -> None:
        cutoff = now - self.cooldown
        self._catalysts = {k: t for k, t in self._catalysts.items() if t > cutoff}
        for sym in list(self._headlines):
            kept = [e for e in self._headlines[sym] if e[0] > cutoff]
            if kept:
                self._headlines[sym] = kept
            else:
                del self._headlines[sym]

    def check_ticker(self, event: NewsEvent, symbol: str, catalyst: str | None = None
                     ) -> RejectReason | None:
        """Layer 2 for one (event, symbol); runs the headline check even without a catalyst label.

        Passing records the headline for later comparisons.
        """
        now = self.clock.now()
        self._load_symbol(symbol, now)
        self._prune(now)
        if catalyst and _norm(catalyst):
            ts = self._catalysts.get((symbol, _norm(catalyst)))
            if ts is not None and now - ts < self.cooldown:
                return RejectReason.DUPLICATE_NEWS
        tokens = headline_tokens(event.headline)
        entries = self._headlines.setdefault(symbol, [])
        for _, other, aid in entries:
            if aid != event.article_id and jaccard(tokens, other) >= JACCARD_THRESHOLD:
                return RejectReason.DUPLICATE_NEWS
        if not any(aid == event.article_id for _, _, aid in entries):
            entries.append((now, tokens, event.article_id))
        return None

    def mark_traded_catalyst(self, symbol: str, catalyst: str, ts: datetime) -> None:
        """Start the cooldown for (symbol, catalyst); persisted so it survives restarts."""
        self._catalysts[(symbol, _norm(catalyst))] = ts
        self.repo.insert("system_events", ts=ts, kind=CATALYST_KIND, symbol=symbol,
                         message=catalyst, data=None)
