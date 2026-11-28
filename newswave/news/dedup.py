"""News de-duplication (Spec §4).

Layer 1 (article level, BEFORE classification, so duplicates cost no tokens): article_id already
seen (in-memory LRU, then DB `news_events`).
Layer 2 (ticker level, AFTER classification): same symbol had the same catalyst, or a near-identical
headline (token Jaccard >= 0.6), within the cooldown. Layer 2 state is in-memory (rebuilt only as
new news arrives after a restart).
"""
from __future__ import annotations

import re
from collections import OrderedDict
from datetime import datetime, timedelta

from newswave.clock import Clock
from newswave.db.repo import Repository
from newswave.domain import NewsEvent, RejectReason

JACCARD_THRESHOLD = 0.6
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
    def check_ticker(self, event: NewsEvent, symbol: str, catalyst: str | None
                     ) -> RejectReason | None:
        """Layer 2 for one (event, symbol). Passing records the headline for later comparisons."""
        now = self.clock.now()
        if catalyst:
            ts = self._catalysts.get((symbol, _norm(catalyst)))
            if ts is not None and now - ts < self.cooldown:
                return RejectReason.DUPLICATE_NEWS
        tokens = headline_tokens(event.headline)
        entries = [e for e in self._headlines.get(symbol, []) if now - e[0] < self.cooldown]
        self._headlines[symbol] = entries
        for _, other, aid in entries:
            if aid != event.article_id and jaccard(tokens, other) >= JACCARD_THRESHOLD:
                return RejectReason.DUPLICATE_NEWS
        if not any(aid == event.article_id for _, _, aid in entries):
            entries.append((now, tokens, event.article_id))
        return None

    def check(self, event: NewsEvent, symbol: str, catalyst: str | None = None
              ) -> RejectReason | None:
        """catalyst None -> layer 1 (pre-classification); catalyst known -> layer 2."""
        if catalyst is None:
            return self.check_article(event)
        return self.check_ticker(event, symbol, catalyst)

    def mark_traded_catalyst(self, symbol: str, catalyst: str, ts: datetime) -> None:
        """Start the cooldown for (symbol, catalyst), e.g. when a setup is armed/traded."""
        self._catalysts[(symbol, _norm(catalyst))] = ts
