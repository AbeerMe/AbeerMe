"""News freshness gate and latency recording (Spec §9)."""
from __future__ import annotations

from newswave.db.repo import Repository
from newswave.domain import NewsEvent, RejectReason


def is_fresh(event: NewsEvent, max_age_s: float) -> bool:
    """Fresh iff received_at - created_at <= max_age_s (exactly the limit is still fresh)."""
    return event.latency_seconds <= max_age_s


def record_freshness(
    repo: Repository, event: NewsEvent, max_age_s: float, strategy_version: str | None = None
) -> bool:
    """Record the latency check in the funnel (stale news is still recorded) and return freshness."""
    fresh = is_fresh(event, max_age_s)
    repo.record_funnel(
        event.article_id, None, "freshness", fresh,
        None if fresh else RejectReason.NEWS_TOO_OLD.value, strategy_version,
    )
    return fresh
