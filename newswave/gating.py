"""AI gating (Spec §6). Shortability is checked elsewhere (strategy/execution)."""
from __future__ import annotations

from newswave.domain import Classification, Direction, RejectReason, Side


def gate(
    classification: Classification, allow_shorts: bool, min_conf: float
) -> tuple[Side | None, RejectReason | None]:
    if classification.error:
        return None, RejectReason.AI_ERROR
    d = classification.direction
    if d == Direction.NEUTRAL:
        return None, RejectReason.AI_NEUTRAL
    if d == Direction.BEARISH and not allow_shorts:
        return None, RejectReason.AI_BEARISH
    if not classification.material:
        return None, RejectReason.AI_NOT_MATERIAL
    if classification.confidence < min_conf:
        return None, RejectReason.AI_LOW_CONFIDENCE
    if d == Direction.BULLISH:
        return Side.LONG, None
    if d == Direction.BEARISH:
        if allow_shorts:
            return Side.SHORT, None
        return None, RejectReason.AI_BEARISH
    return None, RejectReason.AI_NEUTRAL
