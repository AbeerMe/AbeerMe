"""Tolerant parser for the classifier's JSON output."""
from __future__ import annotations

import json
import re
from typing import Any

_VALID = {"BULLISH", "NEUTRAL", "BEARISH"}
_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)```", re.S | re.I)


class ClassificationParseError(ValueError):
    pass


def _extract_object(text: str) -> dict[str, Any]:
    candidates = [text.strip()]
    candidates += [m.strip() for m in _FENCE_RE.findall(text)]
    decoder = json.JSONDecoder()
    for cand in candidates:
        try:
            obj = json.loads(cand)
            if isinstance(obj, dict):
                return obj
        except ValueError:
            pass
        # scan for an embedded object in surrounding prose
        for i, ch in enumerate(cand):
            if ch == "{":
                try:
                    obj, _ = decoder.raw_decode(cand[i:])
                except ValueError:
                    continue
                if isinstance(obj, dict):
                    return obj
    raise ClassificationParseError("no valid JSON object found in model output")


def _to_bool(v: Any) -> bool:
    if isinstance(v, str):
        return v.strip().lower() in {"true", "yes", "1"}
    return bool(v)


def parse_classification(text: str) -> dict[str, Any]:
    if not isinstance(text, str) or not text.strip():
        raise ClassificationParseError("empty model output")
    obj = _extract_object(text)

    direction = str(obj.get("direction", "")).strip().upper()
    if direction not in _VALID:
        direction = "NEUTRAL"

    try:
        conf = float(obj.get("confidence", 0.0))
    except (TypeError, ValueError):
        conf = 0.0
    if conf != conf:  # NaN
        conf = 0.0
    conf = max(0.0, min(1.0, conf))

    reason = " ".join(str(obj.get("reason", "")).split()[:12])
    return {
        "direction": direction,
        "confidence": conf,
        "material": _to_bool(obj.get("material", False)),
        "catalyst": str(obj.get("catalyst", "")).strip(),
        "reason": reason,
    }
