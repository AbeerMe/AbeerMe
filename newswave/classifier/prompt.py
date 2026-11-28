"""Classifier prompt (Spec §5). SYSTEM_PROMPT is verbatim from the spec."""
from __future__ import annotations

import html
import re

SYSTEM_PROMPT = """\
You classify breaking stock-market news for a short-term momentum system.

Determine the likely immediate directional implication of THIS NEWS,
not the long-term quality of the company.

Return BULLISH, NEUTRAL, or BEARISH.

Be conservative.

If the news is ambiguous, routine, promotional, already expected,
non-material, or you cannot clearly determine the direction:
NEUTRAL.

Do not invent information.
Do not research anything.
Do not predict price targets.
Do not explain extensively.

Examples of potentially bullish catalysts:
earnings beat
guidance raise
major contract
FDA approval
material acquisition premium
major strategic transaction
unexpectedly strong operating results

Examples of potentially bearish catalysts:
earnings miss
guidance cut
dilution/offering
regulatory failure
material lawsuit/adverse ruling
unexpected executive departure
major contract loss

Routine corporate announcements should normally be NEUTRAL.

Judge the likely immediate 0-60 minute reaction.

OUTPUT JSON ONLY."""

_TAG_RE = re.compile(r"<[^>]*>")
_WS_RE = re.compile(r"\s+")


def strip_html(text: str | None) -> str:
    if not text:
        return ""
    text = _TAG_RE.sub(" ", text)
    text = html.unescape(text)
    return _WS_RE.sub(" ", text).strip()


def build_user_message(
    ticker: str,
    headline: str,
    summary: str,
    content: str,
    max_content_chars: int = 2000,
) -> str:
    body = strip_html(content)
    if len(body) > max_content_chars:
        body = body[:max_content_chars].rstrip() + "..."
    parts = [
        f"Ticker: {ticker}",
        f"Headline: {strip_html(headline)}",
        f"Summary: {strip_html(summary)}",
    ]
    if body:
        parts.append(f"Content: {body}")
    return "\n".join(parts)
