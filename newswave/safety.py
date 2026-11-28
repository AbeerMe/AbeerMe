"""Paper-only safety guard (Spec §3, §33).

PAPER_TRADING_URL is the ONLY trading endpoint constant in the codebase.
Data endpoints are allowed separately. Call assert_paper_only(settings) at startup.
"""
from __future__ import annotations

from typing import Any
from urllib.parse import urlparse

PAPER_TRADING_URL = "https://paper-api.alpaca.markets"
PAPER_TRADING_HOST = "paper-api.alpaca.markets"
ALLOWED_DATA_HOSTS = frozenset({"stream.data.alpaca.markets", "data.alpaca.markets"})


class LiveTradingRefused(RuntimeError):
    """Raised when configuration could allow anything other than paper trading."""


def assert_paper_only(settings: Any) -> None:
    """Abort unless TRADING_MODE=PAPER, ALPACA_PAPER is true and trading URL is the paper host."""
    mode = str(getattr(settings, "trading_mode", "")).strip()
    if mode != "PAPER":
        raise LiveTradingRefused(f"TRADING_MODE must be 'PAPER' (got {mode!r})")
    if getattr(settings, "alpaca_paper", None) is not True:
        raise LiveTradingRefused("ALPACA_PAPER must be true")
    url = str(getattr(settings, "trading_base_url", "") or "")
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != PAPER_TRADING_HOST or parsed.port not in (None, 443):
        raise LiveTradingRefused(f"Trading base URL must be {PAPER_TRADING_URL} (got {url!r})")
    for attr in ("news_ws_url", "data_ws_url", "data_url"):
        data_url = str(getattr(settings, attr, "") or "")
        if data_url:
            host = urlparse(data_url).hostname
            if host not in ALLOWED_DATA_HOSTS:
                raise LiveTradingRefused(f"{attr} host {host!r} is not an allowed data host")
