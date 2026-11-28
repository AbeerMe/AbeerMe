"""Settings (env, secrets, flags) and StrategyParams (all numeric strategy knobs).

Secrets are read only from the environment and are redacted in repr().
"""
from __future__ import annotations

import dataclasses
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field, fields

from dotenv import load_dotenv

from newswave.safety import PAPER_TRADING_URL

NEWS_WS_URL = "wss://stream.data.alpaca.markets/v1beta1/news"
DATA_WS_URL = "wss://stream.data.alpaca.markets/v2/iex"
DATA_REST_URL = "https://data.alpaca.markets"


def _bool(value: str | bool | None, default: bool) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    alpaca_api_key: str = field(default="", repr=False)
    alpaca_secret_key: str = field(default="", repr=False)
    anthropic_api_key: str = field(default="", repr=False)
    alpaca_paper: bool = True
    trading_mode: str = "PAPER"
    execution_enabled: bool = False
    database_url: str = "sqlite:///newswave.db"
    dashboard_port: int = 8050
    allow_shorts: bool = False
    trading_base_url: str = PAPER_TRADING_URL
    news_ws_url: str = NEWS_WS_URL
    data_ws_url: str = DATA_WS_URL
    data_url: str = DATA_REST_URL

    def __repr__(self) -> str:
        def red(v: str) -> str:
            return "<set>" if v else "<unset>"

        return (
            f"Settings(alpaca_api_key={red(self.alpaca_api_key)}, "
            f"alpaca_secret_key={red(self.alpaca_secret_key)}, "
            f"anthropic_api_key={red(self.anthropic_api_key)}, alpaca_paper={self.alpaca_paper}, "
            f"trading_mode={self.trading_mode!r}, execution_enabled={self.execution_enabled}, "
            f"database_url={self.database_url!r}, dashboard_port={self.dashboard_port}, "
            f"allow_shorts={self.allow_shorts}, trading_base_url={self.trading_base_url!r})"
        )

    __str__ = __repr__

    @classmethod
    def load(cls, env: Mapping[str, str] | None = None, dotenv: bool | None = None) -> Settings:
        """Build Settings from env. If env is None, uses os.environ (after loading `.env`).

        Pass an explicit mapping in tests; no .env is read in that case unless dotenv=True.
        """
        if dotenv is None:
            dotenv = env is None
        if dotenv:
            load_dotenv()
        e: Mapping[str, str] = os.environ if env is None else env
        return cls(
            alpaca_api_key=e.get("ALPACA_API_KEY", ""),
            alpaca_secret_key=e.get("ALPACA_SECRET_KEY", ""),
            anthropic_api_key=e.get("ANTHROPIC_API_KEY", ""),
            alpaca_paper=_bool(e.get("ALPACA_PAPER"), True),
            trading_mode=e.get("TRADING_MODE", "PAPER").strip(),
            execution_enabled=_bool(e.get("EXECUTION_ENABLED"), False),
            database_url=e.get("DATABASE_URL", "sqlite:///newswave.db"),
            dashboard_port=int(e.get("DASHBOARD_PORT", "8050")),
            allow_shorts=_bool(e.get("ALLOW_SHORTS"), False),
            # Override is honoured only so the safety guard can reject non-paper values.
            trading_base_url=e.get("ALPACA_BASE_URL") or PAPER_TRADING_URL,
        )


@dataclass(frozen=True)
class StrategyParams:
    """Every numeric strategy parameter. Override via env NW_<NAME_UPPERCASE>."""

    version: str = "newswave_v1.0"
    NEWS_MAX_AGE_SECONDS: int = 120
    CATALYST_COOLDOWN_MINUTES: int = 60
    AI_MIN_CONFIDENCE: float = 0.75
    RVOL_MIN: float = 2.0
    MIN_IMPULSE_PCT: float = 1.5
    BAR_MINUTES: int = 5
    EMA_PERIOD: int = 9
    ATR_PERIOD: int = 14
    EMA_TOUCH_TOLERANCE_ATR: float = 0.20
    PULLBACK_MIN_BARS: int = 1
    PULLBACK_MAX_BARS: int = 4
    EMA_COLLAPSE_ATR: float = 0.5  # close more than this many ATR below EMA9 = collapse
    SETUP_EXPIRATION_MINUTES: int = 45
    BREAKOUT_BUFFER_ATR: float = 0.05
    MIN_STOP_ATR: float = 0.75
    RISK_PER_TRADE_PCT: float = 1.0
    MAX_POSITION_PCT: float = 35
    MAX_DAILY_LOSS_PCT: float = 10
    MAX_CONCURRENT_POSITIONS: int = 3
    MAX_CONCURRENT_RISK_PCT: float = 3
    PARTIAL_AT_R: float = 1.0
    PARTIAL_FRACTION: float = 0.5
    ATR_TRAIL_MULTIPLIER: float = 2.0
    TIME_STOP_ENABLED: bool = True
    TIME_STOP_MINUTES: int = 60
    TIME_STOP_MIN_R: float = 0.5
    NO_NEW_ENTRIES_AFTER: str = "15:30"  # America/New_York
    EOD_FLATTEN_AT: str = "15:55"  # America/New_York
    MIN_PRICE: float = 3
    MAX_PRICE: float = 500
    MIN_AVG_DAILY_VOLUME_IEX: int = 20000  # liquidity proxy, IEX shares/day
    MAX_SUBSCRIPTIONS: int = 30
    RESERVED_SYMBOLS: tuple[str, ...] = ("SPY", "QQQ")
    STARTING_EQUITY: float = 6000
    SHADOW_RVOL_MIN: float = 1.5

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> StrategyParams:
        e: Mapping[str, str] = os.environ if env is None else env
        defaults = cls()
        kwargs: dict[str, object] = {}
        for f in fields(cls):
            key = "NW_" + f.name.upper()
            raw = e.get(key)
            if raw is None or raw == "":
                continue
            default = getattr(defaults, f.name)
            if isinstance(default, bool):
                kwargs[f.name] = _bool(raw, default)
            elif isinstance(default, int):
                kwargs[f.name] = int(raw)
            elif isinstance(default, float):
                kwargs[f.name] = float(raw)
            elif isinstance(default, tuple):
                kwargs[f.name] = tuple(s.strip().upper() for s in raw.split(",") if s.strip())
            else:
                kwargs[f.name] = raw
        return cls(**kwargs)  # type: ignore[arg-type]

    def to_dict(self) -> dict[str, object]:
        d = dataclasses.asdict(self)
        d["RESERVED_SYMBOLS"] = list(self.RESERVED_SYMBOLS)
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)
