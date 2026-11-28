"""SQLAlchemy Core schema (portable types only; SQLite today, PostgreSQL via DATABASE_URL).

Conventions: timestamps are UTC ISO-8601 strings (Text); JSON is stored as TEXT;
strategy-dependent rows carry `strategy_version`.
"""
from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
)

metadata = MetaData()


def _pk() -> Column:
    return Column("id", Integer, primary_key=True, autoincrement=True)


news_events = Table(
    "news_events", metadata,
    Column("article_id", BigInteger, primary_key=True, autoincrement=False),
    Column("received_at", String(40), nullable=False),
    Column("created_at", String(40), nullable=False),
    Column("updated_at", String(40)),
    Column("headline", Text, nullable=False),
    Column("summary", Text),
    Column("content", Text),
    Column("symbols", Text),  # JSON list
    Column("source", String(64)),
    Column("url", Text),
    Column("latency_seconds", Float),
)

ai_classifications = Table(
    "ai_classifications", metadata,
    _pk(),
    Column("article_id", BigInteger, ForeignKey("news_events.article_id"), nullable=False, index=True),
    Column("symbol", String(16)),
    Column("direction", String(16), nullable=False),
    Column("confidence", Float, nullable=False),
    Column("material", Boolean, nullable=False),
    Column("catalyst", String(128)),
    Column("reason", Text),
    Column("raw", Text),
    Column("model", String(64)),
    Column("latency_ms", Integer),
    Column("created_at", String(40), nullable=False),
)

symbols = Table(
    "symbols", metadata,
    Column("symbol", String(16), primary_key=True),
    Column("tradable", Boolean),
    Column("shortable", Boolean),
    Column("exchange", String(32)),
    Column("avg_daily_volume", Float),
    Column("subscribed", Boolean, nullable=False, default=False),
    Column("armed_until", String(40)),
    Column("last_catalyst_ts", String(40)),
    Column("last_catalyst", String(128)),
    Column("updated_at", String(40)),
)

market_events = Table(
    "market_events", metadata,
    _pk(),
    Column("ts", String(40), nullable=False, index=True),
    Column("symbol", String(16), index=True),
    Column("kind", String(32), nullable=False),  # e.g. HALT, RESUME, SUBSCRIBE, UNSUBSCRIBE
    Column("data", Text),
)

setups = Table(
    "setups", metadata,
    _pk(),
    Column("article_id", BigInteger, ForeignKey("news_events.article_id"), index=True),
    Column("classification_id", Integer, ForeignKey("ai_classifications.id")),
    Column("symbol", String(16), nullable=False, index=True),
    Column("side", String(8), nullable=False),
    Column("stage", String(32), nullable=False, index=True),
    Column("catalyst", String(128)),
    Column("confidence", Float),
    Column("pullback_high", Float),
    Column("pullback_low", Float),
    Column("pullback_bars", Integer),
    Column("impulse_pct", Float),
    Column("rvol", Float),
    Column("atr", Float),
    Column("reject_reason", String(32)),
    Column("is_shadow", Boolean, nullable=False, default=False),
    Column("shadow_reason", String(64)),
    Column("strategy_version", String(32)),
    Column("created_at", String(40), nullable=False),
    Column("updated_at", String(40)),
    Column("expires_at", String(40)),
    Column("closed_at", String(40)),
)

orders = Table(
    "orders", metadata,
    _pk(),
    Column("client_order_id", String(64), nullable=False, unique=True),
    Column("broker_order_id", String(64), index=True),
    Column("setup_id", Integer, ForeignKey("setups.id"), index=True),
    Column("position_id", Integer, index=True),
    Column("symbol", String(16), nullable=False),
    Column("side", String(8), nullable=False),  # LONG/SHORT intent
    Column("order_side", String(8)),  # buy/sell
    Column("order_type", String(16)),
    Column("qty", Integer, nullable=False),
    Column("limit_price", Float),
    Column("stop_price", Float),
    Column("status", String(24), nullable=False),
    Column("filled_qty", Integer, default=0),
    Column("avg_fill_price", Float),
    Column("signal_ts", String(40)),
    Column("submitted_ts", String(40)),
    Column("ack_ts", String(40)),
    Column("filled_ts", String(40)),
    Column("purpose", String(16)),  # ENTRY, STOP, PARTIAL, EXIT
    Column("reason", Text),
    Column("strategy_version", String(32)),
)

fills = Table(
    "fills", metadata,
    _pk(),
    Column("order_id", Integer, ForeignKey("orders.id"), index=True),
    Column("broker_fill_id", String(64), unique=True),
    Column("symbol", String(16), nullable=False),
    Column("qty", Integer, nullable=False),
    Column("price", Float, nullable=False),
    Column("ts", String(40), nullable=False),
)

positions = Table(
    "positions", metadata,
    _pk(),
    Column("setup_id", Integer, ForeignKey("setups.id"), index=True),
    Column("symbol", String(16), nullable=False, index=True),
    Column("side", String(8), nullable=False),
    Column("status", String(16), nullable=False, index=True),  # OPEN / CLOSED
    Column("entry_price", Float, nullable=False),
    Column("stop_price", Float, nullable=False),
    Column("initial_stop", Float),
    Column("initial_risk_per_share", Float, nullable=False),
    Column("qty", Integer, nullable=False),
    Column("remaining_qty", Integer, nullable=False),
    Column("highest_since_entry", Float),
    Column("lowest_since_entry", Float),
    Column("trail", Float),
    Column("partial_taken", Boolean, nullable=False, default=False),
    Column("opened_at", String(40), nullable=False),
    Column("closed_at", String(40)),
    Column("strategy_version", String(32)),
)

trades = Table(
    "trades", metadata,
    _pk(),
    Column("position_id", Integer, ForeignKey("positions.id"), index=True),
    Column("setup_id", Integer, ForeignKey("setups.id")),
    Column("symbol", String(16), nullable=False, index=True),
    Column("side", String(8), nullable=False),
    Column("qty", Integer, nullable=False),
    Column("entry_price", Float),
    Column("exit_price", Float),
    Column("entry_ts", String(40)),
    Column("exit_ts", String(40)),
    Column("realized_pnl", Float),
    Column("r_multiple", Float),
    Column("exit_reason", String(24)),
    Column("catalyst", String(128)),
    Column("confidence", Float),
    Column("rvol", Float),
    Column("impulse_pct", Float),
    Column("atr", Float),
    Column("entry_latency_ms", Integer),
    Column("strategy_version", String(32), index=True),
)

daily_stats = Table(
    "daily_stats", metadata,
    _pk(),
    Column("date", String(10), nullable=False),
    Column("strategy_version", String(32), nullable=False),
    Column("starting_equity", Float),
    Column("ending_equity", Float),
    Column("realized_pnl", Float),
    Column("trades", Integer),
    Column("wins", Integer),
    Column("losses", Integer),
    Column("kill_switch", Boolean, default=False),
    Index("ix_daily_stats_date_version", "date", "strategy_version", unique=True),
)

system_events = Table(
    "system_events", metadata,
    _pk(),
    Column("ts", String(40), nullable=False, index=True),
    Column("kind", String(32), nullable=False, index=True),  # 'timeline', 'error', 'startup', ...
    Column("symbol", String(16)),
    Column("message", Text, nullable=False),
    Column("data", Text),  # JSON
)

equity_snapshots = Table(
    "equity_snapshots", metadata,
    _pk(),
    Column("ts", String(40), nullable=False, index=True),
    Column("equity", Float, nullable=False),
    Column("cash", Float),
    Column("buying_power", Float),
    Column("source", String(32)),
)

strategy_versions = Table(
    "strategy_versions", metadata,
    _pk(),
    Column("version", String(32), nullable=False, unique=True),
    Column("params_json", Text, nullable=False),
    Column("created_at", String(40), nullable=False),
)

funnel_events = Table(
    "funnel_events", metadata,
    _pk(),
    Column("article_id", BigInteger, index=True),
    Column("symbol", String(16), index=True),
    Column("stage", String(32), nullable=False, index=True),
    Column("passed", Boolean, nullable=False),
    Column("reason", String(64)),
    Column("strategy_version", String(32)),
    Column("ts", String(40), nullable=False),
)

shadow_signals = Table(
    "shadow_signals", metadata,
    _pk(),
    Column("setup_id", Integer, ForeignKey("setups.id")),
    Column("article_id", BigInteger),
    Column("symbol", String(16), nullable=False, index=True),
    Column("side", String(8), nullable=False),
    Column("shadow_reason", String(64), nullable=False),  # NEUTRAL_NEWS, BEARISH_NEWS, RVOL_1_5, SECOND_PULLBACK, SHORT
    Column("signal_ts", String(40), nullable=False),
    Column("entry_price", Float),
    Column("stop_price", Float),
    Column("rvol", Float),
    Column("impulse_pct", Float),
    Column("atr", Float),
    Column("hypothetical_exit_price", Float),
    Column("hypothetical_exit_ts", String(40)),
    Column("hypothetical_r", Float),
    Column("status", String(16), nullable=False, default="OPEN"),
    Column("strategy_version", String(32)),
)

TABLES = {t.name: t for t in metadata.sorted_tables}
