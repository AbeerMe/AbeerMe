from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import inspect

from newswave.clock import FakeClock, SystemClock
from newswave.config import Settings, StrategyParams
from newswave.db.repo import Repository, StrategyVersionConflict, make_engine
from newswave.db.schema import TABLES
from newswave.domain import Classification, Direction, NewsEvent
from newswave.safety import LiveTradingRefused, assert_paper_only
from newswave.timeline import Timeline

T0 = datetime(2026, 1, 5, 14, 3, tzinfo=UTC)


def news(i=1):
    return NewsEvent(i, T0 + timedelta(seconds=3), T0, T0, "NVDA raises guidance", "s", "c",
                     ("NVDA",), "benzinga", "http://x")


@pytest.fixture
def repo():
    r = Repository(make_engine("sqlite://"), FakeClock(T0))
    r.create_all()
    yield r
    r.engine.dispose()


# ---- safety ----
def test_paper_ok():
    assert_paper_only(Settings.load({}))
    assert_paper_only(Settings.load({"ALPACA_BASE_URL": "https://paper-api.alpaca.markets"}))


@pytest.mark.parametrize("env", [
    {"ALPACA_BASE_URL": "https://api.alpaca.markets"},
    {"ALPACA_BASE_URL": "https://paper-api.alpaca.markets.evil.com"},
    {"ALPACA_BASE_URL": "http://paper-api.alpaca.markets"},
    {"TRADING_MODE": "LIVE"},
    {"TRADING_MODE": ""},
    {"ALPACA_PAPER": "false"},
])
def test_live_refused(env):
    with pytest.raises(LiveTradingRefused):
        assert_paper_only(Settings.load(env))


def test_secrets_redacted():
    s = Settings.load({"ALPACA_API_KEY": "sekret1", "ANTHROPIC_API_KEY": "sekret2", "ALPACA_SECRET_KEY": "sekret3"})
    assert s.alpaca_api_key == "sekret1"
    for text in (repr(s), str(s)):
        assert "sekret" not in text


# ---- params ----
def test_params_defaults_and_env_override():
    p = StrategyParams()
    assert p.version == "newswave_v1.0" and p.RVOL_MIN == 2.0 and p.RESERVED_SYMBOLS == ("SPY", "QQQ")
    q = StrategyParams.from_env({"NW_RVOL_MIN": "3.5", "NW_MAX_CONCURRENT_POSITIONS": "2",
                                 "NW_TIME_STOP_ENABLED": "false", "NW_RESERVED_SYMBOLS": "spy,iwm",
                                 "NW_EOD_FLATTEN_AT": "15:50"})
    assert (q.RVOL_MIN, q.MAX_CONCURRENT_POSITIONS, q.TIME_STOP_ENABLED) == (3.5, 2, False)
    assert q.RESERVED_SYMBOLS == ("SPY", "IWM") and q.EOD_FLATTEN_AT == "15:50"


def test_env_example_covers_all_params():
    import dataclasses
    from pathlib import Path
    text = (Path(__file__).parent.parent / ".env.example").read_text()
    for f in dataclasses.fields(StrategyParams):
        assert f"NW_{f.name.upper()}=" in text
    for k in ("ALPACA_API_KEY=\n", "ALPACA_SECRET_KEY=\n", "ANTHROPIC_API_KEY=\n", "TRADING_MODE=PAPER"):
        assert k in text
    # env example parses back to defaults
    env = dict(l.split("=", 1) for l in text.splitlines() if l and not l.startswith("#"))
    assert StrategyParams.from_env(env) == StrategyParams()


# ---- clock ----
def test_clock():
    assert SystemClock().now().tzinfo is not None
    c = FakeClock(T0)
    assert c.advance(60) == T0 + timedelta(minutes=1)
    with pytest.raises(ValueError):
        FakeClock(datetime(2026, 1, 1))


# ---- db ----
def test_schema_creation(repo):
    names = set(inspect(repo.engine).get_table_names())
    expected = {"news_events", "ai_classifications", "symbols", "market_events", "setups", "orders",
                "fills", "positions", "trades", "daily_stats", "system_events", "equity_snapshots",
                "strategy_versions", "funnel_events", "shadow_signals"}
    assert expected <= names and set(TABLES) == expected


def test_news_dedup_and_classification(repo):
    assert repo.insert_news(news(1)) is True
    assert repo.insert_news(news(1)) is False
    assert repo.insert_news(news(2)) is True
    rows = repo.fetch("news_events", article_id=1)
    assert len(rows) == 1 and rows[0]["latency_seconds"] == 3.0 and rows[0]["symbols"] == '["NVDA"]'
    cid = repo.insert_classification(1, Classification(Direction.BULLISH, 0.9, True, "guidance", "r", "{}", "m", 800), "NVDA")
    assert repo.fetch("ai_classifications", id=cid)[0]["direction"] == "BULLISH"


def test_funnel_events_and_equity_and_generic(repo):
    repo.record_funnel(1, "NVDA", "bullish", False, "AI_NEUTRAL")
    f = repo.fetch("funnel_events")[0]
    assert (f["stage"], f["passed"], f["reason"]) == ("bullish", False, "AI_NEUTRAL")
    repo.insert_equity_snapshot(T0, 6000.0, 6000.0, 12000.0, "test")
    assert repo.fetch("equity_snapshots")[0]["equity"] == 6000.0
    sid = repo.insert("setups", symbol="NVDA", side="LONG", stage="NEWS", created_at=T0, is_shadow=False)
    assert repo.update("setups", sid, stage="WAITING_FOR_VOLUME", rvol=2.5) == 1
    assert repo.fetch("setups", id=sid)[0]["stage"] == "WAITING_FOR_VOLUME"
    repo.insert("orders", client_order_id="a", symbol="X", side="LONG", qty=1, status="new")
    with pytest.raises(Exception):
        repo.insert("orders", client_order_id="a", symbol="X", side="LONG", qty=1, status="new")


def test_strategy_version_conflict(repo):
    p = StrategyParams()
    assert repo.register_strategy_version(p) is True
    assert repo.register_strategy_version(p) is False
    with pytest.raises(StrategyVersionConflict):
        repo.register_strategy_version(StrategyParams(RVOL_MIN=3.0))
    assert repo.register_strategy_version(StrategyParams(RVOL_MIN=3.0, version="newswave_v1.1")) is True
    assert len(repo.fetch("strategy_versions")) == 2


# ---- timeline ----
def test_timeline_persistence(repo):
    clock = FakeClock(T0)
    tl = Timeline(repo, clock)
    tl.log("NVDA", "news received", article_id=1)
    clock.advance(1)
    tl.log("NVDA", "Claude: BULLISH 0.92")
    rows = tl.recent(10)
    assert [r["message"] for r in rows] == ["Claude: BULLISH 0.92", "news received"]
    assert rows[1]["kind"] == "timeline" and rows[1]["symbol"] == "NVDA" and "article_id" in rows[1]["data"]
    assert rows[0]["ts"] == (T0 + timedelta(seconds=1)).isoformat()
    assert len(tl.recent(1)) == 1


# ---- Task 1 review carry-overs ----
def test_insert_news_duplicate_false_other_integrity_error_raises(repo):
    from sqlalchemy.exc import IntegrityError
    assert repo.insert_news(news(7)) is True
    assert repo.insert_news(news(7)) is False
    bad = NewsEvent(8, T0, T0, T0, None, "s", "c", ("X",), "b", "u")  # type: ignore[arg-type]
    with pytest.raises(IntegrityError):
        repo.insert_news(bad)


def test_data_ws_url_host_validated():
    with pytest.raises(LiveTradingRefused):
        assert_paper_only(Settings(data_ws_url="wss://evil.example.com/v2/iex"))


def test_timeline_data_keys_do_not_collide(repo):
    import json
    tl = Timeline(repo, repo.clock)
    tl.log("NVDA", "msg", ts="x", symbol="y", message="z", event="e")
    row = tl.recent(1)[0]
    assert row["message"] == "msg" and row["symbol"] == "NVDA"
    assert json.loads(row["data"]) == {"ts": "x", "symbol": "y", "message": "z", "event": "e"}
