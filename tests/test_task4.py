from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, time, timedelta
from types import SimpleNamespace

import pytest

from newswave.broker_data import AlpacaAssetProvider, AlpacaHistoricalBars, AssetInfo
from newswave.clock import FakeClock
from newswave.config import Settings, StrategyParams
from newswave.domain import Bar, RejectReason
from newswave.marketdata.history import IexBaseline
from newswave.marketdata.stream import MarketDataStream
from newswave.marketdata.subscriptions import Priority, SubscriptionManager
from newswave.marketdata.universe import UniverseFilter
from newswave.safety import LiveTradingRefused

T = datetime(2026, 1, 5, 14, 30, tzinfo=UTC)
CAT, ARM, POS = Priority.CATALYST, Priority.ARMED_SETUP, Priority.OPEN_POSITION


def at(n):
    return T + timedelta(seconds=n)


# ---------------- subscriptions
def test_reserved_always_subscribed_and_initial_diff():
    m = SubscriptionManager()
    assert m.active() == {"SPY", "QQQ"}
    d = m.take_diff()
    assert d.to_subscribe == ("QQQ", "SPY") and d.to_unsubscribe == ()
    assert not m.take_diff()
    assert m.release("SPY") is False and m.active() == {"SPY", "QQQ"}


def fill(m, n, prio, conf=0.8, prefix="S"):
    for i in range(n):
        assert m.request(f"{prefix}{i}", prio, conf, at(i)).accepted


def test_basic_request_release_frees_slot():
    m = SubscriptionManager()
    fill(m, 28, POS)
    assert len(m.active()) == 30
    assert not m.request("NEW", POS, 0.9, at(100)).accepted
    assert m.release("S3")
    r = m.request("NEW", CAT, 0.9, at(101))
    assert r.accepted and r.evicted is None and "NEW" in m.active()


def test_full_with_positions_rejects_everything():
    m = SubscriptionManager()
    fill(m, 28, POS)
    for p in (CAT, ARM, POS):
        assert not m.request("X", p, 1.0, at(200)).accepted
    assert "X" not in m.active()


def test_armed_evicts_catalyst_lowest_confidence_then_lru():
    m = SubscriptionManager()
    fill(m, 10, POS, prefix="P")
    fill(m, 8, ARM, prefix="A")
    m.request("C_HI", CAT, 0.95, at(1))
    m.request("C_LO_NEW", CAT, 0.76, at(50))
    m.request("C_LO_OLD", CAT, 0.76, at(2))
    for i in range(7):
        m.request(f"C{i}", CAT, 0.9, at(10 + i))
    assert len(m.active()) == 30
    r = m.request("ARMED", ARM, 0.8, at(100))
    assert r.accepted and r.evicted == "C_LO_OLD"  # lowest conf, then least recently used
    r = m.request("ARMED2", ARM, 0.8, at(101))
    assert r.evicted == "C_LO_NEW"


def test_never_evicts_equal_or_higher_priority_or_reserved():
    m = SubscriptionManager()
    fill(m, 20, POS, prefix="P")
    fill(m, 8, ARM, prefix="A")
    r = m.request("C", CAT, 0.99, at(5))  # catalyst cannot evict armed
    assert not r.accepted
    r = m.request("A_new", ARM, 0.99, at(6))  # armed cannot evict armed
    assert not r.accepted
    r = m.request("P_new", POS, 0.5, at(7))  # position evicts an armed setup, never positions/reserved
    assert r.accepted and r.evicted is not None and r.evicted.startswith("A")
    assert {"SPY", "QQQ"} <= m.active()


def test_catalyst_only_pool_full_rejects_catalyst_and_position_evicts_it():
    m = SubscriptionManager()
    fill(m, 28, CAT)
    assert not m.request("C_new", CAT, 1.0, at(99)).accepted
    r = m.request("POS", POS, 1.0, at(100))
    assert r.accepted and r.evicted == "S0"  # equal confidence -> least recently used


def test_promote_protects_symbol():
    m = SubscriptionManager()
    fill(m, 28, CAT)
    assert m.promote("S0", POS) and m.priority_of("S0") == POS
    r = m.request("ARM", ARM, 0.5, at(100))
    assert r.evicted == "S1"  # S0 was promoted (and touched) so it survives
    assert not m.promote("NOPE", POS)
    m.promote("S0", CAT)  # never lowers
    assert m.priority_of("S0") == POS


def test_rerequest_existing_upgrades_and_diff_cancels():
    m = SubscriptionManager()
    m.take_diff()
    m.request("AAPL", CAT, 0.8, at(0))
    assert m.request("AAPL", ARM, 0.9, at(1)).accepted and m.priority_of("AAPL") == ARM
    m.release("AAPL")
    assert not m.take_diff()  # subscribed + released before diff taken
    m.request("TSLA", CAT, 0.8, at(2))
    d = m.take_diff()
    assert d.to_subscribe == ("TSLA",)
    m.release("TSLA")
    assert m.take_diff().to_unsubscribe == ("TSLA",)


def test_eviction_diff():
    m = SubscriptionManager()
    fill(m, 28, CAT)
    m.take_diff()
    r = m.request("POS", POS, 1.0, at(100))
    d = m.take_diff()
    assert d.to_subscribe == ("POS",) and d.to_unsubscribe == (r.evicted,)


def test_demote_and_small_max():
    m = SubscriptionManager(max_total=3, reserved=("SPY", "QQQ"))
    assert m.request("A", POS, 1, at(0)).accepted
    assert not m.request("B", ARM, 1, at(1)).accepted
    m.demote("A", CAT)
    assert m.request("B", ARM, 1, at(2)).evicted == "A"
    with pytest.raises(ValueError):
        SubscriptionManager(max_total=1)


# ---------------- stream
class FakeConn:
    def __init__(self, frames=()):
        self.sent, self.q, self.closed = [], asyncio.Queue(), False
        for f in frames:
            self.q.put_nowait(f)

    async def send(self, data):
        self.sent.append(json.loads(data))

    async def recv(self):
        item = await self.q.get()
        if item is None:
            raise ConnectionError("closed")
        return item

    async def close(self):
        self.closed = True
        self.q.put_nowait(None)


class Connector:
    def __init__(self, *conns):
        self.conns, self.urls = list(conns), []

    async def __call__(self, url):
        self.urls.append(url)
        if not self.conns:
            await asyncio.sleep(3600)
        return self.conns.pop(0)


AUTHED = json.dumps([{"T": "success", "msg": "authenticated"}])
SETTINGS = Settings(alpaca_api_key="k", alpaca_secret_key="s")


async def wait_for(cond, n=200):
    for _ in range(n):
        if cond():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("timeout")


async def test_stream_parses_all_message_types_and_subscribes():
    frames = [
        AUTHED,
        json.dumps([
            {"T": "t", "S": "aapl", "p": 150.25, "s": 100, "t": "2026-01-05T14:30:00.123456789Z"},
            {"T": "q", "S": "AAPL", "bp": 150.2, "ap": 150.3, "bs": 2, "as": 3, "t": "2026-01-05T14:30:01Z"},
            {"T": "b", "S": "AAPL", "o": 1, "h": 3, "l": 0.5, "c": 2, "v": 1000, "vw": 1.9, "n": 12,
             "t": "2026-01-05T14:30:00Z"},
            {"T": "s", "S": "AAPL", "sc": "H", "sm": "Trading Halt", "rc": "T12", "rm": "News Pending",
             "t": "2026-01-05T14:31:00Z"},
            {"T": "s", "S": "AAPL", "sc": "T", "sm": "Trading", "rc": "", "rm": "", "t": "2026-01-05T14:40:00Z"},
            {"T": "d", "S": "AAPL"},  # ignored
            {"T": "t", "S": "BAD"},  # malformed: dropped without killing the stream
        ]),
    ]
    got = {"t": [], "q": [], "b": [], "s": []}

    def rec(k):
        async def f(x):
            got[k].append(x)
        return f

    conn = FakeConn(frames)
    active = {"SPY", "QQQ"}
    s = MarketDataStream(SETTINGS, lambda: active, on_tick=rec("t"), on_quote=rec("q"), on_bar=rec("b"),
                         on_status=rec("s"), connect=Connector(conn))
    s.start()
    await wait_for(lambda: len(got["s"]) == 2)
    await s.stop()
    assert conn.sent[0]["action"] == "auth"
    sub = conn.sent[1]
    assert sub["action"] == "subscribe" and sub["trades"] == ["QQQ", "SPY"]
    assert sub["quotes"] == sub["bars"] == sub["statuses"] == ["QQQ", "SPY"]
    t = got["t"][0]
    assert (t.symbol, t.price, t.size, t.ts) == ("AAPL", 150.25, 100, datetime(2026, 1, 5, 14, 30, 0, 123456, tzinfo=UTC))
    assert got["q"][0].bid == 150.2 and got["q"][0].ask_size == 3
    b = got["b"][0]
    assert (b.timeframe_minutes, b.open, b.high, b.low, b.close, b.volume, b.vwap, b.trade_count) == (
        1, 1, 3, 0.5, 2, 1000, 1.9, 12)
    assert b.start == datetime(2026, 1, 5, 14, 30, tzinfo=UTC)
    assert got["s"][0].halted and got["s"][0].reason_code == "T12" and not got["s"][1].halted
    assert s.ws.url == "wss://stream.data.alpaca.markets/v2/iex"


async def test_stream_dynamic_diff_and_resubscribe_after_reconnect():
    m = SubscriptionManager()
    c1, c2 = FakeConn([AUTHED]), FakeConn([AUTHED])
    s = MarketDataStream(SETTINGS, m.active, connect=Connector(c1, c2), backoff_base=0.001, jitter=0)
    assert await s.apply_diff(["X"], []) is False  # not connected: nothing sent, no crash
    s.start()
    await wait_for(lambda: s.ws.is_ready)
    m.request("NVDA", CAT, 0.9, at(0))
    m.request("TSLA", CAT, 0.9, at(1))
    d = m.take_diff()
    assert await s.apply_diff(d.to_subscribe, d.to_unsubscribe)
    m.release("TSLA")
    d = m.take_diff()
    assert await s.apply_diff(d.to_subscribe, d.to_unsubscribe)
    unsub = c1.sent[-1]
    assert unsub["action"] == "unsubscribe" and unsub["trades"] == ["TSLA"] and unsub["statuses"] == ["TSLA"]
    assert c1.sent[-2]["action"] == "subscribe" and "NVDA" in c1.sent[-2]["bars"]
    await c1.close()  # drop connection
    await wait_for(lambda: len(c2.sent) >= 2)
    await s.stop()
    assert c2.sent[1]["action"] == "subscribe"
    assert c2.sent[1]["trades"] == ["NVDA", "QQQ", "SPY"]


async def test_stream_no_symbols_sends_no_subscribe():
    c = FakeConn([AUTHED])
    s = MarketDataStream(SETTINGS, lambda: [], connect=Connector(c))
    s.start()
    await wait_for(lambda: s.ws.is_ready)
    await s.stop()
    assert [x["action"] for x in c.sent] == ["auth"]


# ---------------- universe
def asset(sym="AAPL", **kw):
    d = dict(symbol=sym, tradable=True, shortable=True, easy_to_borrow=True, exchange="NASDAQ",
             asset_class="us_equity", status="active")
    d.update(kw)
    return AssetInfo(**d)


class FakeAssets:
    def __init__(self, **assets):
        self.assets, self.calls = assets, 0

    def get_asset(self, symbol):
        self.calls += 1
        return self.assets.get(symbol)


def uf(**assets):
    fa = FakeAssets(**assets)
    clock = FakeClock(T)
    return UniverseFilter(fa, StrategyParams(), clock), fa, clock


def test_universe_ok_and_each_rejection():
    u, _, _ = uf(AAPL=asset(), OTC=asset("OTC", exchange="OTC"), CRY=asset("CRY", asset_class="crypto"),
                 NT=asset("NT", tradable=False), INACT=asset("INACT", status="inactive"),
                 NYS=asset("NYS", exchange="NYSE"))
    assert u.check("AAPL", 100, 50000) is None
    assert u.check("NYS", 100, 50000) is None
    assert u.check("OTC", 100, 50000) == RejectReason.NOT_US_EQUITY
    assert u.check("CRY", 100, 50000) == RejectReason.NOT_US_EQUITY
    assert u.check("NT", 100, 50000) == RejectReason.NOT_TRADABLE
    assert u.check("INACT", 100, 50000) == RejectReason.NOT_TRADABLE
    assert u.check("MISSING", 100, 50000) == RejectReason.NOT_TRADABLE
    assert u.check("AAPL", 100, 50000, halted=True) == RejectReason.HALTED
    assert u.check("AAPL", 2.99, 50000) == RejectReason.PRICE_OUT_OF_RANGE
    assert u.check("AAPL", 500.01, 50000) == RejectReason.PRICE_OUT_OF_RANGE
    assert u.check("AAPL", 3, 50000) is None and u.check("AAPL", 500, 50000) is None
    assert u.check("AAPL", 100, 19999) == RejectReason.ILLIQUID
    assert u.check("AAPL", 100, 20000) is None
    assert u.check("AAPL", 100, None) == RejectReason.NO_MARKET_DATA


def test_universe_asset_cache_per_day():
    u, fa, clock = uf(AAPL=asset())
    for _ in range(3):
        u.check("AAPL", 100, 50000)
        u.check_shortable("AAPL")
    assert fa.calls == 1
    clock.advance(timedelta(days=1))
    u.check("AAPL", 100, 50000)
    assert fa.calls == 2


def test_shortability():
    u, _, _ = uf(OK=asset("OK"), NS=asset("NS", shortable=False), HTB=asset("HTB", easy_to_borrow=False),
                 NT=asset("NT", tradable=False))
    assert u.check_shortable("OK") is None
    for s in ("NS", "HTB", "NT", "MISSING"):
        assert u.check_shortable(s) == RejectReason.SHORT_UNAVAILABLE


# ---------------- baselines
class FakeHist:
    def __init__(self, bars):
        self.bars, self.calls = bars, []

    def get_bars(self, symbol, start, end, timeframe_minutes, feed="iex"):
        self.calls.append((symbol, start, end, timeframe_minutes, feed))
        return self.bars


def bar(day_et_utc_start, vol, sym="AAPL"):
    return Bar(sym, day_et_utc_start, 5, 1, 1, 1, 1, vol, None, None)


def sessions_bars(n_days, slot_vols):
    """Weekday sessions in Jan 2026 (EST = UTC-5); slot 09:30 ET = 14:30 UTC."""
    out, d = [], datetime(2026, 1, 2, tzinfo=UTC)
    count = 0
    while count < n_days:
        d += timedelta(days=1)
        if d.weekday() >= 5:
            continue
        count += 1
        for offset, v in slot_vols(count).items():
            out.append(bar(d.replace(hour=14, minute=30) + timedelta(minutes=offset), v))
    return out


def test_baseline_slot_math_and_iex_only():
    # 8 sessions Jan 5..14; slot 09:30 volume = 100*i, slot 09:35 only in 3 sessions
    bars = sessions_bars(8, lambda i: {0: 100 * i, 5: 50} if i <= 3 else {0: 100 * i})
    h = FakeHist(bars)
    b = IexBaseline(h)
    b.load("aapl", datetime(2026, 1, 15, 15, 0, tzinfo=UTC))
    assert h.calls[0][0] == "AAPL" and h.calls[0][3] == 5 and h.calls[0][4] == "iex"
    assert b.expected_volume("AAPL", time(9, 30)) == sum(100 * i for i in range(1, 9)) / 8
    assert b.expected_volume("AAPL", time(9, 35)) is None  # only 3 samples
    assert b.expected_volume("AAPL", time(9, 40)) is None
    assert b.expected_volume("ZZZ", time(9, 30)) is None
    assert b.avg_daily_volume("AAPL") == (sum(100 * i for i in range(1, 9)) + 150) / 8


def test_baseline_last_20_sessions_excludes_today_and_extended_hours():
    bars = sessions_bars(22, lambda i: {0: i})
    today_bar = bar(datetime(2026, 2, 5, 14, 30, tzinfo=UTC), 99999)  # as_of's own session
    pre = bar(datetime(2026, 1, 6, 13, 0, tzinfo=UTC), 77777)  # 08:00 ET premarket
    last_day = max(b.start for b in bars).date()
    b = IexBaseline(FakeHist(bars + [today_bar, pre]))
    b.load("AAPL", datetime(2026, 2, 5, 15, 0, tzinfo=UTC))
    assert last_day < datetime(2026, 2, 5).date()
    # sessions 3..22 -> mean of 6..25 (volumes equal the session index), no today / premarket
    assert b.expected_volume("AAPL", time(9, 30)) == sum(range(3, 23)) / 20
    assert b.expected_volume("AAPL", time(8, 0)) is None


def test_baseline_dst_slot_uses_et_wall_clock():
    # July: EDT (UTC-4): 09:30 ET == 13:30 UTC
    bars = [bar(datetime(2026, 7, d, 13, 30, tzinfo=UTC), 10 * d) for d in (6, 7, 8, 9, 10)]
    b = IexBaseline(FakeHist(bars))
    b.load("AAPL", datetime(2026, 7, 13, 14, 0, tzinfo=UTC))
    assert b.expected_volume("AAPL", time(9, 30)) == 80.0


def test_baseline_rejects_sip_feed():
    class FakeClient:
        def get_stock_bars(self, req):
            raise AssertionError("must not be called")

    h = AlpacaHistoricalBars(Settings(), client=FakeClient())
    with pytest.raises(ValueError):
        h.get_bars("AAPL", T, T, 5, feed="sip")


# ---------------- alpaca impls
def test_alpaca_impls_require_paper_only():
    bad = Settings(trading_mode="LIVE")
    with pytest.raises(LiveTradingRefused):
        AlpacaAssetProvider(bad, client=object())
    with pytest.raises(LiveTradingRefused):
        AlpacaHistoricalBars(bad, client=object())


def test_alpaca_asset_provider_maps_fields():
    class E:  # enum-like
        def __init__(self, v):
            self.value = v

    a = SimpleNamespace(symbol="AAPL", tradable=True, shortable=False, easy_to_borrow=False,
                        exchange=E("NASDAQ"), asset_class=E("us_equity"), status=E("active"))
    client = SimpleNamespace(get_asset=lambda s: a)
    info = AlpacaAssetProvider(Settings(), client=client).get_asset("aapl")
    assert info == AssetInfo("AAPL", True, False, False, "NASDAQ", "us_equity", "active")


def test_alpaca_asset_provider_404_is_none():
    from alpaca.common.exceptions import APIError

    class Resp:
        status_code = 404
        text = '{"code":40410000,"message":"asset not found"}'

    def boom(s):
        raise APIError('{"code":40410000,"message":"asset not found"}', SimpleNamespace(status_code=404, response=Resp()))

    p = AlpacaAssetProvider(Settings(), client=SimpleNamespace(get_asset=boom))
    assert p.get_asset("ZZZZ") is None


def test_alpaca_historical_bars_uses_iex_and_converts():
    seen = {}

    class FakeClient:
        def get_stock_bars(self, req):
            seen["req"] = req
            ab = SimpleNamespace(timestamp=T, open=1.0, high=2.0, low=0.5, close=1.5, volume=10.0, vwap=1.2,
                                 trade_count=3.0)
            return SimpleNamespace(data={"AAPL": [ab]})

    out = AlpacaHistoricalBars(Settings(), client=FakeClient()).get_bars("aapl", T, T + timedelta(days=1), 5)
    assert seen["req"].feed.value == "iex" and seen["req"].timeframe.amount == 5
    assert out == [Bar("AAPL", T, 5, 1.0, 2.0, 0.5, 1.5, 10, 1.2, 3)]
