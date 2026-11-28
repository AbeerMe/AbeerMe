import asyncio
import json
import random
from datetime import UTC, datetime, timedelta

import pytest

from newswave.clock import FakeClock
from newswave.config import Settings
from newswave.db.repo import Repository, make_engine
from newswave.domain import NewsEvent, RejectReason
from newswave.news.dedup import NewsDeduplicator, jaccard, headline_tokens
from newswave.news.freshness import is_fresh, record_freshness
from newswave.news.stream import NewsStream, parse_ts
from newswave.streams.ws import ResilientWebSocket

T0 = datetime(2026, 1, 5, 14, 3, tzinfo=UTC)
KEY, SECRET = "AKTESTKEY123", "sEcReTvAlUe456"
SUBACK = json.dumps([{"T": "subscription", "trades": ["A"]}])
AUTHED = json.dumps([{"T": "success", "msg": "authenticated"}])
CONNECTED = json.dumps([{"T": "success", "msg": "connected"}])


class ConnClosed(Exception):
    pass


class FakeConn:
    """Scripted fake websocket: `script` frames are delivered; None => server closes."""

    def __init__(self, script=(), hang=True):
        self.sent: list = []
        self.closed = False
        self.q: asyncio.Queue = asyncio.Queue()
        for f in script:
            self.q.put_nowait(f)
        self.hang = hang

    async def send(self, data):
        if self.closed:
            raise ConnClosed()
        self.sent.append(json.loads(data))

    async def recv(self):
        item = await self.q.get()
        if item is None or self.closed:
            raise ConnClosed()
        return item

    def push(self, frame):
        self.q.put_nowait(frame)

    async def close(self):
        self.closed = True
        self.q.put_nowait(None)


class Connector:
    def __init__(self, *conns):
        self.conns = list(conns)
        self.used: list[FakeConn] = []
        self.urls = []

    async def __call__(self, url):
        self.urls.append(url)
        if not self.conns:
            raise ConnectionRefusedError("no more")
        c = self.conns.pop(0)
        self.used.append(c)
        return c


def make_ws(connector, on_message, sleeps=None, **kw):
    sleeps = sleeps if sleeps is not None else []

    async def fake_sleep(d):
        sleeps.append(d)
        await asyncio.sleep(0)

    state = {"subs": ["A"]}
    ws = ResilientWebSocket(
        "wss://x/test", lambda: {"action": "auth", "key": KEY, "secret": SECRET},
        lambda: {"action": "subscribe", "trades": list(state["subs"])}, on_message,
        connect=connector, sleep=fake_sleep, jitter=0, **kw)
    ws.state = state
    return ws


async def wait_for(pred, timeout=2.0):
    end = asyncio.get_running_loop().time() + timeout
    while not pred():
        assert asyncio.get_running_loop().time() < end, "timeout waiting for condition"
        await asyncio.sleep(0.005)


# ---------- ResilientWebSocket ----------
async def test_auth_then_subscribe_then_dispatch():
    got = []

    async def on_msg(m):
        got.append(m)

    c = FakeConn([CONNECTED, AUTHED, json.dumps([{"T": "subscription", "trades": ["A"]},
                                                  {"T": "t", "S": "A", "p": 1.0}])])
    ws = make_ws(Connector(c), on_msg)
    ws.start()
    await wait_for(lambda: got)
    assert c.sent[0] == {"action": "auth", "key": KEY, "secret": SECRET}
    assert c.sent[1] == {"action": "subscribe", "trades": ["A"]}
    assert got == [{"T": "t", "S": "A", "p": 1.0}]  # control messages not forwarded
    assert ws.is_ready
    await ws.stop()
    assert c.closed and not ws.is_ready


async def test_reconnect_backoff_resubscribe_from_current_state():
    async def on_msg(m):
        pass

    c1 = FakeConn([AUTHED, SUBACK, None])
    c2 = FakeConn([AUTHED, SUBACK, None])
    c3 = FakeConn([AUTHED, SUBACK])
    sleeps: list[float] = []
    ws = make_ws(Connector(c1, c2, c3), on_msg, sleeps)
    ws.state["subs"] = ["A"]
    ws.start()
    await wait_for(lambda: len(c3.sent) == 2)
    assert ws.connect_count == 3
    # subscription ack each time resets backoff -> 1s each
    assert sleeps[:2] == [1.0, 1.0]
    for c in (c1, c2, c3):
        assert [m["action"] for m in c.sent] == ["auth", "subscribe"]
    await ws.stop()


async def test_subscribe_message_regenerated_on_reconnect():
    async def on_msg(m):
        pass

    c1 = FakeConn([AUTHED])
    c2 = FakeConn([AUTHED])
    ws = make_ws(Connector(c1, c2), on_msg)
    ws.start()
    await wait_for(lambda: len(c1.sent) == 2)
    ws.state["subs"] = ["A", "B"]  # changed while live
    assert await ws.send({"action": "subscribe", "trades": ["B"]})
    assert c1.sent[-1] == {"action": "subscribe", "trades": ["B"]}
    c1.push(None)  # drop
    await wait_for(lambda: len(c2.sent) == 2)
    assert c2.sent[1] == {"action": "subscribe", "trades": ["A", "B"]}
    await ws.stop()


async def test_send_without_connection_returns_false():
    async def on_msg(m):
        pass

    ws = make_ws(Connector(), on_msg)
    assert await ws.send({"action": "x"}) is False


async def test_backoff_grows_exponentially_and_caps():
    async def on_msg(m):
        pass

    ws = make_ws(Connector(), on_msg)  # every connect fails
    assert [ws.backoff_delay(i) for i in range(8)] == [1, 2, 4, 8, 16, 32, 60, 60]
    sleeps: list[float] = []
    ws = make_ws(Connector(), on_msg, sleeps)
    ws.start()
    await wait_for(lambda: len(sleeps) >= 8)
    assert sleeps[:8] == [1, 2, 4, 8, 16, 32, 60, 60]
    await ws.stop()


def test_backoff_jitter_bounded():
    async def on_msg(m):
        pass

    ws = ResilientWebSocket("u", lambda: {}, lambda: {}, on_msg, jitter=0.25,
                            rng=random.Random(1))
    for i in range(10):
        base = min(60, 2 ** i)
        d = ws.backoff_delay(i)
        assert 0.75 * base <= d <= min(60, 1.25 * base)


async def test_auth_then_subscribe_error_keeps_growing_backoff():
    async def on_msg(m):
        pass

    err = json.dumps([{"T": "error", "code": 406, "msg": "connection limit exceeded"}])
    cs = [FakeConn([AUTHED, err]) for _ in range(3)] + [FakeConn([AUTHED, SUBACK])]
    sleeps: list[float] = []
    ws = make_ws(Connector(*cs), on_msg, sleeps)
    ws.start()
    await wait_for(lambda: ws.connect_count == 4)
    assert sleeps[:3] == [1, 2, 4]
    await ws.stop()


async def test_backoff_reset_after_healthy_period():
    async def on_msg(m):
        pass

    fail = FakeConn([AUTHED, json.dumps([{"T": "error", "code": 500, "msg": "x"}])])
    healthy = FakeConn([AUTHED, json.dumps([{"T": "t"}]), None])  # no sub ack, but data flows
    last = FakeConn([AUTHED])
    sleeps: list[float] = []
    ws = make_ws(Connector(fail, healthy, last), on_msg, sleeps, healthy_seconds=0.0)
    ws.start()
    await wait_for(lambda: ws.connect_count == 3)
    assert sleeps[:2] == [1, 1]  # healthy connection reset the counter
    await ws.stop()


async def test_error_406_backs_off_and_does_not_reset():
    async def on_msg(m):
        pass

    err = json.dumps([{"T": "error", "code": 406, "msg": "connection limit exceeded"}])
    cs = [FakeConn([err]) for _ in range(3)] + [FakeConn([AUTHED])]
    sleeps: list[float] = []
    ws = make_ws(Connector(*cs), on_msg, sleeps)
    ws.start()
    await wait_for(lambda: len(cs[3].sent) == 2)
    assert sleeps[:3] == [1, 2, 4]
    assert all(len(c.sent) == 1 for c in cs[:3])  # never subscribed
    await ws.stop()


async def test_stale_watchdog_reconnects():
    async def on_msg(m):
        pass

    c1 = FakeConn([AUTHED])  # then silence
    c2 = FakeConn([AUTHED])
    ws = make_ws(Connector(c1, c2), on_msg, stale_timeout=0.05)
    ws.start()
    await wait_for(lambda: len(c2.sent) == 2)
    assert c1.closed
    await ws.stop()


async def test_auth_timeout_reconnects():
    async def on_msg(m):
        pass

    c1 = FakeConn([CONNECTED])  # never authenticates
    c2 = FakeConn([AUTHED])
    ws = make_ws(Connector(c1, c2), on_msg, auth_timeout=0.05, stale_timeout=None)
    ws.start()
    await wait_for(lambda: len(c2.sent) == 2)
    await ws.stop()


async def test_bad_frames_and_handler_errors_do_not_crash():
    got = []

    async def on_msg(m):
        if m.get("boom"):
            raise RuntimeError("handler bug")
        got.append(m)

    c = FakeConn([AUTHED, "not json{", json.dumps([1, "x", {"boom": 1}, {"T": "ok"}])])
    ws = make_ws(Connector(c), on_msg)
    ws.start()
    await wait_for(lambda: got)
    assert got == [{"T": "ok"}] and ws.connect_count == 1
    await ws.stop()


async def test_secrets_not_logged(capsys):
    async def on_msg(m):
        pass

    c = FakeConn([AUTHED, json.dumps([{"T": "error", "code": 402, "msg": "auth failed"}])])
    ws = make_ws(Connector(c, FakeConn([AUTHED])), on_msg)
    ws.start()
    await wait_for(lambda: ws.connect_count == 2)
    await ws.stop()
    out = capsys.readouterr().out
    assert "auth failed" in out and KEY not in out and SECRET not in out


async def test_stop_interrupts_backoff_sleep():
    async def on_msg(m):
        pass

    ws = ResilientWebSocket("u", lambda: {}, lambda: {}, on_msg, connect=Connector(),
                            backoff_base=30, jitter=0)
    ws.start()
    await asyncio.sleep(0.05)
    await asyncio.wait_for(ws.stop(), 2)


# ---------- NewsStream ----------
def raw_news(i=1, **over):
    m = {"T": "n", "id": i, "headline": "NVDA raises guidance", "summary": "s", "content": "c",
         "symbols": ["nvda"], "source": "benzinga", "url": "http://x",
         "created_at": "2026-01-05T14:03:00.123456789Z", "updated_at": "2026-01-05T14:03:01Z"}
    m.update(over)
    return m


async def test_news_stream_auth_subscribe_parse_and_skip_bad():
    clock = FakeClock(T0 + timedelta(seconds=5))
    events: list[NewsEvent] = []

    async def on_news(e):
        events.append(e)

    bad = [{"T": "n", "id": "x"}, raw_news(2, created_at="garbage"), raw_news(3, headline=""),
           raw_news(4, symbols="NVDA")]
    c = FakeConn([CONNECTED, AUTHED, json.dumps(bad + [raw_news(9)])])
    s = Settings(alpaca_api_key="KEY", alpaca_secret_key="SEC")
    ns = NewsStream(s, on_news, clock, connect=Connector(c), jitter=0)
    ns.start()
    await wait_for(lambda: events)
    assert c.sent[0] == {"action": "auth", "key": "KEY", "secret": "SEC"}
    assert c.sent[1] == {"action": "subscribe", "news": ["*"]}
    assert ns.ws.url == "wss://stream.data.alpaca.markets/v1beta1/news"
    assert len(events) == 1
    e = events[0]
    assert e.article_id == 9 and e.symbols == ("NVDA",) and e.received_at == clock.now()
    assert e.created_at == datetime(2026, 1, 5, 14, 3, 0, 123456, tzinfo=UTC)
    assert e.latency_seconds == pytest.approx(4.876544)
    await ns.stop()


async def test_news_stream_resubscribes_after_disconnect():
    async def on_news(e):
        pass

    c1, c2 = FakeConn([AUTHED, None]), FakeConn([AUTHED])
    sleeps: list[float] = []

    async def fs(d):
        sleeps.append(d)

    ns = NewsStream(Settings(), on_news, FakeClock(), connect=Connector(c1, c2), sleep=fs,
                    jitter=0)
    ns.start()
    await wait_for(lambda: len(c2.sent) == 2)
    assert c2.sent[1] == {"action": "subscribe", "news": ["*"]} and sleeps == [1.0]
    await ns.stop()


def test_parse_ts_variants():
    assert parse_ts("2026-01-05T14:03:00Z") == T0
    assert parse_ts("2026-01-05T09:03:00-05:00") == T0
    with pytest.raises(ValueError):
        parse_ts(None)


# ---------- freshness ----------
def ev(i=1, headline="NVDA raises guidance", latency=3.0, symbols=("NVDA",)):
    return NewsEvent(i, T0 + timedelta(seconds=latency), T0, T0, headline, "", "", symbols,
                     "b", "u")


def test_freshness_threshold_edge():
    assert is_fresh(ev(latency=120), 120)
    assert not is_fresh(ev(latency=121), 120)
    assert is_fresh(ev(latency=-1), 120)  # clock skew


def test_record_freshness_funnel(repo):
    r = repo
    assert record_freshness(r, ev(1, latency=10), 120, "v") is True
    assert record_freshness(r, ev(2, latency=300), 120, "v") is False
    rows = r.fetch("funnel_events", order_by="id")
    assert [x["passed"] for x in rows] == [True, False]
    assert rows[1]["reason"] == "NEWS_TOO_OLD" and rows[1]["stage"] == "freshness"


# ---------- dedup ----------
@pytest.fixture
def repo():
    r = Repository(make_engine("sqlite://"), FakeClock(T0))
    r.create_all()
    yield r
    r.engine.dispose()


@pytest.fixture
def dd(repo):
    clock = FakeClock(T0)
    return NewsDeduplicator(repo, clock, 60), repo, clock


def test_layer1_in_memory_and_db(dd):
    d, r, _ = dd
    assert d.check_article(ev(1)) is None
    assert d.check_article(ev(1)) == RejectReason.DUPLICATE_NEWS
    r.insert_news(ev(2))  # persisted earlier (e.g. before restart)
    assert d.check_article(ev(2)) == RejectReason.DUPLICATE_NEWS
    assert d.check_article(ev(3)) is None


def test_layer1_pass_then_layer2_without_catalyst_passes(dd):
    d, _, _ = dd
    e = ev(1)
    assert d.check_article(e) is None
    assert d.check_ticker(e, "NVDA", None) is None
    assert d.check_ticker(e, "NVDA", "") is None
    # headline check still runs with no catalyst label
    assert d.check_ticker(ev(2, "NVDA raises guidance again"), "NVDA", None) \
        == RejectReason.DUPLICATE_NEWS


def test_layer2_state_survives_restart(dd):
    d, r, clock = dd
    first = ev(1, "NVDA raises full-year guidance on AI demand")
    r.insert_news(first)
    assert d.check_ticker(first, "NVDA", "guidance_raise") is None
    d.mark_traded_catalyst("NVDA", "guidance_raise", clock.now())
    clock.advance(timedelta(minutes=10))
    d2 = NewsDeduplicator(r, clock, 60)  # "restart": new instance, same DB
    assert d2.check_ticker(ev(2, "totally unrelated words here"), "NVDA", "Guidance_Raise") \
        == RejectReason.DUPLICATE_NEWS
    d3 = NewsDeduplicator(r, clock, 60)
    similar = ev(3, "NVDA raises full year guidance on AI demand today")
    assert d3.check_ticker(similar, "NVDA", None) == RejectReason.DUPLICATE_NEWS
    assert d3.check_ticker(similar, "AMD", None) is None
    clock.advance(timedelta(minutes=51))  # past cooldown
    d4 = NewsDeduplicator(r, clock, 60)
    assert d4.check_ticker(similar, "NVDA", "guidance_raise") is None


def test_state_pruned(dd):
    d, _, clock = dd
    d.check_ticker(ev(1, "aaa bbb ccc"), "NVDA", "x")
    d.mark_traded_catalyst("NVDA", "x", clock.now())
    clock.advance(timedelta(minutes=61))
    d.check_ticker(ev(2, "ddd eee fff"), "NVDA", None)
    assert d._catalysts == {} and len(d._headlines["NVDA"]) == 1


def test_layer1_lru_eviction_falls_back_to_db(dd):
    d, r, clock = dd
    small = NewsDeduplicator(r, clock, 60, lru_size=2)
    for i in (1, 2, 3):
        r.insert_news(ev(i))
        assert small.check_article(ev(i)) == RejectReason.DUPLICATE_NEWS  # DB has them
    assert len(small._seen) == 2


def test_layer2_catalyst_cooldown_and_expiry(dd):
    d, _, clock = dd
    assert d.check_ticker(ev(1, "Alpha unique words"), "NVDA", "guidance_raise") is None
    d.mark_traded_catalyst("NVDA", "guidance_raise", clock.now())
    other = ev(2, "completely different headline here")
    assert d.check_ticker(other, "NVDA", "Guidance_Raise") == RejectReason.DUPLICATE_NEWS
    assert d.check_ticker(other, "AMD", "guidance_raise") is None  # other symbol
    assert d.check_ticker(other, "NVDA", "buyback") is None  # other catalyst
    clock.advance(timedelta(minutes=59, seconds=59))
    assert d.check_ticker(ev(3, "zzz yyy xxx"), "NVDA", "guidance_raise") == RejectReason.DUPLICATE_NEWS
    clock.advance(1)
    assert d.check_ticker(ev(4, "qqq www eee"), "NVDA", "guidance_raise") is None


def test_layer2_similar_headline_and_expiry(dd):
    d, _, clock = dd
    assert d.check_ticker(ev(1, "NVDA raises full-year guidance on AI demand"), "NVDA", "x") is None
    similar = ev(2, "NVDA raises full year guidance on AI demand: update")
    assert d.check_ticker(similar, "NVDA", "y") == RejectReason.DUPLICATE_NEWS
    assert d.check_ticker(similar, "AMD", "y") is None
    assert d.check_ticker(ev(3, "NVDA announces CEO departure"), "NVDA", "z") is None
    clock.advance(timedelta(minutes=61))
    assert d.check_ticker(ev(4, "NVDA raises full-year guidance on AI demand"), "NVDA", "x") is None


def test_same_event_recheck_not_self_duplicate(dd):
    d, _, _ = dd
    e = ev(1)
    assert d.check_ticker(e, "NVDA", "x") is None
    assert d.check_ticker(e, "NVDA", "x") is None


def test_jaccard():
    assert jaccard(headline_tokens("a b c"), headline_tokens("a b c")) == 1.0
    assert jaccard(headline_tokens("a b c d"), headline_tokens("a b c e")) == pytest.approx(0.6)
    assert jaccard(frozenset(), headline_tokens("a")) == 0.0
