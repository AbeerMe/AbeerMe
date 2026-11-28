from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import anthropic
import httpx
import pytest

from newswave.classifier.client import SCHEMA, NewsClassifier
from newswave.classifier.parser import ClassificationParseError, parse_classification
from newswave.classifier.prompt import SYSTEM_PROMPT, build_user_message
from newswave.domain import Classification, Direction, NewsEvent, RejectReason, Side
from newswave.gating import gate

T = datetime(2026, 1, 5, 14, 30, tzinfo=UTC)


def ev(aid=1, content="<p>Hello   <b>world</b></p>"):
    return NewsEvent(aid, T, T, T, "Acme beats", "Big beat", content, ("ACME",), "benzinga", "u")


def cls(direction=Direction.BULLISH, conf=0.8, material=True):
    return Classification(direction, conf, material, "c", "r", "{}", "m", 1)


# ---- parser
GOOD = '{"direction":"BULLISH","confidence":0.9,"material":true,"catalyst":"earnings","reason":"beat"}'


@pytest.mark.parametrize(
    "text",
    [GOOD, f"```json\n{GOOD}\n```", f"Sure! Here:\n{GOOD}\nDone.", f"```\n{GOOD}\n```"],
)
def test_parse_variants(text):
    r = parse_classification(text)
    assert r["direction"] == "BULLISH" and r["confidence"] == 0.9 and r["material"] is True


def test_parse_clamps_and_unknown_direction():
    r = parse_classification('{"direction":"sideways","confidence":7,"material":true,"catalyst":"x","reason":"y"}')
    assert r["direction"] == "NEUTRAL" and r["confidence"] == 1.0
    r = parse_classification('{"direction":"bearish","confidence":-3,"material":false,"catalyst":"x","reason":"y"}')
    assert r["direction"] == "BEARISH" and r["confidence"] == 0.0


def test_parse_truncates_reason():
    reason = " ".join(f"w{i}" for i in range(30))
    r = parse_classification(json.dumps({"direction": "NEUTRAL", "confidence": 0.1, "material": False,
                                         "catalyst": "x", "reason": reason}))
    assert len(r["reason"].split()) == 12


@pytest.mark.parametrize("text", ["", "no json here", "{broken", "[1,2]"])
def test_parse_invalid(text):
    with pytest.raises(ClassificationParseError):
        parse_classification(text)


# ---- prompt
def test_prompt_verbatim_and_user_message():
    assert SYSTEM_PROMPT.startswith("You classify breaking stock-market news")
    assert SYSTEM_PROMPT.rstrip().endswith("OUTPUT JSON ONLY.")
    m = build_user_message("ACME", "<b>H</b>", "S", "<p>Hello   <b>world</b></p>")
    assert "Ticker: ACME" in m and "Headline: H" in m and "Content: Hello world" in m
    long = build_user_message("A", "h", "s", "x" * 5000, max_content_chars=100)
    assert len(long.split("Content: ")[1]) <= 104


# ---- gating
@pytest.mark.parametrize(
    "d,conf,mat,shorts,expected",
    [
        (Direction.BULLISH, 0.75, True, False, (Side.LONG, None)),
        (Direction.BULLISH, 0.7499, True, False, (None, RejectReason.AI_LOW_CONFIDENCE)),
        (Direction.BULLISH, 0.95, False, False, (None, RejectReason.AI_NOT_MATERIAL)),
        (Direction.NEUTRAL, 0.99, True, True, (None, RejectReason.AI_NEUTRAL)),
        (Direction.BEARISH, 0.9, True, False, (None, RejectReason.AI_BEARISH)),
        (Direction.BEARISH, 0.75, True, True, (Side.SHORT, None)),
        (Direction.BEARISH, 0.6, True, True, (None, RejectReason.AI_LOW_CONFIDENCE)),
        (Direction.BEARISH, 0.9, False, True, (None, RejectReason.AI_NOT_MATERIAL)),
        (Direction.NEUTRAL, 0.9, True, False, (None, RejectReason.AI_NEUTRAL)),
        (Direction.BEARISH, 0.5, True, False, (None, RejectReason.AI_BEARISH)),
    ],
)
def test_gate(d, conf, mat, shorts, expected):
    assert gate(cls(d, conf, mat), shorts, 0.75) == expected


# ---- client
def msg(text=GOOD, stop="end_turn"):
    return SimpleNamespace(stop_reason=stop, content=[SimpleNamespace(type="text", text=text)])


class FakeMessages:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = []

    async def create(self, **kw):
        self.calls.append(kw)
        o = self.outcomes.pop(0)
        if isinstance(o, Exception):
            raise o
        return o


class FakeClient:
    def __init__(self, outcomes):
        self.messages = FakeMessages(outcomes)


def make(outcomes):
    fc = FakeClient(outcomes)
    sleeps = []

    async def sl(s):
        sleeps.append(s)

    return NewsClassifier(lambda: fc, sleep=sl), fc, sleeps


_req = httpx.Request("POST", "https://api.anthropic.com/v1/messages")


def status_err(code):
    resp = httpx.Response(code, request=_req)
    cls_ = {429: anthropic.RateLimitError, 400: anthropic.BadRequestError}.get(code, anthropic.InternalServerError)
    return cls_("err", response=resp, body=None)


async def test_exact_request_shape():
    c, fc, _ = make([msg()])
    r = await c.classify("ACME", ev())
    assert r.direction == Direction.BULLISH and r.confidence == 0.9 and r.raw == GOOD
    assert r.model == "claude-sonnet-5-5"
    (kw,) = fc.messages.calls
    assert set(kw) == {"model", "max_tokens", "system", "messages", "output_config"}
    assert kw["model"] == "claude-sonnet-5-5" and kw["max_tokens"] == 1024
    assert kw["system"] == SYSTEM_PROMPT
    assert kw["messages"][0]["role"] == "user" and "Ticker: ACME" in kw["messages"][0]["content"]
    assert kw["output_config"] == {"effort": "medium", "format": {"type": "json_schema", "schema": SCHEMA}}
    assert SCHEMA["additionalProperties"] is False and len(SCHEMA["required"]) == 5
    assert SCHEMA["properties"]["direction"]["enum"] == ["BULLISH", "NEUTRAL", "BEARISH"]


@pytest.mark.parametrize("stop", ["refusal", "max_tokens"])
async def test_stop_reason_failsafe(stop):
    c, _, _ = make([msg(stop=stop)])
    r = await c.classify("ACME", ev())
    assert r.direction == Direction.NEUTRAL and r.material is False
    assert r.catalyst == "error" and r.error == stop


async def test_parse_failure_failsafe():
    c, _, _ = make([msg(text="garbage")])
    r = await c.classify("ACME", ev())
    assert r.direction == Direction.NEUTRAL and r.catalyst == "error" and r.raw == "garbage"


async def test_retry_then_success():
    c, fc, sleeps = make([status_err(429), status_err(500), msg()])
    r = await c.classify("ACME", ev())
    assert r.direction == Direction.BULLISH and len(fc.messages.calls) == 3 and len(sleeps) == 2


async def test_retry_connection_error_exhausted():
    errs = [anthropic.APIConnectionError(request=_req) for _ in range(3)]
    c, fc, _ = make(errs)
    r = await c.classify("ACME", ev())
    assert r.catalyst == "error" and r.direction == Direction.NEUTRAL and len(fc.messages.calls) == 3


async def test_400_not_retried():
    c, fc, sleeps = make([status_err(400)])
    r = await c.classify("ACME", ev())
    assert r.catalyst == "error" and len(fc.messages.calls) == 1 and not sleeps


def test_gate_error_first():
    c = Classification(Direction.BULLISH, 0.99, True, "error", "x", "", "m", 1, error="parse_error")
    assert gate(c, True, 0.75) == (None, RejectReason.AI_ERROR)
    ok = cls(Direction.BULLISH, 0.99, True)
    assert ok.error is None and gate(ok, False, 0.75)[0] == Side.LONG


async def test_failsafe_sets_error():
    c, _, _ = make([msg(text="garbage")])
    assert (await c.classify("ACME", ev())).error == "parse_error"
    c, _, _ = make([status_err(400)])
    assert (await c.classify("ACME", ev())).error.startswith("api_error:")


async def test_inflight_dedup():
    import asyncio

    gate_ev = asyncio.Event()

    class Slow(FakeMessages):
        async def create(self, **kw):
            self.calls.append(kw)
            await gate_ev.wait()
            return msg()

    fc = FakeClient([])
    fc.messages = Slow([])
    c = NewsClassifier(lambda: fc)
    t1 = asyncio.create_task(c.classify("ACME", ev(1)))
    t2 = asyncio.create_task(c.classify("ACME", ev(1)))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    gate_ev.set()
    a, b = await asyncio.gather(t1, t2)
    assert a is b and len(fc.messages.calls) == 1


async def test_failure_not_cached():
    c, fc, _ = make([status_err(400), msg()])
    assert (await c.classify("ACME", ev())).error
    r = await c.classify("ACME", ev())
    assert r.error is None and len(fc.messages.calls) == 2


async def test_cache_bounded_lru():
    fc = FakeClient([msg() for _ in range(5)])
    c = NewsClassifier(lambda: fc, cache_size=2)
    for i in (1, 2, 3):
        await c.classify("A", ev(i))
    assert len(c._cache) == 2 and (1, "A") not in c._cache
    await c.classify("A", ev(1))
    assert len(fc.messages.calls) == 4


def test_default_factory_kwargs(monkeypatch):
    seen = {}

    class FakeAnth:
        def __init__(self, **kw):
            seen.update(kw)

    monkeypatch.setattr(anthropic, "AsyncAnthropic", FakeAnth)
    NewsClassifier()._get_client()
    assert seen == {"timeout": 20.0, "max_retries": 0}
    seen.clear()
    NewsClassifier(timeout=5.0)._get_client()
    assert seen == {"timeout": 5.0, "max_retries": 0}


def test_system_prompt_matches_spec():
    import re
    from pathlib import Path

    spec = (Path(__file__).resolve().parent.parent / "docs" / "SPEC.md").read_text()
    m = re.search(r"SYSTEM PROMPT \(use verbatim\):\n```\n(.*?)\n```", spec, re.S)
    assert SYSTEM_PROMPT.strip() == m.group(1).strip()


async def test_cache_per_article_and_ticker():
    c, fc, _ = make([msg(), msg()])
    a = await c.classify("ACME", ev(1))
    b = await c.classify("ACME", ev(1))
    assert a is b and len(fc.messages.calls) == 1
    await c.classify("OTHER", ev(1))
    assert len(fc.messages.calls) == 2


async def test_factory_failure_failsafe():
    def boom():
        raise RuntimeError("no key")

    r = await NewsClassifier(boom).classify("ACME", ev())
    assert r.catalyst == "error"
