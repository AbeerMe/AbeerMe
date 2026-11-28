"""NewsClassifier: Claude call with structured output, retries, fail-safe NEUTRAL.

This module intentionally has no access to execution/risk/strategy/alpaca (Spec §33).
"""
from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Any

import anthropic

from newswave.classifier.parser import ClassificationParseError, parse_classification
from newswave.classifier.prompt import SYSTEM_PROMPT, build_user_message
from newswave.domain import Classification, Direction, NewsEvent
from newswave.logging import get_logger

log = get_logger("newswave.classifier")

MODEL = "claude-sonnet-5-5"

SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "direction": {"type": "string", "enum": ["BULLISH", "NEUTRAL", "BEARISH"]},
        "confidence": {"type": "number"},
        "material": {"type": "boolean"},
        "catalyst": {"type": "string"},
        "reason": {"type": "string"},
    },
    "required": ["direction", "confidence", "material", "catalyst", "reason"],
    "additionalProperties": False,
}

CACHE_SIZE = 5000
DEFAULT_TIMEOUT_S = 20.0
MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 1.0


def _retryable(exc: Exception) -> bool:
    if isinstance(exc, (anthropic.RateLimitError, anthropic.APIConnectionError)):
        return True
    if isinstance(exc, anthropic.BadRequestError):
        return False
    if isinstance(exc, anthropic.APIStatusError):
        return exc.status_code >= 500
    return False


def default_client_factory(timeout: float = DEFAULT_TIMEOUT_S) -> Callable[[], Any]:
    """Real client: bounded timeout, no SDK-internal retries (outer loop is the only retry layer)."""

    def factory() -> Any:
        return anthropic.AsyncAnthropic(timeout=timeout, max_retries=0)

    return factory


class NewsClassifier:
    def __init__(
        self,
        api_client_factory: Callable[[], Any] | None = None,
        model: str = MODEL,
        effort: str = "medium",
        sleep: Callable[[float], Awaitable[None]] | None = None,
        max_content_chars: int = 2000,
        timeout: float = DEFAULT_TIMEOUT_S,
        cache_size: int = CACHE_SIZE,
    ) -> None:
        self._factory = api_client_factory or default_client_factory(timeout)
        self._client: Any = None
        self.model = model
        self.effort = effort
        self._sleep = sleep or asyncio.sleep
        self._max_content_chars = max_content_chars
        self._cache: OrderedDict[tuple[int, str], Classification] = OrderedDict()
        self._cache_size = cache_size
        self._inflight: dict[tuple[int, str], asyncio.Task[Classification]] = {}

    def _get_client(self) -> Any:
        if self._client is None:
            self._client = self._factory()
        return self._client

    def _failsafe(self, error: str, raw: str, latency_ms: int) -> Classification:
        return Classification(
            direction=Direction.NEUTRAL,
            confidence=0.0,
            material=False,
            catalyst="error",
            reason=error,
            raw=raw,
            model=self.model,
            latency_ms=latency_ms,
            error=error,
        )

    async def classify(self, ticker: str, event: NewsEvent) -> Classification:
        key = (event.article_id, ticker)
        cached = self._cache.get(key)
        if cached is not None:
            self._cache.move_to_end(key)
            return cached
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.ensure_future(self._classify_uncached(ticker, event))
            self._inflight[key] = task
            task.add_done_callback(lambda t, k=key: self._finish(k, t))
        return await asyncio.shield(task)

    def _finish(self, key: tuple[int, str], task: asyncio.Task[Classification]) -> None:
        self._inflight.pop(key, None)
        if task.cancelled() or task.exception() is not None:
            return
        result = task.result()
        if result.error is None:  # cache successes only
            self._cache[key] = result
            while len(self._cache) > self._cache_size:
                self._cache.popitem(last=False)

    async def _classify_uncached(self, ticker: str, event: NewsEvent) -> Classification:
        user_msg = build_user_message(
            ticker, event.headline, event.summary, event.content, self._max_content_chars
        )
        start = time.monotonic()

        def elapsed() -> int:
            return int((time.monotonic() - start) * 1000)

        try:
            client = self._get_client()
        except Exception as exc:  # noqa: BLE001 - fail-safe by design
            log.error("classifier_client_init_failed", error=type(exc).__name__)
            return self._failsafe(f"client_init:{type(exc).__name__}", "", elapsed())

        response = None
        last_exc: Exception | None = None
        for attempt in range(MAX_ATTEMPTS):
            try:
                response = await client.messages.create(
                    model=self.model,
                    max_tokens=1024,
                    system=SYSTEM_PROMPT,
                    messages=[{"role": "user", "content": user_msg}],
                    output_config={
                        "effort": self.effort,
                        "format": {"type": "json_schema", "schema": SCHEMA},
                    },
                )
                break
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if _retryable(exc) and attempt < MAX_ATTEMPTS - 1:
                    await self._sleep(BACKOFF_BASE_S * (2**attempt))
                    continue
                break

        if response is None:
            log.error(
                "classifier_call_failed",
                article_id=event.article_id,
                ticker=ticker,
                error=type(last_exc).__name__,
            )
            return self._failsafe(f"api_error:{type(last_exc).__name__}", "", elapsed())

        stop = getattr(response, "stop_reason", None)
        text = ""
        for block in getattr(response, "content", None) or []:
            if getattr(block, "type", None) == "text":
                text = getattr(block, "text", "") or ""
                break

        if stop in ("refusal", "max_tokens"):
            return self._failsafe(str(stop), text, elapsed())

        try:
            parsed = parse_classification(text)
        except ClassificationParseError as exc:
            return self._failsafe("parse_error", text, elapsed())

        return Classification(
            direction=Direction(parsed["direction"]),
            confidence=parsed["confidence"],
            material=parsed["material"],
            catalyst=parsed["catalyst"],
            reason=parsed["reason"],
            raw=text,
            model=self.model,
            latency_ms=elapsed(),
        )
