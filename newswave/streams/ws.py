"""Generic resilient Alpaca websocket client (Spec §4, §31).

Reusable for the news stream, the IEX market-data stream and the trade-update stream.

Lifecycle per connection: connect -> send auth -> wait for the "authenticated" control message ->
send the subscribe message(s) produced by `subscribe_message_factory()` (called afresh on EVERY
(re)connect so it always reflects current state) -> pump data messages to `on_message`.
Any failure (disconnect, stale data, auth/limit error such as 406) closes the socket and reconnects
with exponential backoff (base 1s, factor 2, cap 60s, +-jitter). Callers can push extra messages
(subscribe/unsubscribe) on the live connection with `send()`.

Heartbeats: the default connector enables websockets' protocol-level ping/pong. A stale-data
watchdog (`stale_timeout`) additionally forces a reconnect if nothing at all is received for N
seconds. Secrets are never logged: auth messages are not logged and only control-message
codes/texts are.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import random
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from newswave.logging import get_logger

Message = dict[str, Any]
MessageFactory = Callable[[], "Message | list[Message] | None"]


class Connection(Protocol):
    async def send(self, data: str) -> None: ...
    async def recv(self) -> str | bytes: ...
    async def close(self) -> None: ...


ConnectFactory = Callable[[str], Awaitable[Connection]]


async def default_connect(url: str) -> Connection:  # pragma: no cover - real network
    from websockets.asyncio.client import connect

    return await connect(url, ping_interval=20, ping_timeout=20, max_size=8 * 1024 * 1024)


class StreamError(RuntimeError):
    """Server reported an error control message (auth failure, 406 connection limit, ...)."""

    def __init__(self, code: int | None, msg: str) -> None:
        super().__init__(f"stream error {code}: {msg}")
        self.code = code
        self.msg = msg


class ResilientWebSocket:
    def __init__(
        self,
        url: str,
        auth_message_factory: MessageFactory,
        subscribe_message_factory: MessageFactory,
        on_message: Callable[[Message], Awaitable[None]],
        *,
        connect: ConnectFactory | None = None,
        name: str = "ws",
        backoff_base: float = 1.0,
        backoff_factor: float = 2.0,
        backoff_cap: float = 60.0,
        jitter: float = 0.1,
        stale_timeout: float | None = 90.0,
        auth_timeout: float = 10.0,
        healthy_seconds: float = 30.0,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.url = url
        self._auth_factory = auth_message_factory
        self._subscribe_factory = subscribe_message_factory
        self._on_message = on_message
        self._connect = connect or default_connect
        self.name = name
        self.backoff_base = backoff_base
        self.backoff_factor = backoff_factor
        self.backoff_cap = backoff_cap
        self.jitter = jitter
        self.stale_timeout = stale_timeout
        self.auth_timeout = auth_timeout
        self.healthy_seconds = healthy_seconds
        self._ready_at: float | None = None
        self._sleep = sleep or self._interruptible_sleep
        self._rng = rng or random.Random()
        self._log = get_logger(f"newswave.ws.{name}")
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._conn: Connection | None = None
        self._ready = False
        self.connect_count = 0
        self._attempt = 0  # consecutive failures since the last successful auth

    # ---- public API ----
    @property
    def is_ready(self) -> bool:
        """True once authenticated and subscribed on the current connection."""
        return self._ready and self._conn is not None

    def backoff_delay(self, attempt: int) -> float:
        """Delay before reconnect number `attempt` (0-based): base*factor**attempt, capped, jittered."""
        raw = min(self.backoff_cap, self.backoff_base * self.backoff_factor ** attempt)
        if self.jitter:
            raw *= 1 + self._rng.uniform(-self.jitter, self.jitter)
        return min(self.backoff_cap, max(0.0, raw))

    async def send(self, message: Message | list[Message] | str) -> bool:
        """Send an extra message (e.g. subscribe/unsubscribe) on the live connection.

        Returns False (nothing sent) if there is no authenticated connection; callers should then
        rely on their state being re-sent via the subscribe factory on the next (re)connect.
        """
        conn = self._conn
        if conn is None or not self._ready:
            return False
        try:
            await conn.send(message if isinstance(message, str) else json.dumps(message))
        except Exception as exc:  # noqa: BLE001
            self._log.warning("send_failed", error=repr(exc))
            return False
        return True

    def start(self) -> asyncio.Task[None]:
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self.run(), name=f"ws-{self.name}")
        return self._task

    async def stop(self) -> None:
        self._stop.set()
        await self._close_conn()
        task = self._task
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=5)
            except (TimeoutError, asyncio.CancelledError):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        self._task = None

    async def run(self) -> None:
        """Connect/serve/reconnect loop; returns only after stop()."""
        while not self._stop.is_set():
            try:
                await self._session()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - every failure => reconnect
                if self._stop.is_set():
                    break
                self._log.warning("connection_failed", error=str(exc) or repr(exc))
            finally:
                self._maybe_reset(asyncio.get_running_loop().time())  # long-healthy then dropped
                self._ready = False
                self._ready_at = None
                await self._close_conn()
            if self._stop.is_set():
                break
            delay = self.backoff_delay(self._attempt)
            self._attempt += 1
            self._log.info("reconnecting", delay=round(delay, 3), attempt=self._attempt)
            await self._sleep(delay)

    # ---- internals ----
    async def _interruptible_sleep(self, delay: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=delay)

    async def _close_conn(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            with contextlib.suppress(Exception):
                await conn.close()

    async def _send_factory(self, conn: Connection, factory: MessageFactory) -> None:
        msg = factory()
        if msg is None or msg == []:
            return
        await conn.send(json.dumps(msg))

    async def _recv(self, conn: Connection, timeout: float | None) -> str | bytes:
        if timeout is None:
            return await conn.recv()
        try:
            return await asyncio.wait_for(conn.recv(), timeout=timeout)
        except TimeoutError:
            raise ConnectionError(f"no data received for {timeout}s (stale)") from None

    async def _session(self) -> None:
        conn = await self._connect(self.url)
        self._conn = conn
        self.connect_count += 1
        self._log.info("connected", url=self.url, n=self.connect_count)
        if self._stop.is_set():
            return
        await self._send_factory(conn, self._auth_factory)  # never logged
        authenticated = False
        loop = asyncio.get_running_loop()
        auth_deadline = loop.time() + self.auth_timeout
        while not self._stop.is_set():
            if authenticated:
                timeout = self.stale_timeout
            else:
                timeout = max(0.0, auth_deadline - loop.time())
                if self.stale_timeout is not None:
                    timeout = min(timeout, self.stale_timeout)
            raw = await self._recv(conn, timeout)
            for msg in self._decode(raw):
                kind = msg.get("T")
                if kind == "success":
                    text = msg.get("msg")
                    self._log.info("control", msg=text)
                    if text == "authenticated" and not authenticated:
                        authenticated = True
                        await self._send_factory(conn, self._subscribe_factory)
                        self._ready = True
                        self._ready_at = loop.time()
                elif kind == "error":
                    code, text = msg.get("code"), str(msg.get("msg", ""))
                    self._log.error("stream_error", code=code, msg=text)
                    raise StreamError(code if isinstance(code, int) else None, text)
                elif kind == "subscription":
                    self._attempt = 0  # subscription acked: the connection is really usable
                    self._log.info("subscriptions", **{k: v for k, v in msg.items() if k != "T"})
                else:
                    self._maybe_reset(loop.time())
                    try:
                        await self._on_message(msg)
                    except Exception as exc:  # noqa: BLE001 - handler bugs must not kill the stream
                        self._log.error("on_message_failed", error=repr(exc))

    def _maybe_reset(self, now: float) -> None:
        """Reset backoff once the connection has stayed healthy for `healthy_seconds`."""
        if self._ready_at is not None and now - self._ready_at >= self.healthy_seconds:
            self._attempt = 0

    def _decode(self, raw: str | bytes) -> list[Message]:
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            self._log.warning("bad_frame", size=len(raw))
            return []
        items = data if isinstance(data, list) else [data]
        out: list[Message] = []
        for item in items:
            if isinstance(item, dict):
                out.append(item)
            else:
                self._log.warning("bad_message", kind=type(item).__name__)
        return out
