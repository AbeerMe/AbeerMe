"""Repository: thin, portable persistence layer over SQLAlchemy Core.

Values passed to insert/update are coerced: datetime -> UTC ISO string, dict/list/tuple -> JSON text,
Enum -> str value. Generic `fetch` returns list[dict].
"""
from __future__ import annotations

import json
from datetime import UTC, datetime
from enum import Enum
from typing import Any

from sqlalchemy import Engine, create_engine, insert, select, update
from sqlalchemy.engine import RowMapping
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import StaticPool

from newswave.clock import Clock, SystemClock
from newswave.config import StrategyParams
from newswave.db.schema import TABLES, metadata
from newswave.domain import Classification, NewsEvent


class StrategyVersionConflict(RuntimeError):
    """Same strategy version string registered with different parameters (Spec §28)."""


def iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("naive datetime not allowed; use tz-aware UTC")
    return dt.astimezone(UTC).isoformat()


def make_engine(url: str) -> Engine:
    """Create an engine; in-memory SQLite uses a single shared connection."""
    if url in ("sqlite://", "sqlite:///:memory:"):
        return create_engine(url, poolclass=StaticPool, connect_args={"check_same_thread": False})
    if url.startswith("sqlite"):
        return create_engine(url, connect_args={"check_same_thread": False})
    return create_engine(url)


def _coerce(value: Any) -> Any:
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, default=_json_default)
    return value


def _json_default(o: Any) -> Any:
    if isinstance(o, datetime):
        return iso(o)
    if isinstance(o, Enum):
        return o.value
    raise TypeError(f"not JSON serializable: {type(o)}")


class Repository:
    def __init__(self, engine: Engine, clock: Clock | None = None) -> None:
        self.engine = engine
        self.clock: Clock = clock or SystemClock()

    def create_all(self) -> None:
        metadata.create_all(self.engine)

    # ---- generic ----
    @staticmethod
    def _table(name: str):
        try:
            return TABLES[name]
        except KeyError:
            raise KeyError(f"unknown table {name!r}") from None

    def insert(self, table: str, **values: Any) -> int | None:
        """Insert a row; returns the autoincrement primary key (None for non-integer PKs)."""
        t = self._table(table)
        with self.engine.begin() as conn:
            res = conn.execute(insert(t).values(**{k: _coerce(v) for k, v in values.items()}))
            pk = res.inserted_primary_key
        return pk[0] if pk and isinstance(pk[0], int) else None

    def update(self, table: str, id: Any, **values: Any) -> int:
        """Update the row whose primary key equals `id`; returns rows affected."""
        t = self._table(table)
        pk_col = list(t.primary_key.columns)[0]
        with self.engine.begin() as conn:
            res = conn.execute(
                update(t).where(pk_col == id).values(**{k: _coerce(v) for k, v in values.items()})
            )
        return res.rowcount

    def fetch(
        self, table: str, *, order_by: str | None = None, desc: bool = False,
        limit: int | None = None, **filters: Any,
    ) -> list[dict[str, Any]]:
        """Select rows with equality filters (value None -> IS NULL)."""
        t = self._table(table)
        q = select(t)
        for k, v in filters.items():
            col = t.c[k]
            v = _coerce(v)
            q = q.where(col.is_(None) if v is None else col == v)
        if order_by:
            col = t.c[order_by]
            q = q.order_by(col.desc() if desc else col)
        if limit is not None:
            q = q.limit(limit)
        with self.engine.connect() as conn:
            return [_row(r) for r in conn.execute(q).mappings()]

    def fetch_since(
        self, table: str, column: str, since: datetime, **filters: Any,
    ) -> list[dict[str, Any]]:
        """Rows whose ISO-text timestamp `column` is >= since (UTC ISO strings sort correctly)."""
        t = self._table(table)
        q = select(t).where(t.c[column] >= iso(since))
        for k, v in filters.items():
            v = _coerce(v)
            q = q.where(t.c[k].is_(None) if v is None else t.c[k] == v)
        with self.engine.connect() as conn:
            return [_row(r) for r in conn.execute(q).mappings()]

    # ---- focused helpers ----
    def insert_news(self, ev: NewsEvent) -> bool:
        """Persist a news event. Returns False (and writes nothing) if article_id already exists."""
        try:
            self.insert(
                "news_events",
                article_id=ev.article_id, received_at=ev.received_at, created_at=ev.created_at,
                updated_at=ev.updated_at, headline=ev.headline, summary=ev.summary,
                content=ev.content, symbols=list(ev.symbols), source=ev.source, url=ev.url,
                latency_seconds=ev.latency_seconds,
            )
        except IntegrityError:
            if self.fetch("news_events", article_id=ev.article_id, limit=1):
                return False
            raise  # some other constraint failed: do not mask it
        return True

    def insert_classification(
        self, article_id: int, c: Classification, symbol: str | None = None
    ) -> int:
        return self.insert(
            "ai_classifications",
            article_id=article_id, symbol=symbol, direction=c.direction, confidence=c.confidence,
            material=c.material, catalyst=c.catalyst, reason=c.reason, raw=c.raw, model=c.model,
            latency_ms=c.latency_ms, created_at=self.clock.now(),
        )  # type: ignore[return-value]

    def record_funnel(
        self, article_id: int | None, symbol: str | None, stage: str, passed: bool,
        reason: str | None = None, strategy_version: str | None = None,
    ) -> int:
        return self.insert(
            "funnel_events", article_id=article_id, symbol=symbol, stage=stage, passed=passed,
            reason=reason, strategy_version=strategy_version, ts=self.clock.now(),
        )  # type: ignore[return-value]

    def insert_system_event(
        self, kind: str, symbol: str | None, message: str, data: dict | None = None
    ) -> int:
        return self.insert(
            "system_events", ts=self.clock.now(), kind=kind, symbol=symbol, message=message,
            data=data if data else None,
        )  # type: ignore[return-value]

    def insert_equity_snapshot(
        self, ts: datetime, equity: float, cash: float | None = None,
        buying_power: float | None = None, source: str | None = None,
    ) -> int:
        return self.insert(
            "equity_snapshots", ts=ts, equity=equity, cash=cash, buying_power=buying_power,
            source=source,
        )  # type: ignore[return-value]

    def register_strategy_version(self, params: StrategyParams) -> bool:
        """Record (version, params JSON, timestamp). Idempotent for identical params.

        Returns True if newly registered. Raises StrategyVersionConflict if the same version
        string was registered earlier with different params: change params => bump the version.
        """
        existing = self.fetch("strategy_versions", version=params.version)
        new_json = params.to_json()
        if existing:
            if json.loads(existing[0]["params_json"]) != json.loads(new_json):
                raise StrategyVersionConflict(
                    f"strategy version {params.version!r} already registered with different "
                    "parameters; create a new version (e.g. newswave_v1.1)"
                )
            return False
        self.insert(
            "strategy_versions", version=params.version, params_json=new_json,
            created_at=self.clock.now(),
        )
        return True


def _row(r: RowMapping) -> dict[str, Any]:
    return dict(r)
