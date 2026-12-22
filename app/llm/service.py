"""Connections (encrypted keys), client resolution, and usage/cost accounting."""

import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple

from sqlalchemy import func

from app.database.models import LlmConnection, LlmUsage, SessionLocal
from app.llm.base import LlmClient, TokenUsage
from app.llm.crypto import decrypt, encrypt, mask
from app.llm.providers import PROVIDERS

# Legacy env configuration, used when no connection exists in the database
ENV_BASE_URL = os.getenv("LLM_BASE_URL") or None
ENV_API_KEY = os.getenv("LLM_API_KEY") or None
ENV_MODEL = os.getenv("LLM_MODEL") or None
ENV_CONNECTION_ID = 0  # pseudo id for the env connection


class LlmNotConfigured(RuntimeError):
    pass


@dataclass
class ResolvedConnection:
    connection_id: Optional[int]
    provider: str
    base_url: Optional[str]
    api_key: Optional[str]
    model: str
    prices: Dict[str, dict] = field(default_factory=dict)


# ---------------------------------------------------------------- connections


def connection_to_dict(conn: LlmConnection) -> dict:
    return {
        "id": conn.id,
        "name": conn.name,
        "provider": conn.provider,
        "base_url": conn.base_url,
        "has_api_key": bool(conn.api_key_encrypted),
        "api_key_hint": conn.api_key_hint,
        "default_model": conn.default_model,
        "prices": conn.prices or {},
        "is_default": bool(conn.is_default),
        "updated_at": conn.updated_at.isoformat() if conn.updated_at else None,
    }


def apply_connection_fields(conn: LlmConnection, data: dict) -> None:
    """Update from API payload. api_key: None = keep, "" = clear, value = replace."""
    for key in ("name", "provider", "base_url", "default_model", "prices", "is_default"):
        if key in data:
            setattr(conn, key, data[key])
    if data.get("api_key") is not None:
        if data["api_key"] == "":
            conn.api_key_encrypted, conn.api_key_hint = None, None
        else:
            conn.api_key_encrypted = encrypt(data["api_key"])
            conn.api_key_hint = mask(data["api_key"])


def ensure_single_default(db, keep_id: int) -> None:
    db.query(LlmConnection).filter(LlmConnection.id != keep_id).update({"is_default": False})


def env_connection() -> Optional[ResolvedConnection]:
    if not ENV_MODEL:
        return None
    return ResolvedConnection(
        connection_id=None, provider="custom" if ENV_BASE_URL else "openai",
        base_url=ENV_BASE_URL, api_key=ENV_API_KEY, model=ENV_MODEL,
    )


def resolve_connection(connection_id: Optional[int], model: Optional[str]) -> ResolvedConnection:
    with SessionLocal() as db:
        if connection_id:
            conn = db.get(LlmConnection, connection_id)
            if not conn:
                raise LlmNotConfigured(f"LLM connection {connection_id} not found")
        else:
            conn = (
                db.query(LlmConnection).filter(LlmConnection.is_default.is_(True)).first()
                or db.query(LlmConnection).order_by(LlmConnection.id).first()
            )
        if conn is None:
            env = env_connection()
            if env is None:
                raise LlmNotConfigured("No LLM connection configured (Cài đặt → Kết nối LLM)")
            if model:
                env.model = model
            return env
        chosen = model or conn.default_model
        if not chosen:
            raise LlmNotConfigured(f"Connection '{conn.name}' has no default model; pick one on the node")
        return ResolvedConnection(
            connection_id=conn.id,
            provider=conn.provider,
            base_url=conn.base_url or PROVIDERS[conn.provider].default_base_url,
            api_key=decrypt(conn.api_key_encrypted) if conn.api_key_encrypted else None,
            model=chosen,
            prices=conn.prices or {},
        )


def build_client(resolved: ResolvedConnection) -> LlmClient:
    info = PROVIDERS.get(resolved.provider)
    if info is None:
        raise LlmNotConfigured(f"Unknown provider {resolved.provider!r}")
    if info.adapter == "anthropic":
        from app.llm.anthropic_client import AnthropicClient

        return AnthropicClient(resolved.api_key, resolved.base_url, resolved.model)
    from app.llm.openai_compatible import OpenAICompatibleClient

    return OpenAICompatibleClient(
        resolved.provider, resolved.api_key, resolved.base_url or info.default_base_url,
        resolved.model, json_mode=info.json_mode,
    )


def llm_available() -> bool:
    with SessionLocal() as db:
        if db.query(LlmConnection.id).first():
            return True
    return env_connection() is not None


# ---------------------------------------------------------------------- usage


def compute_cost(prices: Dict[str, dict], model: str, usage: TokenUsage) -> Optional[float]:
    """USD cost from per-million-token prices configured on the connection."""
    price = prices.get(model)
    if not price:
        return None
    per = 1_000_000
    input_price = float(price.get("input_per_mtok") or 0)
    cost = (
        usage.input_tokens * input_price
        + usage.output_tokens * float(price.get("output_per_mtok") or 0)
        + usage.cache_read_tokens * float(price.get("cache_read_per_mtok", input_price) or 0)
        + usage.cache_write_tokens * float(price.get("cache_write_per_mtok", input_price) or 0)
    ) / per
    return round(cost, 6)


@dataclass
class UsageEntry:
    connection_id: Optional[int]
    provider: str
    model: str
    prices: Dict[str, dict]
    calls: int = 0
    errors: int = 0
    usage: TokenUsage = field(default_factory=TokenUsage)

    @property
    def cost_usd(self) -> Optional[float]:
        return compute_cost(self.prices, self.model, self.usage)

    def as_dict(self) -> dict:
        return {
            "connection_id": self.connection_id,
            "provider": self.provider,
            "model": self.model,
            "calls": self.calls,
            "errors": self.errors,
            "input_tokens": self.usage.input_tokens,
            "output_tokens": self.usage.output_tokens,
            "cache_read_tokens": self.usage.cache_read_tokens,
            "cache_write_tokens": self.usage.cache_write_tokens,
            "cost_usd": self.cost_usd,
        }


class UsageTracker:
    """Aggregates calls per (connection, model) during one engine run."""

    def __init__(self):
        self.entries: Dict[Tuple[Optional[int], str], UsageEntry] = {}

    def _entry(self, resolved: ResolvedConnection, model: str) -> UsageEntry:
        key = (resolved.connection_id, model)
        if key not in self.entries:
            self.entries[key] = UsageEntry(
                resolved.connection_id, resolved.provider, model, resolved.prices
            )
        return self.entries[key]

    def record(self, resolved: ResolvedConnection, model: str, usage: TokenUsage) -> None:
        entry = self._entry(resolved, model)
        entry.calls += 1
        entry.usage.add(usage)

    def record_error(self, resolved: ResolvedConnection) -> None:
        self._entry(resolved, resolved.model).errors += 1

    def summary(self) -> List[dict]:
        return [e.as_dict() for e in self.entries.values()]


def save_usage(kind: str, entries: List[dict], flow_id: Optional[int] = None,
               execution_id: Optional[str] = None) -> None:
    if not entries:
        return
    with SessionLocal() as db:
        for e in entries:
            db.add(LlmUsage(
                kind=kind, flow_id=flow_id, execution_id=execution_id,
                connection_id=e["connection_id"], provider=e["provider"], model=e["model"],
                calls=e["calls"], errors=e["errors"], input_tokens=e["input_tokens"],
                output_tokens=e["output_tokens"], cache_read_tokens=e["cache_read_tokens"],
                cache_write_tokens=e["cache_write_tokens"], cost_usd=e["cost_usd"],
            ))
        db.commit()


def usage_report(days: int = 30, flow_id: Optional[int] = None,
                 execution_id: Optional[str] = None) -> dict:
    since = datetime.utcnow() - timedelta(days=days)
    with SessionLocal() as db:
        q = db.query(LlmUsage).filter(LlmUsage.created_at >= since)
        if flow_id is not None:
            q = q.filter(LlmUsage.flow_id == flow_id)
        if execution_id:
            q = q.filter(LlmUsage.execution_id == execution_id)
        sub = q.subquery()
        cols = (
            func.sum(sub.c.calls), func.sum(sub.c.input_tokens), func.sum(sub.c.output_tokens),
            func.sum(sub.c.cost_usd), func.count(sub.c.cost_usd), func.count(),
        )

        def _row(r) -> dict:
            return {
                "calls": int(r[0] or 0), "input_tokens": int(r[1] or 0),
                "output_tokens": int(r[2] or 0), "cost_usd": round(float(r[3] or 0), 6),
                # rows without a configured price are excluded from cost_usd
                "unpriced_rows": int(r[5] or 0) - int(r[4] or 0),
            }

        totals = _row(db.query(*cols).one())
        by_model = [
            {"provider": r[0], "model": r[1], **_row(r[2:])}
            for r in db.query(sub.c.provider, sub.c.model, *cols)
            .group_by(sub.c.provider, sub.c.model).all()
        ]
        day = func.date(sub.c.created_at)
        by_day = [
            {"day": str(r[0]), **_row(r[1:])}
            for r in db.query(day, *cols).group_by(day).order_by(day).all()
        ]
    return {"days": days, "totals": totals, "by_model": by_model, "by_day": by_day}
