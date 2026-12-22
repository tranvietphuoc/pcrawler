"""LLM provider connections (encrypted API keys), model discovery, usage/cost reports."""

import asyncio
from typing import Dict, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, field_validator

from app.database.models import LlmConnection, SessionLocal
from app.llm.providers import PROVIDERS, provider_list
from app.llm.service import (
    ResolvedConnection,
    apply_connection_fields,
    build_client,
    connection_to_dict,
    ensure_single_default,
    resolve_connection,
    usage_report,
)

router = APIRouter()

TEST_TIMEOUT_S = 30


class ModelPrice(BaseModel):
    input_per_mtok: float = Field(0, ge=0)
    output_per_mtok: float = Field(0, ge=0)
    cache_read_per_mtok: Optional[float] = Field(None, ge=0)
    cache_write_per_mtok: Optional[float] = Field(None, ge=0)


class ConnectionBody(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    provider: str
    base_url: Optional[str] = Field(None, pattern=r"^https?://")
    # None = keep the stored key, "" = remove it. Never returned by the API.
    api_key: Optional[str] = Field(None, max_length=500)
    default_model: Optional[str] = Field(None, max_length=200)
    prices: Dict[str, ModelPrice] = Field(default_factory=dict)
    is_default: bool = False

    @field_validator("provider")
    @classmethod
    def _known_provider(cls, v: str) -> str:
        if v not in PROVIDERS:
            raise ValueError(f"unknown provider; one of {sorted(PROVIDERS)}")
        return v

    def as_fields(self) -> dict:
        data = self.model_dump()
        data["prices"] = {m: p.model_dump(exclude_none=True) for m, p in self.prices.items()}
        return data


class TestBody(BaseModel):
    """Test unsaved settings; api_key None falls back to the stored key of connection_id."""

    provider: str
    base_url: Optional[str] = None
    api_key: Optional[str] = None
    connection_id: Optional[int] = None


@router.get("/providers")
def get_providers():
    return provider_list()


@router.get("/connections")
def list_connections():
    with SessionLocal() as db:
        return [connection_to_dict(c) for c in db.query(LlmConnection).order_by(LlmConnection.id)]


def _save(conn: LlmConnection, body: ConnectionBody, db) -> dict:
    apply_connection_fields(conn, body.as_fields())
    if conn.id is None:
        db.add(conn)
    db.flush()
    first = db.query(LlmConnection).count() == 1
    if body.is_default or first:
        conn.is_default = True
        ensure_single_default(db, conn.id)
    db.commit()
    db.refresh(conn)
    return connection_to_dict(conn)


@router.post("/connections")
def create_connection(body: ConnectionBody):
    with SessionLocal() as db:
        return _save(LlmConnection(prices={}), body, db)


@router.put("/connections/{connection_id}")
def update_connection(connection_id: int, body: ConnectionBody):
    with SessionLocal() as db:
        conn = db.get(LlmConnection, connection_id)
        if not conn:
            raise HTTPException(404, "Connection not found")
        return _save(conn, body, db)


@router.delete("/connections/{connection_id}")
def delete_connection(connection_id: int):
    with SessionLocal() as db:
        conn = db.get(LlmConnection, connection_id)
        if not conn:
            raise HTTPException(404, "Connection not found")
        db.delete(conn)
        db.commit()
    return {"ok": True}


async def _list_models(resolved: ResolvedConnection) -> dict:
    try:
        client = build_client(resolved)
        models = await asyncio.wait_for(client.list_models(), timeout=TEST_TIMEOUT_S)
        return {"ok": True, "models": models, "error": None}
    except Exception as e:  # report provider/auth/network errors to the UI
        return {"ok": False, "models": [], "error": f"{type(e).__name__}: {e}"[:500]}


@router.post("/test")
async def test_connection(body: TestBody):
    """Check credentials by listing models (works before the connection is saved)."""
    if body.provider not in PROVIDERS:
        raise HTTPException(422, "unknown provider")
    api_key = body.api_key
    if api_key is None and body.connection_id:
        stored = await asyncio.to_thread(resolve_connection, body.connection_id, "probe")
        api_key = stored.api_key
    resolved = ResolvedConnection(
        connection_id=body.connection_id, provider=body.provider,
        base_url=body.base_url or PROVIDERS[body.provider].default_base_url,
        api_key=api_key, model="probe",
    )
    return await _list_models(resolved)


@router.get("/connections/{connection_id}/models")
async def connection_models(connection_id: int):
    try:
        resolved = await asyncio.to_thread(resolve_connection, connection_id, "probe")
    except Exception as e:
        raise HTTPException(404, str(e))
    return await _list_models(resolved)


@router.get("/usage")
def get_usage(days: int = 30, flow_id: Optional[int] = None, execution_id: Optional[str] = None):
    return usage_report(max(1, min(days, 366)), flow_id, execution_id)
