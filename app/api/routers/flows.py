"""CRUD, preview and run endpoints for user-defined crawler flows."""

import asyncio
import logging
import os
from datetime import datetime
from typing import List, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, ValidationError

from app.database.models import CrawlerFlow, Execution, SessionLocal
from app.flow.engine import FlowEngine
from app.flow.extract import SelectorSyntaxError
from app.flow.fetcher import EngineFetcher
from app.flow.service import (
    FlowNotFound,
    create_flow_execution,
    flow_workflow_id,
    mark_execution_failed,
    set_execution_task_id,
)
from app.flow.schema import FetchConfig, FlowDefinition, FlowUpsert, PreviewRequest, RenderRequest

router = APIRouter()
logger = logging.getLogger(__name__)

PREVIEW_TIMEOUT_S = int(os.getenv("FLOW_PREVIEW_TIMEOUT_S", "120"))
EXECUTION_HISTORY_LIMIT = 50


class ValidateRequest(BaseModel):
    definition: FlowDefinition


def _summary(flow: CrawlerFlow) -> dict:
    return {
        "id": flow.id,
        "name": flow.name,
        "description": flow.description,
        "schedule": flow.schedule,
        "schedule_enabled": bool(flow.schedule_enabled),
        "updated_at": flow.updated_at.isoformat() if flow.updated_at else None,
    }


def _full(flow: CrawlerFlow) -> dict:
    return {
        **_summary(flow),
        "definition": flow.definition,
        "created_at": flow.created_at.isoformat() if flow.created_at else None,
    }


def _get_or_404(db, flow_id: int) -> CrawlerFlow:
    flow = db.get(CrawlerFlow, flow_id)
    if not flow:
        raise HTTPException(status_code=404, detail=f"Flow {flow_id} not found")
    return flow


# Sync handlers run in FastAPI's threadpool (blocking SQLAlchemy calls)


@router.get("")
def list_flows():
    with SessionLocal() as db:
        flows = db.query(CrawlerFlow).order_by(CrawlerFlow.updated_at.desc()).all()
        return [_summary(f) for f in flows]


@router.post("")
def create_flow(body: FlowUpsert):
    with SessionLocal() as db:
        flow = CrawlerFlow(
            name=body.name,
            description=body.description,
            definition=body.definition.model_dump(mode="json"),
            schedule=body.schedule,
            schedule_enabled=body.schedule_enabled,
        )
        db.add(flow)
        db.commit()
        db.refresh(flow)
        return _full(flow)


@router.post("/validate")
def validate_flow(body: ValidateRequest):
    # Pydantic already validated the graph; reaching here means it's valid
    return {"ok": True}


@router.get("/meta")
def flows_meta():
    from app.flow.notify import email_enabled
    from app.llm.service import llm_available
    from app.flow.secrets import available_secret_names
    from app.tasks.scheduler import SCHEDULE_TIMEZONE

    return {
        "schedule_timezone": SCHEDULE_TIMEZONE,
        "llm_enabled": llm_available(),
        "secrets": available_secret_names(),  # names only, never values
        "email_enabled": email_enabled(),
    }


class NotifyTestRequest(BaseModel):
    webhook_url: Optional[str] = Field(None, pattern=r"^https?://")
    email_to: Optional[str] = Field(None, max_length=200)


@router.post("/notify-test")
async def notify_test(body: NotifyTestRequest):
    """Send a test message to one channel (webhook_url or email_to)."""
    from app.flow.notify import build_payload, send_email, send_webhook

    payload = build_payload("test", None, "test", "completed", 1, 0)
    payload["text"] = "PCrawler: test notification"
    if body.email_to:
        ok, error = await send_email([body.email_to], payload)
        return {"ok": ok, "status_code": None, "error": error}
    if not body.webhook_url:
        raise HTTPException(status_code=422, detail="webhook_url or email_to is required")
    ok, status_code, error = await send_webhook(body.webhook_url, payload)
    return {"ok": ok, "status_code": status_code, "error": error}


@router.get("/templates")
def list_templates():
    """Ready-made flows from config/flows/*.json for the 'new flow' gallery."""
    import glob
    import json

    from app.flow.schema import FlowUpsert

    templates = []
    for path in sorted(glob.glob(os.path.join("config", "flows", "*.json"))):
        try:
            with open(path, encoding="utf-8") as f:
                body = FlowUpsert.model_validate(json.load(f))
        except Exception as e:  # a broken template must not break the gallery
            logger.warning(f"[templates] skipping {path}: {e}")
            continue
        templates.append({
            "key": os.path.splitext(os.path.basename(path))[0],
            "name": body.name,
            "description": body.description,
            "definition": body.definition.model_dump(mode="json"),
        })
    return templates


@router.get("/{flow_id}")
def get_flow(flow_id: int):
    with SessionLocal() as db:
        return _full(_get_or_404(db, flow_id))


@router.put("/{flow_id}")
def update_flow(flow_id: int, body: FlowUpsert):
    with SessionLocal() as db:
        flow = _get_or_404(db, flow_id)
        flow.name = body.name
        flow.description = body.description
        flow.definition = body.definition.model_dump(mode="json")
        flow.schedule = body.schedule
        flow.schedule_enabled = body.schedule_enabled
        flow.updated_at = datetime.utcnow()
        db.commit()
        db.refresh(flow)
        return _full(flow)


@router.delete("/{flow_id}")
def delete_flow(flow_id: int):
    with SessionLocal() as db:
        db.delete(_get_or_404(db, flow_id))
        db.commit()
        return {"ok": True}


@router.get("/{flow_id}/executions")
def list_flow_executions(flow_id: int):
    with SessionLocal() as db:
        _get_or_404(db, flow_id)
        rows = (
            db.query(Execution)
            .filter(Execution.workflow_id == flow_workflow_id(flow_id))
            .order_by(Execution.started_at.desc())
            .limit(EXECUTION_HISTORY_LIMIT)
            .all()
        )
        from sqlalchemy import func

        from app.database.models import LlmUsage

        ids = [e.id for e in rows]
        costs = {
            r[0]: {"llm_tokens": int(r[1] or 0), "llm_cost_usd": r[2]}
            for r in db.query(
                LlmUsage.execution_id,
                func.sum(LlmUsage.input_tokens + LlmUsage.output_tokens),
                func.sum(LlmUsage.cost_usd),
            ).filter(LlmUsage.execution_id.in_(ids)).group_by(LlmUsage.execution_id)
        } if ids else {}
        return [
            {
                **costs.get(e.id, {"llm_tokens": 0, "llm_cost_usd": None}),
                "id": e.id,
                "status": e.status,
                "started_at": e.started_at.isoformat() if e.started_at else None,
                "completed_at": e.completed_at.isoformat() if e.completed_at else None,
                "error": (e.error or "").split("\n")[0] or None,
            }
            for e in rows
        ]


@router.post("/preview")
async def preview_flow(body: PreviewRequest):
    """Run the flow with small caps and without writing to the database."""
    logs: List[str] = []
    from app.database.data_service import DataService
    from app.database.models import DATABASE_URL
    from app.flow.runtime import make_table_reader

    engine = FlowEngine(
        body.definition,
        EngineFetcher(polite=False),
        sink=None,
        log=logs.append,
        limits=body.limits,
        collect_records=True,
        table_reader=make_table_reader(DataService(DATABASE_URL)),
    )
    try:
        result = await asyncio.wait_for(engine.run(), timeout=PREVIEW_TIMEOUT_S)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail=f"Preview exceeded {PREVIEW_TIMEOUT_S}s")
    if result.llm_usage:
        from app.llm.service import save_usage

        # Preview calls cost real money too: record them
        await asyncio.to_thread(save_usage, "preview", result.llm_usage)
    return {
        "records": result.records,
        "node_stats": result.node_stats,
        "logs": logs,
        "errors": result.errors,
        "llm_usage": result.llm_usage,
    }


@router.post("/render")
async def render_page(body: RenderRequest):
    """Fetch a page (optionally with browser actions) for the visual selector picker."""
    config = FetchConfig(
        render=body.render,
        wait_after_ms=body.wait_after_ms,
        actions=body.actions,
        respect_robots=False,  # single interactive fetch by the user, not a crawl
    )
    try:
        result = await EngineFetcher(polite=False).fetch(body.url, config)
    except (SelectorSyntaxError, ValueError) as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Failed to load page: {e}")
    return {"html": result.html, "final_url": result.final_url}


@router.post("/{flow_id}/run")
async def run_flow(flow_id: int):
    from app.worker import run_flow_task

    try:
        created = await asyncio.to_thread(create_flow_execution, flow_id, "manual")
    except FlowNotFound:
        raise HTTPException(status_code=404, detail=f"Flow {flow_id} not found")
    except ValidationError as e:
        raise HTTPException(status_code=422, detail=e.errors(include_url=False))

    execution_id = created["execution_id"]
    try:
        task = await run_flow_task.kiq(
            exec_id=execution_id,
            definition=created["definition"],
            flow_id=flow_id,
            flow_name=created["flow_name"],
        )
    except Exception as e:
        await asyncio.to_thread(mark_execution_failed, execution_id, f"Failed to queue task: {e}")
        raise HTTPException(status_code=503, detail=f"Failed to queue task: {e}")

    await asyncio.to_thread(set_execution_task_id, execution_id, task.task_id)
    return {"execution_id": execution_id, "status": "queued"}
