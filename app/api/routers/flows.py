"""CRUD, preview and run endpoints for user-defined crawler flows."""

import asyncio
import os
import uuid
from datetime import datetime
from typing import List

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ValidationError

from app.database.models import CrawlerFlow, Execution, SessionLocal
from app.flow.engine import FlowEngine
from app.flow.extract import SelectorSyntaxError
from app.flow.fetcher import EngineFetcher
from app.flow.schema import FetchConfig, FlowDefinition, FlowUpsert, PreviewRequest, RenderRequest

router = APIRouter()

PREVIEW_TIMEOUT_S = int(os.getenv("FLOW_PREVIEW_TIMEOUT_S", "120"))
EXECUTION_HISTORY_LIMIT = 50


class ValidateRequest(BaseModel):
    definition: FlowDefinition


def _summary(flow: CrawlerFlow) -> dict:
    return {
        "id": flow.id,
        "name": flow.name,
        "description": flow.description,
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
        )
        db.add(flow)
        db.commit()
        db.refresh(flow)
        return _full(flow)


@router.post("/validate")
def validate_flow(body: ValidateRequest):
    # Pydantic already validated the graph; reaching here means it's valid
    return {"ok": True}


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
            .filter(Execution.workflow_id == f"flow:{flow_id}")
            .order_by(Execution.started_at.desc())
            .limit(EXECUTION_HISTORY_LIMIT)
            .all()
        )
        return [
            {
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
    engine = FlowEngine(
        body.definition,
        EngineFetcher(polite=False),
        sink=None,
        log=logs.append,
        limits=body.limits,
        collect_records=True,
    )
    try:
        result = await asyncio.wait_for(engine.run(), timeout=PREVIEW_TIMEOUT_S)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail=f"Preview exceeded {PREVIEW_TIMEOUT_S}s")
    return {
        "records": result.records,
        "node_stats": result.node_stats,
        "logs": logs,
        "errors": result.errors,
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


def _create_execution(flow_id: int) -> dict:
    with SessionLocal() as db:
        flow = _get_or_404(db, flow_id)
        # Re-validate: stored definitions may predate schema changes
        try:
            definition = FlowDefinition.model_validate(flow.definition).model_dump(mode="json")
        except ValidationError as e:
            raise HTTPException(status_code=422, detail=e.errors(include_url=False))
        execution = Execution(
            id=str(uuid.uuid4()),
            workflow_id=f"flow:{flow_id}",
            status="queued",
            logs=[f"Queued flow '{flow.name}'"],
        )
        db.add(execution)
        db.commit()
        return {"execution_id": execution.id, "definition": definition}


def _mark_failed(execution_id: str, error: str) -> None:
    with SessionLocal() as db:
        execution = db.get(Execution, execution_id)
        if execution:
            execution.status = "failed"
            execution.error = error
            db.commit()


@router.post("/{flow_id}/run")
async def run_flow(flow_id: int):
    from app.worker import run_flow_task

    created = await asyncio.to_thread(_create_execution, flow_id)
    execution_id = created["execution_id"]
    try:
        task = await run_flow_task.kiq(exec_id=execution_id, definition=created["definition"])
    except Exception as e:
        await asyncio.to_thread(_mark_failed, execution_id, f"Failed to queue task: {e}")
        raise HTTPException(status_code=503, detail=f"Failed to queue task: {e}")

    def _set_task_id():
        with SessionLocal() as db:
            execution = db.get(Execution, execution_id)
            if execution:
                execution.task_id = task.task_id
                db.commit()

    await asyncio.to_thread(_set_task_id)
    return {"execution_id": execution_id, "status": "queued"}
