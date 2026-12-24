"""Flow execution bookkeeping shared by the API (manual runs) and the scheduler."""

import uuid
from datetime import timedelta
from typing import Optional

from app.database.models import CrawlerFlow, Execution, SessionLocal
from app.flow.schema import FlowDefinition
from app.timeutil import utcnow

ACTIVE_STATUSES = ("queued", "running")


class FlowNotFound(LookupError):
    pass


def flow_workflow_id(flow_id: int) -> str:
    return f"flow:{flow_id}"


def has_active_execution(flow_id: int, stale_after: timedelta) -> bool:
    """True if a recent queued/running execution exists (older ones are presumed dead)."""
    cutoff = utcnow() - stale_after
    with SessionLocal() as db:
        return (
            db.query(Execution)
            .filter(
                Execution.workflow_id == flow_workflow_id(flow_id),
                Execution.status.in_(ACTIVE_STATUSES),
                Execution.started_at >= cutoff,
            )
            .first()
            is not None
        )


def create_flow_execution(flow_id: int, trigger: str = "manual") -> dict:
    """
    Snapshot the flow definition and create a queued Execution.
    Raises FlowNotFound, or pydantic.ValidationError for a stale definition.
    """
    with SessionLocal() as db:
        flow = db.get(CrawlerFlow, flow_id)
        if not flow:
            raise FlowNotFound(flow_id)
        # Re-validate: stored definitions may predate schema changes
        definition = FlowDefinition.model_validate(flow.definition).model_dump(mode="json")
        execution = Execution(
            id=str(uuid.uuid4()),
            workflow_id=flow_workflow_id(flow_id),
            status="queued",
            logs=[f"Queued flow '{flow.name}' ({trigger})"],
        )
        db.add(execution)
        db.commit()
        return {"execution_id": execution.id, "definition": definition, "flow_name": flow.name}


def mark_execution_failed(execution_id: str, error: str) -> None:
    with SessionLocal() as db:
        execution = db.get(Execution, execution_id)
        if execution:
            execution.status = "failed"
            execution.error = error
            execution.completed_at = utcnow()
            db.commit()


def set_execution_task_id(execution_id: str, task_id: Optional[str]) -> None:
    with SessionLocal() as db:
        execution = db.get(Execution, execution_id)
        if execution:
            execution.task_id = task_id
            db.commit()
