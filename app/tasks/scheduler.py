"""
Cron scheduling for flows. Run as its own process (exactly one instance):

    taskiq scheduler app.tasks.scheduler:scheduler

Schedules are read from the crawler_flows table on every tick, so enabling or
editing a schedule in the UI takes effect within a minute without restarts.
"""

import asyncio
import logging
import os
from typing import List

from taskiq import TaskiqScheduler
from taskiq.abc.schedule_source import ScheduleSource
from taskiq.scheduler.scheduled_task import ScheduledTask

from app.tasks.broker import broker

logger = logging.getLogger(__name__)

SCHEDULE_TIMEZONE = os.getenv("SCHEDULE_TIMEZONE", "Asia/Ho_Chi_Minh")
SCHEDULED_FLOW_TASK = "app.worker:run_scheduled_flow_task"


def _load_schedules() -> List[ScheduledTask]:
    from app.database.models import CrawlerFlow, SessionLocal
    from app.flow.schema import validate_cron

    tasks = []
    with SessionLocal() as db:
        flows = (
            db.query(CrawlerFlow)
            .filter(CrawlerFlow.schedule_enabled.is_(True), CrawlerFlow.schedule.isnot(None))
            .all()
        )
        for flow in flows:
            try:
                validate_cron(flow.schedule)
            except ValueError as e:
                logger.warning(f"[Scheduler] Skipping flow {flow.id}: {e}")
                continue
            tasks.append(
                ScheduledTask(
                    schedule_id=f"flow-{flow.id}",
                    task_name=SCHEDULED_FLOW_TASK,
                    labels={},
                    args=[],
                    kwargs={"flow_id": flow.id},
                    cron=flow.schedule,
                    cron_offset=SCHEDULE_TIMEZONE,
                )
            )
    return tasks


class FlowScheduleSource(ScheduleSource):
    async def startup(self) -> None:
        from app.database.models import init_db

        await asyncio.to_thread(init_db)

    async def get_schedules(self) -> List[ScheduledTask]:
        try:
            return await asyncio.to_thread(_load_schedules)
        except Exception as e:  # keep the scheduler alive through DB hiccups
            logger.error(f"[Scheduler] Failed to load schedules: {e}")
            return []


scheduler = TaskiqScheduler(broker=broker, sources=[FlowScheduleSource()])
