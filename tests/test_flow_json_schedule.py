import asyncio
import json
import os
import tempfile

os.environ.setdefault("DATABASE_URL", f"sqlite:///{tempfile.mkdtemp()}/flows.db")

from datetime import timedelta  # noqa: E402
from unittest.mock import AsyncMock, MagicMock, patch  # noqa: E402

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from pydantic import ValidationError  # noqa: E402

from app.flow.engine import FlowEngine  # noqa: E402
from app.flow.extract import SelectorSyntaxError, json_path  # noqa: E402
from app.flow.schema import FlowDefinition, FlowUpsert, validate_cron  # noqa: E402
from tests.test_flow_engine import FakeFetcher, _flow  # noqa: E402

API = {
    "https://api.test/items?page=1": json.dumps({
        "data": {"items": [
            {"id": 1, "name": "A", "price": {"amount": 10}, "tags": [{"name": "x"}, {"name": "y"}],
             "url": "/item/1"},
            {"id": 2, "name": "B", "price": {"amount": 20}, "tags": [], "url": "/item/2"},
        ]},
        "next": "https://api.test/items?page=2",
    }),
    "https://api.test/items?page=2": json.dumps({
        "data": {"items": [{"id": 3, "name": "C", "price": {"amount": 30}, "tags": []}]},
        "next": None,
    }),
}


def test_json_path():
    data = json.loads(API["https://api.test/items?page=1"])
    assert json_path(data, "data.items[*].name") == ["A", "B"]
    assert json_path(data, "data.items[0].tags[*].name") == ["x", "y"]
    assert json_path(data, "$.data.items[5].name") == []
    assert json_path(data, "missing.key") == []
    with pytest.raises(SelectorSyntaxError):
        json_path(data, "data..[")


def _json_flow():
    return FlowDefinition.model_validate({
        "nodes": [
            {"id": "start", "type": "start", "config": {"urls": ["https://api.test/items?page=1"]}},
            {"id": "fetch", "type": "fetch", "config": {"render": "static"}},
            {"id": "pages", "type": "paginate", "config": {"next_selector": "next", "max_pages": 5}},
            {"id": "items", "type": "extract", "config": {
                "item_path": "data.items[*]",
                "fields": [
                    {"name": "item_id", "kind": "json", "selector": "id", "required": True},
                    {"name": "name", "kind": "json", "selector": "name"},
                    {"name": "price", "kind": "json", "selector": "price.amount",
                     "transforms": [{"type": "number"}]},
                    {"name": "tags", "kind": "json", "selector": "tags[*].name", "multiple": True},
                ],
            }},
            {"id": "save", "type": "save", "config": {"table_name": "items", "unique_key": "item_id"}},
        ],
        "edges": [
            {"source": "start", "target": "fetch"},
            {"source": "fetch", "target": "pages"},
            {"source": "pages", "target": "items"},
            {"source": "items", "target": "save"},
        ],
    })


def test_json_api_flow_with_pagination():
    saved = []

    async def sink(table, key, rows):
        saved.extend(rows)
        return len(rows)

    result = asyncio.run(FlowEngine(_json_flow(), FakeFetcher(API), sink=sink).run())
    assert result.errors == []
    by_id = {r["item_id"]: r for r in saved}
    assert set(by_id) == {"1", "2", "3"}
    assert by_id["1"]["price"] == 10.0
    assert by_id["1"]["tags"] == ["x", "y"]


def test_css_field_on_json_page_reports_error():
    flow = _json_flow()
    flow.node("items").config.fields[1].kind = "css"
    result = asyncio.run(FlowEngine(flow, FakeFetcher(API)).run())
    assert result.node_stats["items"]["errors"] >= 1
    assert "kind=json" in result.errors[0]["error"]


@pytest.mark.parametrize("expr", ["0 2 * * *", "*/15 9-18 * * mon-fri", "0 0 1,15 * *"])
def test_valid_cron(expr):
    validate_cron(expr)


@pytest.mark.parametrize("expr", ["61 * * * *", "a b c d e", "0 2 * *", "*/0 * * * *", "5-1 * * * *"])
def test_invalid_cron(expr):
    with pytest.raises(ValueError):
        validate_cron(expr)


def test_schedule_enabled_requires_cron():
    with pytest.raises(ValidationError):
        FlowUpsert.model_validate({
            "name": "x", "definition": _flow().model_dump(mode="json"), "schedule_enabled": True,
        })


@pytest.fixture(scope="module")
def client():
    from app.api.main import app
    from app.database.models import init_db

    init_db()
    return TestClient(app)


def test_schedule_roundtrip_and_meta(client):
    body = {
        "name": "sched", "definition": _flow().model_dump(mode="json"),
        "schedule": "0 2 * * *", "schedule_enabled": True,
    }
    created = client.post("/flows", json=body).json()
    assert created["schedule"] == "0 2 * * *" and created["schedule_enabled"] is True
    assert client.get("/flows/meta").json()["schedule_timezone"]
    bad = client.put(f"/flows/{created['id']}", json={**body, "schedule": "99 * * * *"})
    assert bad.status_code == 422

    from app.tasks.scheduler import _load_schedules

    schedules = {t.schedule_id: t for t in _load_schedules()}
    task = schedules[f"flow-{created['id']}"]
    assert task.cron == "0 2 * * *" and task.kwargs == {"flow_id": created["id"]}


def test_scheduled_task_skips_when_previous_run_active(client):
    from app import worker
    from app.flow.service import create_flow_execution, has_active_execution

    fid = client.post("/flows", json={"name": "s2", "definition": _flow().model_dump(mode="json")}).json()["id"]
    with patch.object(worker.run_flow_task, "kiq", AsyncMock(return_value=MagicMock(task_id="T"))) as kiq:
        first = asyncio.run(worker.run_scheduled_flow_task.original_func(flow_id=fid))
        second = asyncio.run(worker.run_scheduled_flow_task.original_func(flow_id=fid))
    assert first["status"] == "queued" and second["status"] == "skipped"
    assert kiq.call_count == 1
    assert has_active_execution(fid, timedelta(hours=1))
    # deleted flow → skipped, not crashed
    assert asyncio.run(worker.run_scheduled_flow_task.original_func(flow_id=99999))["status"] == "skipped"
    del create_flow_execution
