import os
import tempfile

os.environ.setdefault("DATABASE_URL", f"sqlite:///{tempfile.mkdtemp()}/flows.db")
os.environ.pop("PCRAWLER_API_KEY", None)

from unittest.mock import AsyncMock, MagicMock, patch  # noqa: E402

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.api.main import app  # noqa: E402
from app.api.routers import flows as flows_router  # noqa: E402
from app.database.models import init_db  # noqa: E402
from tests.test_flow_engine import SITE, FakeFetcher, _flow  # noqa: E402


@pytest.fixture(scope="module")
def client():
    init_db()
    return TestClient(app)


def _body(name="t"):
    return {"name": name, "definition": _flow().model_dump(mode="json")}


def test_crud_roundtrip(client):
    created = client.post("/flows", json=_body("a")).json()
    fid = created["id"]
    assert created["definition"]["nodes"][0]["type"] == "start"
    assert any(f["id"] == fid for f in client.get("/flows").json())

    body = _body("renamed")
    assert client.put(f"/flows/{fid}", json=body).json()["name"] == "renamed"
    assert client.delete(f"/flows/{fid}").json() == {"ok": True}
    assert client.get(f"/flows/{fid}").status_code == 404


def test_invalid_definition_is_422(client):
    body = _body()
    body["definition"]["edges"].append({"source": "save", "target": "start"})
    r = client.post("/flows/validate", json={"definition": body["definition"]})
    assert r.status_code == 422


def test_preview_uses_limits_and_does_not_write(client):
    with patch.object(flows_router, "EngineFetcher", lambda polite=False: FakeFetcher(SITE)):
        r = client.post(
            "/flows/preview",
            json={"definition": _flow().model_dump(mode="json"), "limits": {"max_follow": 2}},
        )
    data = r.json()
    assert r.status_code == 200, data
    assert len(data["records"]) == 2
    assert data["node_stats"]["save"]["in"] == 2
    assert "products" not in client.get("/data/tables").json()


def test_run_enqueues_snapshot_and_lists_execution(client):
    fid = client.post("/flows", json=_body()).json()["id"]
    from app import worker

    with patch.object(worker.run_flow_task, "kiq", AsyncMock(return_value=MagicMock(task_id="T"))) as kiq:
        r = client.post(f"/flows/{fid}/run")
    assert r.status_code == 200
    assert kiq.call_args.kwargs["definition"]["nodes"][0]["id"] == "start"
    executions = client.get(f"/flows/{fid}/executions").json()
    assert executions[0]["id"] == r.json()["execution_id"]
    assert executions[0]["status"] == "queued"


def test_run_queue_failure_marks_execution_failed(client):
    fid = client.post("/flows", json=_body()).json()["id"]
    from app import worker

    with patch.object(worker.run_flow_task, "kiq", AsyncMock(side_effect=ConnectionError("redis down"))):
        r = client.post(f"/flows/{fid}/run")
    assert r.status_code == 503
    assert client.get(f"/flows/{fid}/executions").json()[0]["status"] == "failed"
