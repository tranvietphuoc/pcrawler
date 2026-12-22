"""Queue/DB reliability: batch claiming, stage-2 extraction, redelivery. Runs on SQLite or Postgres."""

import asyncio
import os
import tempfile
import uuid

os.environ.setdefault("DATABASE_URL", f"sqlite:///{tempfile.mkdtemp()}/q.db")

from unittest.mock import AsyncMock, MagicMock, patch  # noqa: E402

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import text  # noqa: E402

from app.api.main import app  # noqa: E402
import app.api.routers.crawl as crawl_router  # noqa: E402
import app.worker as worker  # noqa: E402
from app.database.data_service import DataService  # noqa: E402
from app.database.models import Execution, SessionLocal, init_db  # noqa: E402


@pytest.fixture(scope="module")
def client():
    init_db()
    with SessionLocal() as db:
        db.execute(text("DELETE FROM crawl_queue"))
        db.execute(text("DELETE FROM batch_progress"))
        for i in range(5):
            db.execute(
                text("INSERT INTO crawl_queue (zalo_oa_id, batch_number, status, retry_count) "
                     "VALUES (:i, 1, 'pending', 0)"),
                {"i": f"q{i}"},
            )
        db.execute(text(
            "INSERT INTO batch_progress (table_name, total_ids, total_batches, completed_batches, "
            "failed_batches, current_batch) VALUES ('qt', 5, 2, 0, 0, 0)"
        ))
        db.commit()
    return TestClient(app)


def _statuses():
    with SessionLocal() as db:
        return dict(db.execute(text("SELECT status, COUNT(*) FROM crawl_queue GROUP BY status")).fetchall())


def test_batch_claim_is_exclusive_and_released_on_queue_failure(client):
    body = {"table_name": "qt", "batch_size": 3}
    with patch.object(crawl_router.run_dynamic_batch_crawl_task, "kiq",
                      AsyncMock(return_value=MagicMock(task_id="T"))):
        first = client.post("/crawl/crawl/batch-auto", json=body).json()
        second = client.post("/crawl/crawl/batch-auto", json=body).json()
    assert first["status"] == "started" and first["ids_count"] == 3
    assert second["status"] == "processing"

    worker._update_queue_tables(first["execution_id"], "qt", success=True)
    worker._update_queue_tables(first["execution_id"], "qt", success=True)  # idempotent
    with SessionLocal() as db:
        assert db.execute(text("SELECT completed_batches FROM batch_progress")).scalar() == 1

    with patch.object(crawl_router.run_dynamic_batch_crawl_task, "kiq",
                      AsyncMock(side_effect=ConnectionError("redis down"))):
        assert client.post("/crawl/crawl/batch-auto", json=body).status_code == 500
    assert _statuses() == {"completed": 3, "pending": 2}


def test_injection_rejected(client):
    assert client.post('/data/tables/x%22%3B--/insert', json={"a": 1}).status_code == 422
    r = client.post("/data/tables/inj_t/insert", json={'a"; DROP': 1, "ok": "v"})
    assert r.status_code == 200
    cols = [c["name"] for c in client.get("/data/tables/inj_t/schema").json()]
    assert "ok" in cols and not any('"' in c for c in cols)


def test_stage2_extract_and_redelivery_guard():
    ds = DataService(os.environ["DATABASE_URL"])
    exec_id = f"E-{uuid.uuid4().hex[:8]}"
    ds.save_raw_html("http://a/1", "<h1>A</h1>", exec_id)
    ds.save_raw_html("http://a/1", "<h1>A</h1>", exec_id)  # redelivery: no duplicate
    ds.save_raw_html("http://a/2", "<h1>B</h1>", exec_id)
    assert ds.get_downloaded_urls(exec_id) == {"http://a/1", "http://a/2"}

    with SessionLocal() as db:
        db.add(Execution(id=exec_id, status="queued"))
        db.commit()
    table = f"t_{uuid.uuid4().hex[:8]}"
    cfg = {"table_name": table, "selectors": {"title": ["h1"]}}
    result = asyncio.run(worker.run_dynamic_batch_crawl_task.original_func(
        exec_id, [], [], cfg, stage="extract", data_service=ds))
    assert (result["success"], result["errors"]) == (2, 0)
    assert sorted(r["title"] for r in ds.get_data(table)) == ["A", "B"]

    with SessionLocal() as db:
        db.get(Execution, exec_id).status = "completed"
        db.commit()
    skipped = asyncio.run(worker.run_dynamic_batch_crawl_task.original_func(
        exec_id, ["u"], ["1"], cfg, data_service=ds))
    assert skipped["status"] == "skipped"
