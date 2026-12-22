"""
End-to-end tests against the running Docker cluster: every node type, executed by the
real worker through Redis, results checked in the database, webhooks and exports.

Prerequisites (see tests/e2e/README.md):
  docker compose up -d                       (with FLOW_ALLOW_PRIVATE_URLS=true)
  test site container on the compose network with alias `testsite`

Run:  E2E=1 uv run pytest tests/e2e/test_backend_e2e.py -v
"""

import csv
import io
import json
import os
import subprocess
import time
import uuid

import httpx
import pytest

pytestmark = pytest.mark.skipif(os.getenv("E2E") != "1", reason="set E2E=1 to run against the cluster")

API = os.getenv("E2E_API", "http://localhost:8080/api")
SITE = "http://testsite:8000"
RUN_TIMEOUT_S = 180
TESTSITE_CONTAINER = os.getenv("E2E_TESTSITE_CONTAINER", "pc-testsite")
TAG = uuid.uuid4().hex[:6]  # unique table names per test session


@pytest.fixture(scope="module")
def api():
    headers = {"X-API-Key": os.environ["PCRAWLER_API_KEY"]} if os.getenv("PCRAWLER_API_KEY") else {}
    with httpx.Client(base_url=API, timeout=60, headers=headers) as client:
        assert client.get("/flows/meta").status_code == 200
        yield client


def site_get(path: str) -> str:
    """Read from the test site (only reachable inside the compose network)."""
    code = f"import urllib.request;print(urllib.request.urlopen('{SITE}{path}').read().decode())"
    return subprocess.run(
        ["docker", "exec", TESTSITE_CONTAINER, "python", "-c", code],
        check=True, capture_output=True, text=True,
    ).stdout


def site_request(method: str, path: str) -> None:
    code = (
        "import urllib.request;"
        f"urllib.request.urlopen(urllib.request.Request('{SITE}{path}', method='{method}'))"
    )
    subprocess.run(["docker", "exec", TESTSITE_CONTAINER, "python", "-c", code], check=True)


def chain(*nodes, settings=None) -> dict:
    definition = {
        "nodes": [{"id": i, "type": t, "config": c} for i, t, c in nodes],
        "edges": [{"source": a[0], "target": b[0]} for a, b in zip(nodes, nodes[1:])],
    }
    if settings:
        definition["settings"] = settings
    return definition


def run_flow(api, name: str, definition: dict) -> dict:
    """Create, run, wait for a terminal status, then delete the flow. Returns run info."""
    created = api.post("/flows", json={"name": f"E2E {name}", "definition": definition})
    assert created.status_code == 200, created.text
    flow_id = created.json()["id"]
    try:
        run = api.post(f"/flows/{flow_id}/run")
        assert run.status_code == 200, run.text
        execution_id = run.json()["execution_id"]
        deadline = time.time() + RUN_TIMEOUT_S
        while time.time() < deadline:
            status = api.get(f"/crawl/status/{execution_id}").json()
            if status["status"] in ("completed", "completed_with_errors", "failed"):
                break
            time.sleep(1)
        else:
            pytest.fail(f"{name}: run did not finish in {RUN_TIMEOUT_S}s: {status}")
        history = api.get(f"/flows/{flow_id}/executions").json()
        return {"execution_id": execution_id, "status": status, "history": history[0]}
    finally:
        api.delete(f"/flows/{flow_id}")


def rows(api, table: str, execution_id: str = None) -> list:
    params = {"limit": 1000}
    if execution_id:
        params["execution_id"] = execution_id
    r = api.get(f"/data/tables/{table}/rows", params=params)
    assert r.status_code == 200, r.text
    return r.json()["rows"]


def logs_of(run: dict) -> str:
    return "\n".join(str(line) for line in run["status"].get("logs") or [])


# ------------------------------------------------------------------ scenarios


def test_catalog_pipeline_all_record_nodes_webhook_out_and_notify(api):
    """start → fetch → paginate → extract → dedupe → filter → split → transform → save + webhook_out; notify."""
    site_request("DELETE", "/hook")
    table = f"e2e_catalog_{TAG}"
    definition = chain(
        ("start", "start", {"urls": [f"{SITE}/list?page=1"]}),
        ("fetch", "fetch", {"render": "static"}),
        ("pages", "paginate", {"next_selector": "a.next", "max_pages": 5}),
        ("items", "extract", {"item_selector": ".item", "fields": [
            {"name": "name", "selector": "a.t"},
            {"name": "price", "selector": ".price", "transforms": [{"type": "number"}]},
            {"name": "colors", "selector": ".colors"},
        ]}),
        ("dedupe", "dedupe", {"keys": ["name"]}),
        ("filter", "filter", {"conditions": [{"field": "price", "op": "gt", "value": "0"}]}),
        ("split", "split", {"field": "colors", "separator": ","}),
        ("transform", "transform", {"operations": [
            {"op": "set", "field": "row_key", "template": "{name}|{colors}"},
            {"op": "apply", "field": "name", "transforms": [{"type": "upper"}]},
        ]}),
        ("save", "save", {"table_name": table, "unique_key": "row_key"}),
        settings={"notify": {"webhook_url": f"{SITE}/hook", "on": ["completed"]}},
    )
    definition["nodes"].append({"id": "hook_out", "type": "webhook_out", "config": {
        "url": f"{SITE}/hook", "headers": {"X-Token": "e2e"}, "batch_size": 2}})
    definition["edges"].append({"source": "transform", "target": "hook_out"})

    run = run_flow(api, "catalog", definition)
    assert run["status"]["status"] == "completed", logs_of(run)

    got = sorted((r["name"], r["colors"]) for r in rows(api, table, run["execution_id"]))
    # Mũ dropped by filter (price "abc" -> null), duplicate Áo thun dropped by dedupe,
    # "red, blue" split into two rows
    assert got == [("QUẦN JEAN", "blue"), ("ÁO THUN", "blue"), ("ÁO THUN", "red")]

    hooks = json.loads(site_get("/hook/log"))
    batches = [h for h in hooks if "records" in h["body"]]
    notifications = [h for h in hooks if "status" in h["body"]]
    assert sum(len(b["body"]["records"]) for b in batches) == 3
    assert all(b["headers"]["x-token"] == "e2e" for b in batches)
    assert [len(b["body"]["records"]) for b in batches] == [2, 1]
    assert len(notifications) == 1 and notifications[0]["body"]["saved"] == 3

    csv_resp = api.get(f"/data/tables/{table}/export", params={"format": "csv"})
    assert csv_resp.content.startswith("﻿".encode())
    header = next(csv.reader(io.StringIO(csv_resp.content.decode("utf-8-sig"))))
    assert {"name", "colors", "row_key", "_execution_id"} <= set(header)
    xlsx = api.get(f"/data/tables/{table}/export", params={"format": "xlsx"})
    from openpyxl import load_workbook

    sheet = load_workbook(io.BytesIO(xlsx.content)).active
    assert sheet.max_row == 4  # header + 3 rows


def test_sitemap_hybrid_typed_schema(api):
    """start(sitemap index + filter) → fetch → extract → save(hybrid typed)."""
    table = f"e2e_typed_{TAG}"
    run = run_flow(api, "sitemap typed", chain(
        ("start", "start", {"sitemap_url": f"{SITE}/sitemap.xml", "sitemap_filter": "/p/"}),
        ("fetch", "fetch", {}),
        ("detail", "extract", {"fields": [
            {"name": "sku", "kind": "xpath", "selector": "//th[text()='SKU']/following-sibling::td/text()", "required": True},
            {"name": "name", "selector": "h1"},
            {"name": "price", "selector": ".price"},
            {"name": "in_stock", "selector": ".stock"},
            {"name": "email", "kind": "emails"},
        ]}),
        ("save", "save", {"table_name": table, "unique_key": "sku", "schema_mode": "hybrid", "columns": [
            {"name": "sku", "type": "text", "required": True},
            {"name": "name", "type": "text"},
            {"name": "price", "type": "integer"},
            {"name": "in_stock", "type": "boolean"},
        ]}),
    ))
    assert run["status"]["status"] == "completed", logs_of(run)
    data = {r["sku"]: r for r in rows(api, table)}
    assert set(data) == {"SKU-1", "SKU-2", "SKU-3"}  # /blog/1 filtered out
    assert data["SKU-1"]["price"] == 1234000 and data["SKU-1"]["in_stock"] is True
    assert data["SKU-2"]["in_stock"] is False
    extra3 = data["SKU-3"]["_extra"]
    extra3 = json.loads(extra3) if isinstance(extra3, str) else extra3
    assert data["SKU-3"]["price"] is None and extra3["price__raw"] == "abc"
    assert extra3["email"] == "sale3@shop.test"


def test_from_table_follow_template_and_post(api):
    """start(from_table) → fetch → extract → follow(url_template) → fetch(POST body template) → extract(json)."""
    source = f"e2e_typed_{TAG}"
    if not any(r for r in rows(api, source)):
        pytest.skip("depends on test_sitemap_hybrid_typed_schema")
    table = f"e2e_post_{TAG}"
    run = run_flow(api, "from table + POST", chain(
        ("start", "start", {"from_table": source, "from_column": "source_url"}),
        ("fetch", "fetch", {}),
        ("detail", "extract", {"fields": [
            {"name": "sku", "kind": "xpath", "selector": "//th[text()='SKU']/following-sibling::td/text()"}]}),
        ("follow", "follow", {"url_template": f"{SITE}/api/items?sku={{sku}}"}),
        ("post", "fetch", {"render": "static", "method": "POST", "body": '{"sku": "{sku}", "via": "e2e"}',
                           "headers": {"Content-Type": "application/json"}}),
        ("echo", "extract", {"fields": [
            {"name": "echo_sku", "kind": "json", "selector": "received.sku"},
            {"name": "via", "kind": "json", "selector": "received.via"},
        ]}),
        ("save", "save", {"table_name": table, "unique_key": "echo_sku"}),
    ))
    assert run["status"]["status"] == "completed", logs_of(run)
    got = sorted((r["sku"], r["echo_sku"], r["via"]) for r in rows(api, table))
    assert got == [("SKU-1", "SKU-1", "e2e"), ("SKU-2", "SKU-2", "e2e"), ("SKU-3", "SKU-3", "e2e")]


def test_discover_site_bfs(api):
    table = f"e2e_discover_{TAG}"
    run = run_flow(api, "discover", chain(
        ("start", "start", {"urls": [f"{SITE}/site"]}),
        ("fetch", "fetch", {}),
        ("discover", "discover", {"max_depth": 2, "include_pattern": "/site", "max_pages": 50}),
        ("extract", "extract", {"fields": [{"name": "title", "selector": "h1"}]}),
        ("save", "save", {"table_name": table, "unique_key": "source_url"}),
    ))
    assert run["status"]["status"] == "completed", logs_of(run)
    titles = sorted(r["title"] for r in rows(api, table))
    assert titles == ["/site", "/site/a", "/site/a/a", "/site/a/b", "/site/b", "/site/b/a", "/site/b/b"]


def test_fetch_retries_recover_and_fail(api):
    table = f"e2e_retry_{TAG}"

    def flow(retries):
        return chain(
            ("start", "start", {"urls": [f"{SITE}/flaky"]}),
            ("fetch", "fetch", {"retries": retries}),
            ("extract", "extract", {"fields": [{"name": "title", "selector": "h1"}]}),
            ("save", "save", {"table_name": table}),
        )

    site_get("/flaky/reset")
    ok = run_flow(api, "retry ok", flow(2))
    assert ok["status"]["status"] == "completed", logs_of(ok)
    assert [r["title"] for r in rows(api, table, ok["execution_id"])] == ["Flaky OK"]
    assert "retry 2/2" in logs_of(ok)

    site_get("/flaky/reset")
    bad = run_flow(api, "retry exhausted", flow(0))
    assert bad["status"]["status"] == "completed_with_errors"
    assert "503" in logs_of(bad)


def test_browser_login_session(api):
    table = f"e2e_session_{TAG}"
    run = run_flow(api, "login session", chain(
        ("start", "start", {"urls": [f"{SITE}/private"]}),
        ("fetch", "fetch", {"render": "static"}),
        ("extract", "extract", {"fields": [{"name": "title", "selector": "h1"}]}),
        ("save", "save", {"table_name": table}),
        settings={"session": {
            "login_url": f"{SITE}/login",
            "actions": [
                {"type": "type", "selector": "#user", "value": "demo"},
                {"type": "type", "selector": "#pass", "value": "secret"},
                {"type": "click", "selector": "#go"},
            ],
            "success_selector": "a[href='/logout']",
        }},
    ))
    assert run["status"]["status"] == "completed", logs_of(run)
    assert [r["title"] for r in rows(api, table, run["execution_id"])] == ["Secret area"]


def test_browser_render_and_llm_without_connection(api):
    """fetch(render=browser) works; llm_extract without any connection fails per page with a clear error."""
    connections = api.get("/llm/connections").json()
    if connections or api.get("/flows/meta").json()["llm_enabled"]:
        pytest.skip("an LLM connection exists; this test checks the unconfigured path")
    table = f"e2e_llm_{TAG}"
    definition = chain(
        ("start", "start", {"urls": [f"{SITE}/p/1"]}),
        ("fetch", "fetch", {"render": "browser"}),
        ("llm", "llm_extract", {"fields": [{"name": "company", "description": "company name"}]}),
        ("save", "save", {"table_name": table}),
    )
    definition["nodes"].append({"id": "html", "type": "extract", "config": {"fields": [{"name": "title", "selector": "h1"}]}})
    definition["nodes"].append({"id": "save_html", "type": "save", "config": {"table_name": f"e2e_browser_{TAG}"}})
    definition["edges"] += [{"source": "fetch", "target": "html"}, {"source": "html", "target": "save_html"}]
    run = run_flow(api, "browser + llm", definition)
    assert run["status"]["status"] == "completed_with_errors", logs_of(run)
    assert "No LLM connection configured" in logs_of(run)
    assert [r["title"] for r in rows(api, f"e2e_browser_{TAG}")] == ["Áo thun"]


def test_invalid_definition_rejected_with_node_location(api):
    bad = chain(("start", "start", {"urls": [f"{SITE}/p/1"]}), ("save", "save", {"table_name": "bad name!"}))
    r = api.post("/flows", json={"name": "E2E invalid", "definition": bad})
    assert r.status_code == 422
    locs = [e["loc"] for e in r.json()["detail"]]
    assert any("nodes" in loc and 1 in loc for loc in locs)
