"""New nodes (discover/filter/transform/dedupe/split/webhook_out/sitemap/from_table),
fetch retries + POST templates, typed save schemas, export."""

import asyncio
import io
import json
import os
import tempfile
import uuid

os.environ.setdefault("DATABASE_URL", f"sqlite:///{tempfile.mkdtemp()}/n.db")

import httpx  # noqa: E402
import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.database.data_service import DataService  # noqa: E402
from app.database.table_store import coerce, CoercionError, save_records  # noqa: E402
from app.flow.engine import FlowEngine  # noqa: E402
from app.flow.fetcher import FetchResult, is_retryable  # noqa: E402
from app.flow.records import fill_template  # noqa: E402
from app.flow.schema import FlowDefinition  # noqa: E402
from tests.test_flow_engine import FakeFetcher  # noqa: E402

DB_URL = os.environ["DATABASE_URL"]


def chain(*nodes, settings=None):
    """Linear flow from (id, type, config) tuples."""
    data = {
        "nodes": [{"id": i, "type": t, "config": c} for i, t, c in nodes],
        "edges": [{"source": a[0], "target": b[0]} for a, b in zip(nodes, nodes[1:])],
    }
    if settings:
        data["settings"] = settings
    return FlowDefinition.model_validate(data)


def run(flow, fetcher, **kw):
    return asyncio.run(FlowEngine(flow, fetcher, collect_records=True, **kw).run())


PRODUCTS = {"https://s.test/list": """
<div class=p><b>Phone</b><i>1.500.000</i><u>red, blue</u></div>
<div class=p><b>Phone</b><i>1.500.000</i><u>red</u></div>
<div class=p><b>Case</b><i>90.000</i><u></u></div>
<div class=p><b>Cable</b><i>abc</i><u>white</u></div>
"""}

EXTRACT = {"item_selector": ".p", "fields": [
    {"name": "name", "selector": "b"},
    {"name": "price", "selector": "i", "transforms": [{"type": "number"}]},
    {"name": "colors", "selector": "u"},
]}


def test_filter_transform_dedupe_split_pipeline():
    flow = chain(
        ("s", "start", {"urls": ["https://s.test/list"]}),
        ("f", "fetch", {}),
        ("e", "extract", EXTRACT),
        ("d", "dedupe", {"keys": ["name"]}),
        ("flt", "filter", {"conditions": [{"field": "price", "op": "gte", "value": "100000"}]}),
        ("t", "transform", {"operations": [
            {"op": "set", "field": "label", "template": "{name} ({price} VND)"},
            {"op": "rename", "field": "colors", "to": "color"},
            {"op": "apply", "field": "name", "transforms": [{"type": "upper"}]},
            {"op": "delete", "field": "source_url"},
        ]}),
        ("sp", "split", {"field": "color", "separator": ","}),
        ("v", "save", {"table_name": "p"}),
    )
    result = run(flow, FakeFetcher(PRODUCTS))
    assert result.errors == []
    assert [(r["name"], r["color"]) for r in result.records] == [("PHONE", "red"), ("PHONE", "blue")]
    assert result.records[0]["label"] == "Phone (1500000.0 VND)"
    assert "source_url" not in result.records[0]
    assert result.node_stats["d"] == {"in": 4, "out": 3, "errors": 0}


def test_transform_does_not_leak_into_sibling_branch():
    data = {
        "nodes": [
            {"id": "s", "type": "start", "config": {"urls": ["https://s.test/list"]}},
            {"id": "f", "type": "fetch", "config": {}},
            {"id": "e", "type": "extract", "config": EXTRACT},
            {"id": "t", "type": "transform", "config": {"operations": [{"op": "delete", "field": "name"}]}},
            {"id": "a", "type": "save", "config": {"table_name": "a"}},
            {"id": "b", "type": "save", "config": {"table_name": "b"}},
        ],
        "edges": [{"source": "s", "target": "f"}, {"source": "f", "target": "e"},
                  {"source": "e", "target": "a"}, {"source": "e", "target": "t"},
                  {"source": "t", "target": "b"}],
    }
    got = {}

    async def sink(cfg, rows):
        got.setdefault(cfg.table_name, []).extend(rows)
        return len(rows)

    asyncio.run(FlowEngine(FlowDefinition.model_validate(data), FakeFetcher(PRODUCTS), sink=sink).run())
    assert all("name" in r for r in got["a"]) and all("name" not in r for r in got["b"])


SITE = {
    "https://site.test/": '<a href="/a">a</a><a href="/b#x">b</a><a href="https://other.test/">x</a>',
    "https://site.test/a": '<a href="/a/1">1</a><a href="/logout">out</a>',
    "https://site.test/b": "<p>b</p>",
    "https://site.test/a/1": '<a href="/a/1/deep">deep</a>',
    "https://site.test/a/1/deep": "<p>too deep</p>",
}


def test_discover_bfs_respects_domain_depth_and_patterns():
    fetcher = FakeFetcher(SITE)
    flow = chain(
        ("s", "start", {"urls": ["https://site.test/"]}),
        ("f", "fetch", {}),
        ("dc", "discover", {"max_depth": 2, "exclude_pattern": "logout"}),
        ("e", "extract", {"fields": [{"name": "t", "selector": "body"}]}),
    )
    run(flow, fetcher)
    assert sorted(fetcher.calls) == sorted([
        "https://site.test/", "https://site.test/a", "https://site.test/b", "https://site.test/a/1",
    ])


def test_follow_url_template_and_post_body_template():
    seen = []

    class RecordingFetcher(FakeFetcher):
        async def fetch(self, url, config):
            seen.append((url, config.method, config.body))
            return FetchResult(html=json.dumps({"ok": True, "url": url}), final_url=url)

    flow = chain(
        ("s", "start", {"urls": ["https://api.test/list"]}),
        ("f", "fetch", {}),
        ("e", "extract", {"item_path": "[*]", "fields": [{"name": "sku", "kind": "json", "selector": "sku"}]}),
        ("fo", "follow", {"url_template": "https://api.test/item/{sku}"}),
        ("f2", "fetch", {"method": "POST", "body": '{"sku": "{sku}"}'}),
        ("e2", "extract", {"fields": [{"name": "ok", "kind": "json", "selector": "ok"}]}),
    )
    fetcher = RecordingFetcher({})
    fetcher.fetch_list = None

    async def list_then_item(url, config):
        seen.append((url, config.method, config.body))
        if url.endswith("/list"):
            return FetchResult(html='[{"sku": "A 1"}, {"sku": null}]', final_url=url)
        return FetchResult(html='{"ok": true}', final_url=url)

    fetcher.fetch = list_then_item
    run(flow, fetcher)
    assert ("https://api.test/item/A%201", "POST", '{"sku": "A 1"}') in seen
    assert len(seen) == 2  # record with empty sku produced no follow


def test_fetch_retries_transient_errors_only(monkeypatch):
    monkeypatch.setattr("app.flow.engine.RETRY_BASE_DELAY_S", 0)
    attempts = {"n": 0}

    class Flaky(FakeFetcher):
        async def fetch(self, url, config):
            attempts["n"] += 1
            if attempts["n"] < 3:
                req = httpx.Request("GET", url)
                raise httpx.HTTPStatusError("503", request=req, response=httpx.Response(503, request=req))
            return FetchResult(html="<p>ok</p>", final_url=url)

    flow = chain(("s", "start", {"urls": ["https://s.test/x"]}), ("f", "fetch", {"retries": 2}),
                 ("e", "extract", {"fields": [{"name": "t", "selector": "p"}]}))
    result = run(flow, Flaky({}))
    assert attempts["n"] == 3 and result.records[0]["t"] == "ok"

    req = httpx.Request("GET", "https://x")
    assert not is_retryable(httpx.HTTPStatusError("404", request=req, response=httpx.Response(404, request=req)))
    assert is_retryable(httpx.ConnectError("boom"))


def test_sitemap_index_and_filter():
    pages = {
        "https://s.test/sitemap.xml": "<sitemapindex><sitemap><loc>https://s.test/sm1.xml</loc></sitemap></sitemapindex>",
        "https://s.test/sm1.xml": "<urlset><url><loc>https://s.test/p/1</loc></url>"
                                  "<url><loc>https://s.test/blog/1</loc></url>"
                                  "<url><loc>https://s.test/p/2</loc></url></urlset>",
        "https://s.test/p/1": "<h1>1</h1>", "https://s.test/p/2": "<h1>2</h1>",
    }
    flow = chain(
        ("s", "start", {"sitemap_url": "https://s.test/sitemap.xml", "sitemap_filter": "/p/"}),
        ("f", "fetch", {}),
        ("e", "extract", {"fields": [{"name": "h", "selector": "h1"}]}),
    )
    assert sorted(r["h"] for r in run(flow, FakeFetcher(pages)).records) == ["1", "2"]


def test_from_table_source():
    async def reader(table, column, limit):
        assert (table, column) == ("links", "url")
        return ["https://s.test/p/1"]

    flow = chain(
        ("s", "start", {"from_table": "links", "from_column": "url"}),
        ("f", "fetch", {}),
        ("e", "extract", {"fields": [{"name": "h", "selector": "h1"}]}),
    )
    result = run(flow, FakeFetcher({"https://s.test/p/1": "<h1>x</h1>"}), table_reader=reader)
    assert result.records[0]["h"] == "x"


def test_webhook_out_batches_and_preview_does_not_send():
    from app.flow.schema import PreviewLimits

    sent = []

    async def sender(cfg, rows):
        sent.append(len(rows))

    flow = chain(
        ("s", "start", {"urls": ["https://s.test/list"]}),
        ("f", "fetch", {}),
        ("e", "extract", EXTRACT),
        ("w", "webhook_out", {"url": "https://hook.test/in", "batch_size": 3}),
    )
    run(flow, FakeFetcher(PRODUCTS), webhook_sender=sender)
    assert sent == [3, 1]
    sent.clear()
    preview = run(flow, FakeFetcher(PRODUCTS), webhook_sender=sender, limits=PreviewLimits())
    assert sent == [] and len(preview.records) == 4


# ------------------------------------------------------------- typed schema


@pytest.mark.parametrize("value, typ, expected", [
    ("1.500.000 đ", "integer", 1500000), ("12,5", "float", 12.5), ("Có", "boolean", True),
    ("25/12/2026", "datetime", "2026-12-25T00:00:00"), ('{"a": 1}', "json", {"a": 1}),
    (["a", "b"], "text", '["a", "b"]'), ("", "integer", None),
])
def test_coerce(value, typ, expected):
    out = coerce(value, typ)
    assert (out.isoformat() if hasattr(out, "isoformat") else out) == expected


def test_coerce_rejects_garbage():
    with pytest.raises(CoercionError):
        coerce("abc", "integer")


def test_strict_and_hybrid_modes_roundtrip_and_alter():
    engine = DataService(DB_URL).engine
    cols = [
        {"name": "sku", "type": "text", "required": True},
        {"name": "price", "type": "integer"},
        {"name": "in_stock", "type": "boolean"},
    ]
    table = f"typed_{uuid.uuid4().hex[:6]}"
    rows = [
        {"sku": "A", "price": "1.200.000", "in_stock": "yes", "note": "hello", "source_url": "u1"},
        {"sku": "", "price": "5"},  # required sku missing -> rejected
        {"sku": "B", "price": "n/a", "in_stock": "no", "tags": ["x"]},  # bad price -> NULL
    ]
    written, rejected = save_records(engine, table, rows, cols, "sku", "hybrid")
    assert written == 2 and len(rejected) == 1 and "sku" in rejected[0]

    from app.database.table_store import query_rows

    data = {r["sku"]: r for r in query_rows(engine, table, 10, 0)["rows"]}
    assert data["A"]["price"] == 1200000 and data["A"]["in_stock"] is True
    extra_a = data["A"]["_extra"] if isinstance(data["A"]["_extra"], dict) else json.loads(data["A"]["_extra"])
    assert extra_a == {"note": "hello"}
    extra_b = data["B"]["_extra"] if isinstance(data["B"]["_extra"], dict) else json.loads(data["B"]["_extra"])
    assert data["B"]["price"] is None and extra_b["price__raw"] == "n/a"

    # upsert on unique key + schema evolution (new declared column)
    cols.append({"name": "rating", "type": "float"})
    save_records(engine, table, [{"sku": "A", "price": "99", "rating": "4,5"}], cols, "sku", "hybrid")
    data = {r["sku"]: r for r in query_rows(engine, table, 10, 0)["rows"]}
    assert len(data) == 2 and data["A"]["price"] == 99 and data["A"]["rating"] == 4.5

    strict_table = f"strict_{uuid.uuid4().hex[:6]}"
    save_records(engine, strict_table, rows[:1], cols[:2], "sku", "strict")
    row = query_rows(engine, strict_table, 10, 0)["rows"][0]
    assert "note" not in row and "_extra" not in row and row["price"] == 1200000


def test_save_config_validation():
    from pydantic import ValidationError

    from app.flow.schema import SaveConfig

    with pytest.raises(ValidationError):
        SaveConfig(table_name="t", schema_mode="strict")
    with pytest.raises(ValidationError):
        SaveConfig(table_name="t", schema_mode="strict", unique_key="nope", columns=[{"name": "a"}])


# --------------------------------------------------------------- export API


@pytest.fixture(scope="module")
def client():
    from app.api.main import app
    from app.database.models import init_db

    init_db()
    return TestClient(app)


def test_rows_and_exports(client):
    engine = DataService(DB_URL).engine
    table = f"exp_{uuid.uuid4().hex[:6]}"
    save_records(engine, table, [
        {"sku": "A", "name": "Áo thun", "_execution_id": "run1"},
        {"sku": "B", "name": "=HYPERLINK(\"http://evil\")", "_execution_id": "run2"},
    ], [{"name": "sku", "type": "text"}, {"name": "name", "type": "text"}], "sku", "strict")

    r = client.get(f"/data/tables/{table}/rows", params={"execution_id": "run1"}).json()
    assert r["total"] == 1 and r["rows"][0]["name"] == "Áo thun"
    assert client.get(f"/data/tables/{table}/rows", params={"q": "thun"}).json()["total"] == 1

    csv_resp = client.get(f"/data/tables/{table}/export", params={"format": "csv"})
    assert csv_resp.content.startswith("﻿".encode())
    body = csv_resp.content.decode("utf-8-sig")
    assert "Áo thun" in body and "'=HYPERLINK" in body
    assert f'filename="{table}.csv"' in csv_resp.headers["content-disposition"]

    from openpyxl import load_workbook

    x = client.get(f"/data/tables/{table}/export", params={"format": "xlsx", "execution_id": "run2"})
    ws = load_workbook(io.BytesIO(x.content)).active
    values = [[c.value for c in row] for row in ws.iter_rows()]
    assert len(values) == 2 and any(str(v).startswith("'=") for v in values[1])

    assert client.get("/data/tables/nope/export").status_code == 404


def test_templates_endpoint(client):
    templates = client.get("/flows/templates").json()
    assert any(t["key"] == "books_toscrape" for t in templates)
    assert all(t["definition"]["nodes"] for t in templates)


def test_auto_render_only_for_script_shells_and_browser_errors_retryable(monkeypatch):
    from app.flow import fetcher as fm
    from app.flow.schema import FetchConfig

    calls = []

    async def static(self, url, config):
        calls.append("static")
        return FetchResult(html=PAGES_FOR_AUTO[url], final_url=url)

    async def browser(self, url, config):
        calls.append("browser")
        return FetchResult(html="<h1>rendered</h1>", final_url=url)

    async def public(url):
        return None

    monkeypatch.setattr(fm.EngineFetcher, "fetch_static", static)
    monkeypatch.setattr(fm.EngineFetcher, "fetch_browser", browser)
    monkeypatch.setattr(fm, "ensure_public_url", public)
    f = fm.EngineFetcher(polite=False)
    cfg = FetchConfig(render="auto")
    assert asyncio.run(f.fetch("https://t/short", cfg)).html == "<h1>Flaky OK</h1>"
    assert asyncio.run(f.fetch("https://t/shell", cfg)).html == "<h1>rendered</h1>"
    assert calls == ["static", "static", "browser"]

    assert fm.is_retryable(fm.BrowserHTTPError(503, "u"))
    assert not fm.is_retryable(fm.BrowserHTTPError(404, "u"))


PAGES_FOR_AUTO = {
    "https://t/short": "<h1>Flaky OK</h1>",
    "https://t/shell": '<div id="root"></div><script src="/app.js"></script>',
}
