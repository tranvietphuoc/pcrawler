import asyncio
from typing import Dict, List

import pytest
from pydantic import ValidationError

from app.flow.engine import FlowEngine
from app.flow.fetcher import FetchResult
from app.flow.schema import FetchConfig, FlowDefinition, PreviewLimits

LIST_PAGE = """
<html><body>
  <div class="item"><a class="t" href="/p/{a}">Item {a}</a><span class="price">1.200.000 đ</span></div>
  <div class="item"><a class="t" href="/p/{b}">Item {b}</a><span class="price">99,5</span></div>
  {next}
</body></html>
"""
DETAIL_PAGE = """
<html><body><h1>Detail {n}</h1><p>Liên hệ: sale{n}@shop.vn, 0901 234 56{n}</p>
<table><tr><th>SKU</th><td>SKU-{n}</td></tr></table></body></html>
"""

SITE: Dict[str, str] = {
    "https://s.test/list?page=1": LIST_PAGE.format(a=1, b=2, next='<a class="next" href="/list?page=2">»</a>'),
    "https://s.test/list?page=2": LIST_PAGE.format(a=3, b=4, next='<a class="next" href="/list?page=1">loop</a>'),
    **{f"https://s.test/p/{n}": DETAIL_PAGE.format(n=n) for n in range(1, 5)},
}


class FakeFetcher:
    def __init__(self, pages: Dict[str, str]):
        self.pages = pages
        self.calls: List[str] = []

    async def fetch(self, url: str, config: FetchConfig) -> FetchResult:
        self.calls.append(url)
        if url not in self.pages:
            raise RuntimeError(f"404 {url}")
        return FetchResult(html=self.pages[url], final_url=url)


def _flow(**overrides) -> FlowDefinition:
    nodes = [
        {"id": "start", "type": "start", "config": {"urls": ["https://s.test/list?page=1"]}},
        {"id": "fetch_list", "type": "fetch", "config": {}},
        {"id": "pages", "type": "paginate", "config": {"next_selector": "a.next", "max_pages": 10}},
        {"id": "items", "type": "extract", "config": {
            "item_selector": ".item",
            "fields": [
                {"name": "title", "selector": "a.t"},
                {"name": "url", "selector": "a.t", "attr": "href"},
                {"name": "price", "selector": ".price", "transforms": [{"type": "number"}]},
            ],
        }},
        {"id": "follow", "type": "follow", "config": {"url_field": "url"}},
        {"id": "fetch_detail", "type": "fetch", "config": {}},
        {"id": "detail", "type": "extract", "config": {"fields": [
            {"name": "sku", "kind": "xpath", "selector": "//th[text()='SKU']/following-sibling::td/text()", "required": True},
            {"name": "email", "kind": "emails"},
            {"name": "phones", "kind": "phones", "multiple": True},
        ]}},
        {"id": "save", "type": "save", "config": {"table_name": "products", "unique_key": "sku"}},
    ]
    order = [n["id"] for n in nodes]
    edges = [{"source": a, "target": b} for a, b in zip(order, order[1:])]
    data = {"nodes": nodes, "edges": edges, **overrides}
    return FlowDefinition.model_validate(data)


def _run(flow, fetcher, **kwargs):
    saved: List[dict] = []

    async def sink(cfg, rows):
        assert cfg.table_name == "products" and cfg.unique_key == "sku"
        saved.extend(rows)
        return len(rows)

    result = asyncio.run(FlowEngine(flow, fetcher, sink=sink, **kwargs).run())
    return result, saved


def test_list_paginate_follow_detail_end_to_end():
    fetcher = FakeFetcher(SITE)
    result, saved = _run(_flow(), fetcher)

    assert sorted(r["sku"] for r in saved) == ["SKU-1", "SKU-2", "SKU-3", "SKU-4"]
    row = next(r for r in saved if r["sku"] == "SKU-1")
    # parent (list) fields are inherited, detail page owns source_url
    assert row["title"] == "Item 1"
    assert row["price"] == 1200000.0
    assert row["source_url"] == "https://s.test/p/1"
    assert row["email"] == "sale1@shop.vn"
    assert row["phones"] and row["phones"][0].startswith("0901")
    # pagination loop back to page 1 is stopped by the visited set
    assert fetcher.calls.count("https://s.test/list?page=1") == 1
    assert result.errors == []


def test_decimal_comma_number_transform():
    _, saved = _run(_flow(), FakeFetcher(SITE))
    assert next(r for r in saved if r["sku"] == "SKU-2")["price"] == 99.5


def test_fetch_errors_are_isolated():
    pages = {k: v for k, v in SITE.items() if k != "https://s.test/p/3"}
    result, saved = _run(_flow(), FakeFetcher(pages))
    assert len(saved) == 3
    assert result.node_stats["fetch_detail"]["errors"] == 1
    assert result.errors[0]["url"] == "https://s.test/p/3"


def test_required_field_drops_record():
    pages = dict(SITE)
    pages["https://s.test/p/4"] = "<html><body><h1>no sku</h1></body></html>"
    _, saved = _run(_flow(), FakeFetcher(pages))
    assert "SKU-4" not in {r["sku"] for r in saved} and len(saved) == 3


def test_max_items_stops_run():
    flow = _flow(settings={"max_concurrent": 1, "max_items": 2})
    result, saved = _run(flow, FakeFetcher(SITE))
    assert result.saved == 2 and len(saved) == 2


def test_preview_limits_cap_pages_and_follows():
    fetcher = FakeFetcher(SITE)
    result, saved = _run(
        _flow(),
        fetcher,
        limits=PreviewLimits(max_pages=1, max_follow=1),
        collect_records=True,
    )
    assert "https://s.test/list?page=2" not in fetcher.calls
    assert len([c for c in fetcher.calls if "/p/" in c]) == 1
    assert len(result.records) == 1


def test_url_template_pagination():
    flow = _flow()
    pages_node = flow.node("pages")
    pages_node.config.mode = "url_template"
    pages_node.config.url_template = "https://s.test/list?page={page}"
    pages_node.config.max_pages = 2
    fetcher = FakeFetcher(SITE)
    _, saved = _run(flow, fetcher)
    assert "https://s.test/list?page=2" in fetcher.calls and len(saved) == 4


@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda d: d["edges"].append({"source": "save", "target": "fetch_list"}), "cannot connect"),
        (lambda d: d["nodes"].append({"id": "start2", "type": "start", "config": {"urls": ["x"]}}), "exactly one start"),
        (lambda d: d["nodes"][-1]["config"].update(table_name='x"; drop'), "pattern"),
        (lambda d: d["edges"].append({"source": "start", "target": "ghost"}), "unknown node"),
    ],
)
def test_graph_validation(mutate, message):
    data = _flow().model_dump(mode="json")
    mutate(data)
    with pytest.raises(ValidationError, match=message):
        FlowDefinition.model_validate(data)


def test_cycle_rejected():
    data = _flow().model_dump(mode="json")
    data["edges"].append({"source": "follow", "target": "fetch_list"})
    with pytest.raises(ValidationError, match="cycles"):
        FlowDefinition.model_validate(data)
