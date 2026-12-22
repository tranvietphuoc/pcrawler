"""
Flow interpreter: runs a FlowDefinition as a concurrent work queue of
(node_id, item) jobs. See app.flow.schema for node semantics.
"""

import asyncio
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple

from app.flow.extract import extract_links, extract_records, parse_html, select
from app.flow.fetcher import Fetcher
from app.flow.schema import FlowDefinition, PreviewLimits

logger = logging.getLogger(__name__)

Record = Dict[str, object]
# (table_name, unique_key, rows) -> rows written
Sink = Callable[[str, str, List[Record]], Awaitable[int]]
LogFn = Callable[[str], None]

SAVE_BATCH_SIZE = 50


@dataclass
class Item:
    url: Optional[str]
    html: Optional[str] = None
    record: Record = field(default_factory=dict)
    fetch_node: Optional[str] = None  # fetch node that produced html (for pagination)
    page_no: int = 1


@dataclass
class NodeStats:
    inp: int = 0
    out: int = 0
    errors: int = 0

    def as_dict(self) -> Dict[str, int]:
        return {"in": self.inp, "out": self.out, "errors": self.errors}


@dataclass
class FlowRunResult:
    node_stats: Dict[str, Dict[str, int]]
    errors: List[Dict[str, Optional[str]]]
    saved: int
    records: List[Record]  # only filled when collect_records=True


class FlowEngine:
    def __init__(
        self,
        flow: FlowDefinition,
        fetcher: Fetcher,
        sink: Optional[Sink] = None,
        log: Optional[LogFn] = None,
        limits: Optional[PreviewLimits] = None,
        collect_records: bool = False,
        max_errors_kept: int = 200,
        llm=None,  # LlmClient; created lazily from env when an llm_extract node runs
    ):
        self.flow = flow
        self.fetcher = fetcher
        self.sink = sink
        self.log = log or (lambda msg: logger.info(msg))
        self.limits = limits  # preview mode caps; None = full run
        self.collect_records = collect_records
        self.max_errors_kept = max_errors_kept
        self._llm = llm

        self.stats: Dict[str, NodeStats] = defaultdict(NodeStats)
        self.errors: List[Dict[str, Optional[str]]] = []
        self.records: List[Record] = []
        self.saved = 0
        self._visited: Dict[str, Set[str]] = defaultdict(set)  # fetch node -> urls
        self._buffers: Dict[str, List[Record]] = defaultdict(list)
        self._followed: Dict[str, int] = defaultdict(int)
        self._save_lock = asyncio.Lock()
        self._stopped = False
        self._queue: "asyncio.Queue[Tuple[str, Item]]" = asyncio.Queue()

    # ------------------------------------------------------------ public

    async def run(self) -> FlowRunResult:
        session = self.flow.settings.session
        if session and hasattr(self.fetcher, "prepare_session"):
            # Login failure aborts the whole run: every page would fail anyway
            await self.fetcher.prepare_session(session)
            self.log("[session] ready")

        start = next(n for n in self.flow.nodes if n.type == "start")
        self._queue.put_nowait((start.id, Item(url=None)))

        workers = [
            asyncio.create_task(self._worker())
            for _ in range(self.flow.settings.max_concurrent)
        ]
        try:
            await self._queue.join()
        finally:
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

        await self._flush_all()
        return FlowRunResult(
            node_stats={k: v.as_dict() for k, v in self.stats.items()},
            errors=self.errors,
            saved=self.saved,
            records=self.records,
        )

    # ----------------------------------------------------------- workers

    async def _worker(self) -> None:
        while True:
            node_id, item = await self._queue.get()
            try:
                if not self._stopped:
                    await self._process(node_id, item)
            except Exception as e:  # one bad page must not kill the run
                self.stats[node_id].errors += 1
                self._record_error(node_id, item.url, e)
            finally:
                self._queue.task_done()

    def _record_error(self, node_id: str, url: Optional[str], exc: Exception) -> None:
        msg = f"{type(exc).__name__}: {exc}"
        self.log(f"[{node_id}] error {url or ''}: {msg}")
        if len(self.errors) < self.max_errors_kept:
            self.errors.append({"node_id": node_id, "url": url, "error": msg})

    async def _process(self, node_id: str, item: Item) -> None:
        node = self.flow.node(node_id)
        self.stats[node_id].inp += 1
        handler = getattr(self, f"_on_{node.type}")
        outputs: List[Item] = await handler(node, item)
        self.stats[node_id].out += len(outputs)
        for child_id in self.flow.children_of(node_id):
            for out in outputs:
                self._queue.put_nowait((child_id, out))

    # ----------------------------------------------------------- handlers

    async def _on_start(self, node, item: Item) -> List[Item]:
        cfg = node.config
        urls = list(cfg.urls)
        if cfg.url_pattern:
            urls += [cfg.url_pattern.replace("{id}", str(i)) for i in cfg.ids]
        urls = list(dict.fromkeys(u.strip() for u in urls if u.strip()))
        if self.limits:
            urls = urls[: self.limits.max_start_urls]
        self.log(f"[{node.id}] {len(urls)} start URLs")
        return [Item(url=u) for u in urls]

    async def _on_fetch(self, node, item: Item) -> List[Item]:
        if not item.url:
            return []
        visited = self._visited[node.id]
        if item.url in visited:
            return []
        visited.add(item.url)

        if self.flow.settings.delay_ms:
            await asyncio.sleep(self.flow.settings.delay_ms / 1000)
        result = await self.fetcher.fetch(item.url, node.config)
        self.log(f"[{node.id}] fetched {item.url} ({len(result.html)} bytes)")
        visited.add(result.final_url)
        return [
            Item(
                url=result.final_url,
                html=result.html,
                record=item.record,
                fetch_node=node.id,
                page_no=item.page_no,
            )
        ]

    async def _on_paginate(self, node, item: Item) -> List[Item]:
        cfg = node.config
        max_pages = cfg.max_pages
        if self.limits:
            max_pages = min(max_pages, self.limits.max_pages)

        if item.fetch_node and item.page_no < max_pages and item.html is not None:
            next_url = None
            if cfg.mode == "next_selector":
                links = extract_links(item.html, cfg.next_selector, item.url)
                next_url = links[0] if links else None
            else:
                next_url = cfg.url_template.replace(
                    "{page}", str(cfg.start_page + item.page_no - 1)
                )
            if next_url:
                # Loop back into the same fetch node; its visited-set stops cycles
                self._queue.put_nowait(
                    (
                        item.fetch_node,
                        Item(url=next_url, record=item.record, page_no=item.page_no + 1),
                    )
                )
        return [item]

    async def _on_extract(self, node, item: Item) -> List[Item]:
        if item.html is None:
            return []
        rows = extract_records(item.html, node.config, item.url or "")
        outputs = []
        for row in rows:
            record = {**item.record, **row, "source_url": item.url}
            outputs.append(Item(url=item.url, record=record))
        return outputs

    async def _on_llm_extract(self, node, item: Item) -> List[Item]:
        from app.flow.extract import page_text
        from app.flow.llm import OpenAICompatibleLlm, build_prompt, normalize_llm_output

        if item.html is None:
            return []
        if self._llm is None:
            self._llm = OpenAICompatibleLlm()
        system, user = build_prompt(node.config, page_text(item.html), item.url or "")
        data = await self._llm.complete_json(system, user)
        rows = normalize_llm_output(node.config, data)
        return [
            Item(url=item.url, record={**item.record, **row, "source_url": item.url})
            for row in rows
        ]

    async def _on_follow(self, node, item: Item) -> List[Item]:
        cfg = node.config
        if cfg.url_field:
            value = item.record.get(cfg.url_field)
            links = value if isinstance(value, list) else [value]
            links = [str(v) for v in links if v]
        elif item.html is not None:
            links = extract_links(item.html, cfg.link_selector, item.url or "")
        else:
            links = []

        if cfg.max_links:
            links = links[: cfg.max_links]
        if self.limits:
            # Preview: cap total follows per node, not per input item
            remaining = self.limits.max_follow - self._followed[node.id]
            links = links[: max(remaining, 0)]
            self._followed[node.id] += len(links)
        # Keep parent fields (e.g. list-page title) but let the detail page set its own source_url
        parent = {k: v for k, v in item.record.items() if k != "source_url"}
        return [Item(url=link, record=parent) for link in links]

    async def _on_save(self, node, item: Item) -> List[Item]:
        cfg = node.config
        if not item.record:
            return []
        async with self._save_lock:
            if self._at_record_limit():
                self._stopped = True
                return []
            self._buffers[node.id].append(item.record)
            self.saved += 1
            if self.collect_records:
                self.records.append(item.record)
            batch = None
            if len(self._buffers[node.id]) >= SAVE_BATCH_SIZE:
                batch, self._buffers[node.id] = self._buffers[node.id], []
            if self._at_record_limit():
                self._stopped = True
        if batch:
            await self._write(cfg.table_name, cfg.unique_key, batch)
        return []

    # ------------------------------------------------------------- saving

    def _at_record_limit(self) -> bool:
        caps = [self.flow.settings.max_items]
        if self.limits:
            caps.append(self.limits.max_records)
        caps = [c for c in caps if c]
        return bool(caps) and self.saved >= min(caps)

    async def _write(self, table: str, unique_key: str, rows: List[Record]) -> None:
        if not self.sink or not rows:
            return
        written = await self.sink(table, unique_key, rows)
        self.log(f"[save] wrote {written} rows to {table}")

    async def _flush_all(self) -> None:
        for node_id, rows in list(self._buffers.items()):
            if rows:
                cfg = self.flow.node(node_id).config
                try:
                    await self._write(cfg.table_name, cfg.unique_key, rows)
                except Exception as e:
                    self.stats[node_id].errors += 1
                    self._record_error(node_id, None, e)
            self._buffers[node_id] = []


def count_matches(html: str, selector: str, kind: str = "css") -> int:
    """Helper for the selector picker / validation."""
    return len(select(parse_html(html), selector, kind))
