"""
Flow interpreter: runs a FlowDefinition as a concurrent work queue of
(node_id, item) jobs. See app.flow.schema for node semantics.
"""

import asyncio
import logging
import os
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import urldefrag, urlparse

from app.flow.extract import extract_links, extract_records, parse_html, select
from app.flow.fetcher import Fetcher, is_retryable
from app.flow.records import (
    apply_transform_ops,
    dedupe_key,
    fill_template,
    passes_filter,
    split_record,
)
from app.flow.schema import (
    SINKS,
    FetchConfig,
    FlowDefinition,
    PreviewLimits,
    SaveConfig,
    WebhookOutConfig,
)

logger = logging.getLogger(__name__)

Record = Dict[str, object]
Sink = Callable[[SaveConfig, List[Record]], Awaitable[int]]  # -> rows written
WebhookSender = Callable[[WebhookOutConfig, List[Record]], Awaitable[None]]
# (table, column, limit) -> URLs, for start.from_table
TableReader = Callable[[str, str, Optional[int]], Awaitable[List[str]]]
LogFn = Callable[[str], None]

SINK_BATCH_SIZE = 50
LLM_MAX_CONCURRENCY = int(os.getenv("LLM_MAX_CONCURRENCY", "2"))
RETRY_BASE_DELAY_S = 1.0


@dataclass
class Item:
    url: Optional[str]
    html: Optional[str] = None
    record: Record = field(default_factory=dict)
    fetch_node: Optional[str] = None  # fetch node that produced html (pagination/discover)
    page_no: int = 1
    depth: int = 0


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
    llm_usage: List[Dict[str, object]] = field(default_factory=list)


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
        webhook_sender: Optional[WebhookSender] = None,
        table_reader: Optional[TableReader] = None,
        run_id: Optional[str] = None,
    ):
        self.flow = flow
        self.fetcher = fetcher
        self.sink = sink
        self.log = log or (lambda msg: logger.info(msg))
        self.limits = limits  # preview mode caps; None = full run
        self.collect_records = collect_records
        self.max_errors_kept = max_errors_kept
        self._llm = llm
        # Preview never calls external webhooks
        self.webhook_sender = webhook_sender if limits is None else None
        self.table_reader = table_reader
        self.run_id = run_id

        self.stats: Dict[str, NodeStats] = defaultdict(NodeStats)
        self.errors: List[Dict[str, Optional[str]]] = []
        self.records: List[Record] = []
        self.saved = 0
        self._visited: Dict[str, Set[str]] = defaultdict(set)  # fetch node -> urls
        self._buffers: Dict[str, List[Record]] = defaultdict(list)
        self._sink_counts: Dict[str, int] = defaultdict(int)
        self._followed: Dict[str, int] = defaultdict(int)
        self._discovered: Dict[str, int] = defaultdict(int)
        self._dedupe_seen: Dict[str, Set[str]] = defaultdict(set)
        self._sink_lock = asyncio.Lock()
        self._stopped = False
        self._queue: "asyncio.Queue[Tuple[str, Item]]" = asyncio.Queue()
        self._collect_node = self._pick_collect_node()
        from app.llm.service import UsageTracker

        self.llm_usage = UsageTracker()
        self._llm_clients: Dict[tuple, tuple] = {}
        self._llm_semaphore = asyncio.Semaphore(LLM_MAX_CONCURRENCY)

    def _pick_collect_node(self) -> Optional[str]:
        """Preview shows records arriving at the first output (sink, or a leaf record node)."""
        for node in self.flow.nodes:
            if node.type in SINKS:
                return node.id
        for node in self.flow.nodes:
            if not self.flow.children_of(node.id) and node.type not in (
                "start", "fetch", "paginate", "discover", "follow",
            ):
                return node.id
        return None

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
            llm_usage=self.llm_usage.summary(),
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
        if node_id == self._collect_node and self.collect_records and node.type not in SINKS:
            self.records.extend(o.record for o in outputs if o.record)
        for child_id in self.flow.children_of(node_id):
            for out in outputs:
                self._queue.put_nowait((child_id, out))

    def _enqueue_page(self, fetch_node: str, item: Item) -> None:
        """Loop back into a fetch node (pagination / discovery); its visited-set stops cycles."""
        self._queue.put_nowait((fetch_node, item))

    # ------------------------------------------------------ page handlers

    async def _on_start(self, node, item: Item) -> List[Item]:
        cfg = node.config
        urls = list(cfg.urls)
        if cfg.url_pattern:
            urls += [cfg.url_pattern.replace("{id}", str(i)) for i in cfg.ids]
        cap = cfg.max_urls
        if self.limits:
            cap = min(cap or self.limits.max_start_urls, self.limits.max_start_urls)

        if cfg.sitemap_url:
            from app.flow.sources import collect_sitemap_urls

            async def fetch_text(url: str) -> str:
                return (await self.fetcher.fetch(url, FetchConfig(render="static"))).html

            urls += await collect_sitemap_urls(
                cfg.sitemap_url, fetch_text, cfg.sitemap_filter, limit=cap
            )
        if cfg.from_table:
            if not self.table_reader:
                raise RuntimeError("from_table is not available in this context")
            urls += await self.table_reader(cfg.from_table, cfg.from_column, cap)

        urls = list(dict.fromkeys(str(u).strip() for u in urls if u and str(u).strip()))
        if cap:
            urls = urls[:cap]
        self.log(f"[{node.id}] {len(urls)} start URLs")
        return [Item(url=u) for u in urls]

    async def _on_fetch(self, node, item: Item) -> List[Item]:
        if not item.url:
            return []
        visited = self._visited[node.id]
        if item.url in visited:
            return []
        visited.add(item.url)

        config = node.config
        if config.body and "{" in config.body:
            body = fill_template(config.body, item.record)
            config = config.model_copy(update={"body": body or ""})

        if self.flow.settings.delay_ms:
            await asyncio.sleep(self.flow.settings.delay_ms / 1000)
        result = await self._fetch_with_retries(item.url, config)
        self.log(f"[{node.id}] fetched {item.url} ({len(result.html)} bytes)")
        visited.add(result.final_url)
        return [
            Item(
                url=result.final_url,
                html=result.html,
                record=item.record,
                fetch_node=node.id,
                page_no=item.page_no,
                depth=item.depth,
            )
        ]

    async def _fetch_with_retries(self, url: str, config: FetchConfig):
        attempt = 0
        while True:
            try:
                return await self.fetcher.fetch(url, config)
            except Exception as e:
                if attempt >= config.retries or not is_retryable(e):
                    raise
                delay = RETRY_BASE_DELAY_S * (2**attempt)
                attempt += 1
                self.log(f"[fetch] retry {attempt}/{config.retries} in {delay:.0f}s: {url} ({e})")
                await asyncio.sleep(delay)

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
                self._enqueue_page(
                    item.fetch_node,
                    Item(url=next_url, record=item.record, page_no=item.page_no + 1, depth=item.depth),
                )
        return [item]

    async def _on_discover(self, node, item: Item) -> List[Item]:
        cfg = node.config
        max_pages = cfg.max_pages
        if self.limits:
            max_pages = min(max_pages, self.limits.max_pages)

        if item.fetch_node and item.html is not None and item.depth < cfg.max_depth:
            host = urlparse(item.url or "").hostname
            include = re.compile(cfg.include_pattern) if cfg.include_pattern else None
            exclude = re.compile(cfg.exclude_pattern) if cfg.exclude_pattern else None
            for link in extract_links(item.html, cfg.link_selector, item.url or ""):
                link = urldefrag(link)[0]
                if cfg.same_domain and urlparse(link).hostname != host:
                    continue
                if include and not include.search(link):
                    continue
                if exclude and exclude.search(link):
                    continue
                if link in self._visited[item.fetch_node]:
                    continue
                # the start page counts as one page of the budget
                if self._discovered[node.id] + 1 >= max_pages:
                    break
                self._discovered[node.id] += 1
                self._enqueue_page(
                    item.fetch_node, Item(url=link, record=item.record, depth=item.depth + 1)
                )
        return [item]

    async def _on_follow(self, node, item: Item) -> List[Item]:
        cfg = node.config
        if cfg.url_field:
            value = item.record.get(cfg.url_field)
            links = value if isinstance(value, list) else [value]
            links = [str(v) for v in links if v]
        elif cfg.url_template:
            filled = fill_template(cfg.url_template, item.record, url_encode=True)
            links = [filled] if filled else []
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

    # ------------------------------------------------- extraction handlers

    async def _on_extract(self, node, item: Item) -> List[Item]:
        if item.html is None:
            return []
        rows = extract_records(item.html, node.config, item.url or "")
        return [
            Item(url=item.url, record={**item.record, **row, "source_url": item.url})
            for row in rows
        ]

    async def _on_llm_extract(self, node, item: Item) -> List[Item]:
        from app.flow.extract import page_text
        from app.flow.llm import build_prompt, normalize_llm_output
        from app.llm.base import GenerationOptions, OutputSpec

        if item.html is None:
            return []
        cfg = node.config
        client, resolved = await self._llm_for(cfg)
        system, user = build_prompt(cfg, page_text(item.html), item.url or "")
        spec = OutputSpec(fields=[f.name for f in cfg.fields], multiple=cfg.multiple)
        options = GenerationOptions(
            max_output_tokens=cfg.max_output_tokens, temperature=cfg.temperature, effort=cfg.effort
        )
        try:
            async with self._llm_semaphore:
                result = await client.complete_json(system, user, spec, options)
        except Exception:
            self.llm_usage.record_error(resolved)
            raise
        self.llm_usage.record(resolved, result.model, result.usage, result.cost_usd)
        rows = normalize_llm_output(cfg, result.data)
        return [
            Item(url=item.url, record={**item.record, **row, "source_url": item.url})
            for row in rows
        ]

    async def _llm_for(self, cfg):
        """One client per (connection, model) per run; tests inject `llm`."""
        from app.llm.service import ResolvedConnection, build_client, resolve_connection

        if self._llm is not None:
            return self._llm, ResolvedConnection(None, "test", None, None, cfg.model or "test")
        key = (cfg.connection_id, cfg.model)
        if key not in self._llm_clients:
            resolved = await asyncio.to_thread(resolve_connection, cfg.connection_id, cfg.model)
            self._llm_clients[key] = (build_client(resolved), resolved)
        return self._llm_clients[key]

    # ----------------------------------------------------- record handlers

    async def _on_filter(self, node, item: Item) -> List[Item]:
        return [item] if passes_filter(node.config, item.record) else []

    async def _on_transform(self, node, item: Item) -> List[Item]:
        record = apply_transform_ops(node.config, item.record, item.url or "")
        return [Item(url=item.url, record=record)]

    async def _on_dedupe(self, node, item: Item) -> List[Item]:
        key = dedupe_key(node.config.keys, item.record)
        seen = self._dedupe_seen[node.id]
        if key in seen:
            return []
        seen.add(key)
        return [item]

    async def _on_split(self, node, item: Item) -> List[Item]:
        return [Item(url=item.url, record=r) for r in split_record(node.config, item.record)]

    # --------------------------------------------------------------- sinks

    async def _on_save(self, node, item: Item) -> List[Item]:
        return await self._to_sink(node, item)

    async def _on_webhook_out(self, node, item: Item) -> List[Item]:
        return await self._to_sink(node, item)

    async def _to_sink(self, node, item: Item) -> List[Item]:
        if not item.record:
            return []
        record = dict(item.record)
        if node.type == "save" and node.config.add_metadata and self.run_id:
            record["_execution_id"] = self.run_id
            record["_crawled_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")

        batch_size = node.config.batch_size if node.type == "webhook_out" else SINK_BATCH_SIZE
        async with self._sink_lock:
            if self._at_record_limit():
                self._stopped = True
                return []
            self._buffers[node.id].append(record)
            self._sink_counts[node.id] += 1
            if node.type == "save":
                self.saved += 1
            if self.collect_records and node.id == self._collect_node:
                self.records.append(record)
            batch = None
            if len(self._buffers[node.id]) >= batch_size:
                batch, self._buffers[node.id] = self._buffers[node.id], []
            if self._at_record_limit():
                self._stopped = True
        if batch:
            await self._write(node, batch)
        return []

    def _at_record_limit(self) -> bool:
        """Limits apply per output node: stop once any sink received N records."""
        caps = [self.flow.settings.max_items]
        if self.limits:
            caps.append(self.limits.max_records)
        caps = [c for c in caps if c]
        if not caps:
            return False
        delivered = max(self._sink_counts.values(), default=0)
        return delivered >= min(caps)

    async def _write(self, node, rows: List[Record]) -> None:
        if not rows:
            return
        if node.type == "save":
            if not self.sink:
                return
            written = await self.sink(node.config, rows)
            self.log(f"[{node.id}] wrote {written} rows to {node.config.table_name}")
        elif node.type == "webhook_out":
            if not self.webhook_sender:
                self.log(f"[{node.id}] preview: would POST {len(rows)} records")
                return
            await self.webhook_sender(node.config, rows)
            self.log(f"[{node.id}] sent {len(rows)} records")

    async def _flush_all(self) -> None:
        for node_id, rows in list(self._buffers.items()):
            if rows:
                try:
                    await self._write(self.flow.node(node_id), rows)
                except Exception as e:
                    self.stats[node_id].errors += 1
                    self._record_error(node_id, None, e)
            self._buffers[node_id] = []


def count_matches(html: str, selector: str, kind: str = "css") -> int:
    """Helper for the selector picker / validation."""
    return len(select(parse_html(html), selector, kind))
