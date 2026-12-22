"""Production wiring of engine callbacks: DB sink, webhook sender, table reader."""

import asyncio
import json
import logging
from typing import List, Optional

import httpx

from app.database.data_service import DataService, validate_identifier
from app.flow.fetcher import ensure_public_url
from app.flow.schema import SaveConfig, WebhookOutConfig
from app.flow.secrets import resolve_mapping

logger = logging.getLogger(__name__)

WEBHOOK_TIMEOUT_S = 30


def make_sink(data_service: DataService, log):
    async def sink(cfg: SaveConfig, rows: list) -> int:
        if cfg.schema_mode == "auto":
            return await asyncio.to_thread(
                data_service.bulk_insert_data, cfg.table_name, rows, cfg.unique_key
            )
        from app.database.table_store import save_records

        written, rejected = await asyncio.to_thread(
            save_records,
            data_service.engine,
            cfg.table_name,
            rows,
            [c.model_dump() for c in cfg.columns],
            cfg.unique_key,
            cfg.schema_mode,
        )
        if rejected:
            log(f"[save] {len(rejected)} records rejected by schema, e.g. {rejected[0]}")
        return written

    return sink


async def send_webhook_batch(cfg: WebhookOutConfig, rows: list) -> None:
    await ensure_public_url(cfg.url)
    payload = json.loads(json.dumps({"records": rows}, ensure_ascii=False, default=str))
    async with httpx.AsyncClient(timeout=WEBHOOK_TIMEOUT_S, follow_redirects=False) as client:
        response = await client.post(cfg.url, json=payload, headers=resolve_mapping(cfg.headers))
    response.raise_for_status()


def make_table_reader(data_service: DataService):
    async def read(table: str, column: str, limit: Optional[int]) -> List[str]:
        from sqlalchemy import MetaData, Table, select

        validate_identifier(table)
        validate_identifier(column)

        def _read() -> List[str]:
            t = Table(table, MetaData(), autoload_with=data_service.engine)
            if column not in t.c:
                raise ValueError(f"column {column!r} not found in {table}")
            stmt = select(t.c[column]).where(t.c[column].isnot(None)).distinct()
            if limit:
                stmt = stmt.limit(limit)
            with data_service.engine.connect() as conn:
                return [str(v) for (v,) in conn.execute(stmt) if str(v).startswith("http")]

        return await asyncio.to_thread(_read)

    return read
