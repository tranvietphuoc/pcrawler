# app/api/routers/crawl.py
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional
import uuid
import logging
from datetime import datetime, timedelta
import os
from sqlalchemy import text

from app.engine.yaml_parser import YAMLConfigParser
from app.database.data_service import DataService, IDENTIFIER_PATTERN
from app.database.models import Execution, SessionLocal, DATABASE_URL
from app.worker import run_dynamic_batch_crawl_task, _update_queue_tables
from app.engine.utils.proxy_manager import proxy_manager

logger = logging.getLogger(__name__)

router = APIRouter()

ALLOWED_ID_FILE_EXTENSIONS = (".txt", ".csv")
BATCH_STALE_MINUTES = int(os.getenv("BATCH_STALE_MINUTES", "150"))
data_service = DataService(DATABASE_URL)
yaml_parser = YAMLConfigParser()


class SchemaField(BaseModel):
    name: str = Field(pattern=IDENTIFIER_PATTERN)
    type: str = "String"


class DynamicCrawlRequest(BaseModel):
    table_name: str = Field(pattern=IDENTIFIER_PATTERN)
    schema_def: Optional[List[SchemaField]] = None
    url_pattern: str  # Pattern with {id} placeholder
    ids: List[str]  # List of IDs to crawl

    # Optional selector configuration
    selectors: Optional[Dict[str, Any]] = None

    # Optional extraction flags
    extract_emails: bool = False
    extract_phones: bool = False
    use_llm: bool = False
    llm_prompt: Optional[str] = None  # Custom LLM prompt for extraction

    # Extraction strategy
    extraction_strategy: str = "lxml"  # lxml, llm ("crawl4ai" = legacy alias), regex, smart

    # Enrich options
    enrich_website: bool = False  # Enrich from website (if found in OA)
    enrich_google: bool = False  # Google search if no website found

    # Optional crawl settings
    batch_size: int = 50
    max_concurrent: int = 5
    wait_after: int = 0
    timeout: int = 60

    # Optional workflow metadata
    workflow_id: Optional[str] = None

    # Proxy rotation
    use_proxy_rotation: bool = False  # Enable automatic proxy rotation

    # ELT stage: "all" (default), "download", "extract"
    stage: str = "all"


class YAMLCrawlRequest(BaseModel):
    target_name: str  # Config file name, e.g., "zalo_oa"
    ids: List[str]    # IDs or URLs to crawl
    url_pattern: Optional[str] = None  # Optional url pattern with {id}

    # Overrides for strategy settings (optional)
    batch_size: Optional[int] = None
    max_concurrent: Optional[int] = None
    flush_size: Optional[int] = None

    # ELT stage: "all" (default), "download", "extract"
    stage: str = "all"


class BatchAutoRequest(BaseModel):
    table_name: str = Field("crawled_data", pattern=IDENTIFIER_PATTERN)
    batch_size: int = 200
    url_pattern: str = "https://example.com/{id}"
    selectors: Optional[Dict[str, Any]] = None
    enrich_google: bool = True
    enrich_website: bool = True
    max_concurrent: int = 2
    wait_after: int = 3
    timeout: int = 90
    use_proxy_rotation: bool = False


@router.post("/yaml")
async def start_yaml_crawl(request: YAMLCrawlRequest):
    """
    Start an async crawl based on a YAML schema and strategy definition
    """
    try:
        config = yaml_parser.load_config(request.target_name)
    except FileNotFoundError:
        raise HTTPException(
            status_code=404,
            detail=f"Configuration for target '{request.target_name}' not found."
        )
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid configuration format: {str(e)}"
        )

    table_name = config["table_name"]
    db_schema = config["db_schema"]
    strategy = config.get("strategy", {})
    selectors = config.get("selectors", {})

    # Ensure dynamic table exists
    try:
        data_service.ensure_table_exists(table_name, schema=db_schema)
    except Exception as e:
        logger.error(f"Failed to ensure dynamic table '{table_name}': {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Database schema initialization failed: {str(e)}"
        )

    # Resolve URLs
    if request.url_pattern:
        urls = [request.url_pattern.replace("{id}", str(id_val)) for id_val in request.ids]
    else:
        urls = request.ids

    # Create execution record
    execution_id = str(uuid.uuid4())
    db = SessionLocal()
    try:
        execution = Execution(
            id=execution_id,
            workflow_id=f"yaml-crawl-{request.target_name}",
            status="queued",
        )
        execution.logs = [
            {
                "timestamp": datetime.utcnow().isoformat(),
                "level": "info",
                "message": f"Started crawl for target {request.target_name} using YAML config.",
                "metadata": {
                    "table_name": table_name,
                    "total_urls": len(urls),
                },
            }
        ]
        db.add(execution)
        db.commit()
    finally:
        db.close()

    # Build crawl config
    crawl_config = {
        "table_name": table_name,
        "strategy": "auto",
        "extraction_strategy": strategy.get("extraction_strategy", "lxml"),
        "selectors": selectors,
        "extract_emails": strategy.get("extract_emails", False),
        "extract_phones": strategy.get("extract_phones", False),
        "use_browser": strategy.get("use_browser", False),
        "wait_after": strategy.get("wait_after", 0),
        "timeout": strategy.get("timeout", 60),
    }

    batch_size = request.batch_size or strategy.get("batch_size", 50)
    max_concurrent = request.max_concurrent or strategy.get("max_concurrent", 5)
    flush_size = request.flush_size or strategy.get("flush_size", 20)

    try:
        task = await run_dynamic_batch_crawl_task.kiq(
            exec_id=execution_id,
            urls=urls,
            ids=request.ids,
            crawl_config=crawl_config,
            batch_size=batch_size,
            max_concurrent=max_concurrent,
            flush_size=flush_size,
            stage=request.stage,
        )

        db = SessionLocal()
        try:
            exec_obj = db.query(Execution).filter(Execution.id == execution_id).first()
            if exec_obj:
                exec_obj.task_id = task.task_id
                db.commit()
        finally:
            db.close()

        return {
            "status": "success",
            "execution_id": execution_id,
            "task_id": task.task_id,
            "table_name": table_name,
            "message": f"Crawl task started for target: {request.target_name}"
        }
    except Exception as e:
        logger.error(f"Failed to queue Taskiq task: {e}")
        db = SessionLocal()
        try:
            exec_obj = db.query(Execution).filter(Execution.id == execution_id).first()
            if exec_obj:
                exec_obj.status = "failed"
                exec_obj.error = f"Failed to queue Taskiq task: {str(e)}"
                db.commit()
        finally:
            db.close()

        raise HTTPException(
            status_code=500,
            detail=f"Failed to queue asynchronous crawl task: {str(e)}"
        )


@router.post("/dynamic")
async def start_dynamic_crawl(request: DynamicCrawlRequest):
    """
    Start a dynamic crawl with custom schema and selectors via JSON request body
    """
    execution_id = str(uuid.uuid4())

    crawl_config = {
        "table_name": request.table_name,
        "strategy": "auto",
        "extraction_strategy": request.extraction_strategy,
        "selectors": request.selectors or {},
        "extract_emails": request.extract_emails,
        "extract_phones": request.extract_phones,
        "use_llm": request.use_llm,
        "enrich_website": request.enrich_website,
        "enrich_google": request.enrich_google,
        "schema_def": [
            {"name": f.name, "type": f.type} for f in (request.schema_def or [])
        ],
        "wait_after": request.wait_after,
        "timeout": request.timeout,
        "use_proxy_rotation": request.use_proxy_rotation,
    }

    if request.llm_prompt:
        crawl_config["llm_prompt"] = request.llm_prompt

    db = SessionLocal()
    try:
        execution = Execution(
            id=execution_id,
            workflow_id=request.workflow_id or "dynamic-crawl",
            status="queued",
        )

        execution.logs = [
            {
                "timestamp": datetime.utcnow().isoformat(),
                "level": "info",
                "message": f"Started crawl for table {request.table_name}",
                "metadata": {
                    "table_name": request.table_name,
                    "url_pattern": request.url_pattern,
                    "total_urls": len(request.ids),
                    "batch_size": request.batch_size,
                    "max_concurrent": request.max_concurrent,
                },
            }
        ]

        db.add(execution)
        db.commit()
    finally:
        db.close()

    urls = [request.url_pattern.replace("{id}", str(id_val)) for id_val in request.ids]

    try:
        task = await run_dynamic_batch_crawl_task.kiq(
            exec_id=execution_id,
            urls=urls,
            ids=request.ids,
            crawl_config=crawl_config,
            batch_size=request.batch_size,
            max_concurrent=request.max_concurrent,
            stage=request.stage,
        )
        db = SessionLocal()
        try:
            exec_obj = db.query(Execution).filter(Execution.id == execution_id).first()
            if exec_obj:
                exec_obj.task_id = task.task_id
                db.commit()
        finally:
            db.close()
    except Exception as e:
        db = SessionLocal()
        try:
            execution = db.query(Execution).filter(Execution.id == execution_id).first()
            if execution:
                execution.status = "failed"
                execution.error = str(e)
                db.commit()
        finally:
            db.close()

        raise HTTPException(status_code=500, detail=f"Failed to queue task: {str(e)}")

    return {
        "execution_id": execution_id,
        "status": "queued",
        "message": f"Crawl queued for {len(request.ids)} URLs",
        "status_url": f"/crawl/status/{execution_id}",
        "table_name": request.table_name,
    }


class ExtractRequest(BaseModel):
    """Trigger extraction on already-downloaded raw HTML pages."""
    execution_id: str  # ID of the previous download execution
    table_name: str = Field("crawled_data", pattern=IDENTIFIER_PATTERN)
    selectors: Optional[Dict[str, Any]] = None
    extraction_strategy: str = "lxml"
    enrich_website: bool = False
    enrich_google: bool = False
    flush_size: int = 20


@router.post("/extract")
async def start_extraction(request: ExtractRequest):
    """
    Run Stage 2 extraction on pre-downloaded HTML.
    Reads raw pages from the raw_pages table for the given execution_id
    and parses them using the configured selectors.
    """
    crawl_config = {
        "table_name": request.table_name,
        "strategy": "auto",
        "extraction_strategy": request.extraction_strategy,
        "selectors": request.selectors or {},
        "enrich_website": request.enrich_website,
        "enrich_google": request.enrich_google,
    }

    try:
        task = await run_dynamic_batch_crawl_task.kiq(
            exec_id=request.execution_id,
            urls=[],  # Not needed for extract-only mode
            ids=[],
            crawl_config=crawl_config,
            stage="extract",
            flush_size=request.flush_size,
        )
        return {
            "execution_id": request.execution_id,
            "task_id": task.task_id,
            "status": "queued",
            "message": f"Extraction queued for execution {request.execution_id}",
        }
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to queue extraction task: {str(e)}"
        )


@router.get("/status/{execution_id}")
async def get_crawl_status(execution_id: str):
    """
    Get status of a running or completed crawl
    """
    db = SessionLocal()
    try:
        execution = db.query(Execution).filter(Execution.id == execution_id).first()
        if not execution:
            raise HTTPException(status_code=404, detail="Execution not found")

        metadata = {}
        if execution.logs and len(execution.logs) > 0:
            first_log = execution.logs[0]
            if isinstance(first_log, dict):
                metadata = first_log.get("metadata", {})

        table_name = metadata.get("table_name")
        url_pattern = metadata.get("url_pattern")
        total_urls = metadata.get("total_urls", 0)

        processed_urls = 0
        successful_urls = 0
        failed_urls = 0

        for log in execution.logs:
            msg = log if isinstance(log, str) else log.get("message", "")
            if "Saved to" in msg or "success" in msg.lower() or "buffered" in msg.lower():
                successful_urls += 1
            elif "Failed" in msg or "error" in msg.lower():
                failed_urls += 1

        processed_urls = successful_urls + failed_urls

        progress = 0
        if total_urls and total_urls > 0:
            progress = int(processed_urls / total_urls * 100)

        return {
            "execution_id": execution.id,
            "status": execution.status,
            "table_name": table_name,
            "url_pattern": url_pattern,
            "total_urls": total_urls,
            "processed_urls": processed_urls,
            "successful_urls": successful_urls,
            "failed_urls": failed_urls,
            "progress": progress,
            "created_at": execution.started_at.isoformat() if execution.started_at else None,
            "completed_at": execution.completed_at.isoformat() if execution.completed_at else None,
            "error": execution.error,
            # Normalized to strings (old executions stored {message, metadata} dicts)
            "logs": [
                log if isinstance(log, str) else log.get("message", "")
                for log in (execution.logs or [])
            ],
        }
    finally:
        db.close()


@router.get("/results/{execution_id}")
async def get_crawl_results(execution_id: str, limit: int = 100, offset: int = 0):
    """
    Get crawl results from the execution's table
    """
    db = SessionLocal()
    try:
        execution = db.query(Execution).filter(Execution.id == execution_id).first()
        if not execution:
            raise HTTPException(status_code=404, detail="Execution not found")

        table_name = None
        if execution.logs and len(execution.logs) > 0:
            first_log = execution.logs[0]
            if isinstance(first_log, dict):
                metadata = first_log.get("metadata", {})
                table_name = metadata.get("table_name")
            else:
                for log in execution.logs:
                    msg = log if isinstance(log, str) else log.get("message", "")
                    if "Table:" in msg or "table:" in msg:
                        parts = msg.split(":")
                        if len(parts) >= 2:
                            table_name = parts[1].strip().split()[0]
                            break

        if not table_name:
            raise HTTPException(
                status_code=404,
                detail="Table name not found in execution metadata.",
            )
    finally:
        db.close()

    results = data_service.get_data(table_name, limit, offset)

    return {
        "execution_id": execution_id,
        "table_name": table_name,
        "results": results,
        "limit": limit,
        "offset": offset,
    }


@router.get("/load-ids")
async def load_ids_from_file(
    file_name: str = "", limit: Optional[int] = None, offset: int = 0
):
    """
    Load IDs from a text file in ./data directory (moved from scripts)
    """
    # Since we deleted scripts folder, let's load from data folder instead
    base_dir = "./data"
    file_path = os.path.join(base_dir, file_name)

    if (
        ".." in file_name
        or "/" in file_name
        or not file_name.endswith(ALLOWED_ID_FILE_EXTENSIONS)
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid file name. Use simple filename only (no paths)",
        )

    if not os.path.exists(file_path):
        raise HTTPException(
            status_code=404,
            detail=f"File not found: {file_name}. Place file in ./data/ directory",
        )

    try:
        with open(file_path, "r", encoding="utf-8") as f:
            content = f.read()

        all_ids = [line.strip() for line in content.split("\n") if line.strip()]
        total_ids = len(all_ids)

        if limit:
            ids = all_ids[offset : offset + limit]
        else:
            ids = all_ids[offset:]

        return {
            "ids": ids,
            "total": total_ids,
            "loaded": len(ids),
            "offset": offset,
            "file_name": file_name,
            "file_path": file_path,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read file: {str(e)}")


@router.post("/load-ids")
async def load_ids_from_file_post(request: dict):
    """
    Load IDs from a text file (POST method)
    """
    file_name = request.get("file_name", "zalo_oa_ids.txt")
    limit = request.get("limit")
    offset = request.get("offset", 0)

    return await load_ids_from_file(file_name=file_name, limit=limit, offset=offset)


@router.get("/health")
async def crawl_health():
    """
    Health check for Crawl module
    """
    try:
        from app.tasks.broker import REDIS_URL
        import redis
        client = redis.from_url(REDIS_URL)
        client.ping()
        taskiq_status = "connected"
    except Exception as e:
        taskiq_status = f"error: {str(e)}"

    return {
        "service": "Crawler API",
        "status": "healthy",
        "taskiq": taskiq_status,
        "proxy_rotation": {
            "enabled": proxy_manager.enabled,
            "total_proxies": proxy_manager.total_proxies,
            "active_proxies": proxy_manager.active_proxies,
        },
    }


@router.get("/proxy/stats")
async def get_proxy_stats():
    """Get proxy pool statistics"""
    return proxy_manager.get_stats()


@router.post("/proxy/reload")
async def reload_proxies(request: dict = None):
    """Reload proxy list at runtime"""
    if request and request.get("proxies"):
        proxy_manager.load_from_list(request["proxies"])
    elif request and request.get("file"):
        file_name = request["file"]
        if os.path.basename(file_name) != file_name or file_name.startswith("."):
            raise HTTPException(
                status_code=400,
                detail="Invalid file name. Use a simple filename inside ./data",
            )
        proxy_manager.load_from_file(os.path.join("./data", file_name))
    else:
        proxy_manager.load_from_env()

    if request and "enable" in request:
        if request["enable"]:
            proxy_manager.enable()
        else:
            proxy_manager.disable()

    return proxy_manager.get_stats()


@router.post("/crawl/batch-auto")
async def crawl_batch_auto(request: BatchAutoRequest):
    """
    Auto-crawl next pending batch from database queue
    """
    table_name = request.table_name
    batch_size = request.batch_size
    url_pattern = request.url_pattern
    selectors = request.selectors
    enrich_google = request.enrich_google
    enrich_website = request.enrich_website
    max_concurrent = request.max_concurrent
    wait_after = request.wait_after
    timeout = request.timeout
    use_proxy_rotation = request.use_proxy_rotation

    db = SessionLocal()
    try:
        # Must exceed the broker redelivery window, or a slow-but-alive batch is
        # handed out a second time.
        stale_cutoff = datetime.utcnow() - timedelta(minutes=BATCH_STALE_MINUTES)
        recovered = db.execute(
            text("""
            UPDATE crawl_queue
            SET status = 'pending',
                execution_id = NULL,
                started_at = NULL,
                retry_count = retry_count + 1
            WHERE status = 'processing'
              AND started_at < :cutoff
        """),
            {"cutoff": stale_cutoff},
        ).rowcount
        if recovered:
            logger.warning(
                f"[batch-auto] Recovered {recovered} stuck items back to pending"
            )
        db.commit()

        execution_id = str(uuid.uuid4())

        # Claim atomically in one statement: concurrent callers (N8N retries,
        # overlapping cron) can't both grab the same rows or start two batches.
        # The outer `status = 'pending'` matters on Postgres: a blocked concurrent
        # UPDATE re-checks it on the locked row (subqueries are not re-run).
        claimed = db.execute(
            text("""
            UPDATE crawl_queue
            SET status = 'processing',
                execution_id = :exec_id,
                started_at = CURRENT_TIMESTAMP
            WHERE id IN (
                SELECT id FROM crawl_queue
                WHERE status = 'pending'
                ORDER BY batch_number, id
                LIMIT :batch_size
            )
            AND status = 'pending'
            AND NOT EXISTS (
                SELECT 1 FROM crawl_queue WHERE status = 'processing'
            )
        """),
            {"exec_id": execution_id, "batch_size": batch_size},
        ).rowcount
        db.commit()

        if not claimed:
            processing_count = db.execute(
                text("SELECT COUNT(*) FROM crawl_queue WHERE status = 'processing'")
            ).scalar()
            if processing_count:
                return {
                    "status": "processing",
                    "message": f"A batch is still running ({processing_count} items processing). Skipping.",
                    "processing_count": processing_count,
                }
            return {
                "status": "completed",
                "message": "All batches have been processed",
                "total_ids": db.execute(text("SELECT COUNT(*) FROM crawl_queue")).scalar(),
                "completed": db.execute(text("SELECT COUNT(*) FROM crawl_queue WHERE status = 'completed'")).scalar(),
                "failed": db.execute(text("SELECT COUNT(*) FROM crawl_queue WHERE status = 'failed'")).scalar(),
            }

        rows = db.execute(
            text("""
            SELECT zalo_oa_id, batch_number
            FROM crawl_queue
            WHERE execution_id = :exec_id
            ORDER BY batch_number, id
        """),
            {"exec_id": execution_id},
        ).fetchall()
        ids = [row[0] for row in rows]
        batch_number = rows[0][1]

        db.execute(
            text("""
            UPDATE batch_progress
            SET current_batch = :batch_num,
                last_updated = CURRENT_TIMESTAMP
            WHERE table_name = :table_name
        """),
            {"batch_num": batch_number, "table_name": table_name},
        )
        db.commit()

        urls = [url_pattern.replace("{id}", str(id_val)) for id_val in ids]

        if selectors is None:
            selectors = {
                "company_name": [
                    "h1",
                    ".main__name",
                    "h1.main__name",
                    ".oa-name",
                    ".profile-name",
                    "meta[property='og:title']",
                    "title",
                ],
                "business_type": [".main__profile-type", ".profile-type"],
                "phone": [
                    ".profile__list-item a[href^='tel:']",
                    "a[href^='tel:']",
                    ".za-profile-phone a",
                ],
                "website": [
                    ".profile__list-item a[href^='http']:not([href^='tel:'])",
                    ".profile__list-item a[href^='https']",
                    "a[href^='http']:not([href^='tel:'])",
                ],
                "description": [
                    "div.profile__description",
                    ".description",
                    "meta[property='og:description']",
                ],
                "zalo_link": ["meta[property='og:url']", "link[rel='canonical']"],
            }

        crawl_config = {
            "table_name": table_name,
            "url_pattern": url_pattern,
            "ids": ids,
            "selectors": selectors,
            "extraction_strategy": "lxml",
            "enrich_website": enrich_website,
            "enrich_google": enrich_google,
            "batch_size": batch_size,
            "max_concurrent": max_concurrent,
            "wait_after": wait_after,
            "extract_emails": True,
            "extract_phones": True,
            "use_llm": False,
            "timeout": timeout,
            "use_proxy_rotation": use_proxy_rotation,
        }

        execution = Execution(
            id=execution_id,
            status="queued",
            logs=[
                {
                    "message": f"Batch {batch_number} queued with {len(ids)} IDs",
                    "metadata": {"batch_number": batch_number},
                }
            ],
            started_at=datetime.utcnow(),
        )
        db.add(execution)
        db.commit()

        try:
            task = await run_dynamic_batch_crawl_task.kiq(
                exec_id=execution_id,
                urls=urls,
                ids=ids,
                crawl_config=crawl_config,
                batch_size=batch_size,
                max_concurrent=max_concurrent,
            )
        except Exception as e:
            # Release the claim, otherwise the queue is blocked until stale recovery
            db.rollback()
            db.execute(
                text("""
                UPDATE crawl_queue
                SET status = 'pending', execution_id = NULL, started_at = NULL
                WHERE execution_id = :exec_id
            """),
                {"exec_id": execution_id},
            )
            execution.status = "failed"
            execution.error = f"Failed to queue task: {e}"
            db.commit()
            raise

        progress = db.execute(
            text("""
            SELECT
                total_ids,
                total_batches,
                completed_batches,
                failed_batches,
                current_batch
            FROM batch_progress
            WHERE table_name = :table_name
        """),
            {"table_name": table_name},
        ).fetchone()

        try:
            execution = db.query(Execution).filter(Execution.id == execution_id).first()
            if execution:
                execution.task_id = task.task_id
                db.commit()
        except Exception:
            pass

        return {
            "status": "started",
            "execution_id": execution_id,
            "batch_number": batch_number,
            "ids_count": len(ids),
            "taskiq_task_id": task.task_id,
            "progress": {
                "current_batch": batch_number,
                "total_batches": progress[1] if progress else 0,
                "completed_batches": progress[2] if progress else 0,
                "failed_batches": progress[3] if progress else 0,
                "progress_percent": round(
                    (progress[2] / progress[1] * 100)
                    if progress and progress[1] > 0
                    else 0,
                    1,
                ),
            },
        }

    except Exception as e:
        db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to start batch crawl: {str(e)}"
        )
    finally:
        db.close()


@router.post("/update-queue-status/{execution_id}")
def update_queue_status(execution_id: str, table_name: str = "crawled_data"):
    """
    Update queue status after batch completion
    """
    # Idempotent: the worker already does this on completion, so a second call
    # (e.g. from N8N) must not count the batch twice.
    _update_queue_tables(execution_id, table_name, success=True)

    db = SessionLocal()
    try:
        progress = db.execute(
            text("""
            SELECT
                total_ids,
                total_batches,
                completed_batches,
                failed_batches
            FROM batch_progress
            WHERE table_name = :table_name
        """),
            {"table_name": table_name},
        ).fetchone()

        return {
            "status": "success",
            "execution_id": execution_id,
            "progress": {
                "total_ids": progress[0] if progress else 0,
                "total_batches": progress[1] if progress else 0,
                "completed_batches": progress[2] if progress else 0,
                "failed_batches": progress[3] if progress else 0,
                "progress_percent": round(
                    (progress[2] / progress[1] * 100)
                    if progress and progress[1] > 0
                    else 0,
                    1,
                ),
            },
        }

    except Exception as e:
        db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to update queue status: {str(e)}"
        )
    finally:
        db.close()
