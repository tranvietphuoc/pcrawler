"""
N8N Integration Router
Endpoints for N8N workflows to trigger crawls and check status
"""

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import List, Dict, Any, Optional
from app.worker import run_dynamic_batch_crawl_task
from app.database.models import Execution, SessionLocal
from app.engine.utils.proxy_manager import proxy_manager
from datetime import datetime
import uuid
import logging

logger = logging.getLogger(__name__)

router = APIRouter()


class SchemaField(BaseModel):
    name: str
    type: str = "String"


class DynamicCrawlRequest(BaseModel):
    """
    Dynamic crawl request with flexible schema and selectors
    """

    table_name: str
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
    extraction_strategy: str = "lxml"  # lxml, crawl4ai, regex, smart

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


@router.post("/crawl/dynamic")
async def start_dynamic_crawl(request: DynamicCrawlRequest):
    """
    Start a dynamic crawl with custom schema and selectors

    Example:
    {
        "table_name": "zalo_oa_companies",
        "schema_def": [
            {"name": "company_name", "type": "String"},
            {"name": "phone", "type": "String"}
        ],
        "url_pattern": "https://oa.zalo.me/{id}",
        "ids": ["1967905539750115938", "..."],
        "selectors": {
            "company_name": ["h1.profile-name", ".oa-name"],
            "phone": ["a[href^='tel:']"]
        },
        "extract_phones": true,
        "batch_size": 100,
        "max_concurrent": 5,
        "timeout": 90
    }
    """
    # Generate execution ID
    execution_id = str(uuid.uuid4())

    # Build crawl config
    crawl_config = {
        "table_name": request.table_name,  # ⭐ IMPORTANT: Must include table_name
        "strategy": "auto",
        "extraction_strategy": request.extraction_strategy,  # lxml, crawl4ai, regex, smart
        "selectors": request.selectors or {},
        "extract_emails": request.extract_emails,
        "extract_phones": request.extract_phones,
        "use_llm": request.use_llm,
        "enrich_website": request.enrich_website,  # NEW: Enrich from website
        "enrich_google": request.enrich_google,  # NEW: Google search enrich
        "schema_def": [
            {"name": f.name, "type": f.type} for f in (request.schema_def or [])
        ],
        "wait_after": request.wait_after,
        "timeout": request.timeout,
        "use_proxy_rotation": request.use_proxy_rotation,
    }

    # Add LLM prompt if provided
    if request.llm_prompt:
        crawl_config["llm_prompt"] = request.llm_prompt

    # Create execution record in database
    db = SessionLocal()
    try:
        execution = Execution(
            id=execution_id,
            workflow_id=request.workflow_id or "n8n-dynamic-crawl",
            status="queued",
        )

        # Add initial log entry with metadata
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

    # Build full URLs from pattern and IDs
    urls = [request.url_pattern.replace("{id}", str(id_val)) for id_val in request.ids]

    # Queue celery task
    try:
        run_dynamic_batch_crawl_task.apply_async(
            args=[
                execution_id,
                urls,
                request.ids,
                crawl_config,
                request.batch_size,
                request.max_concurrent,
            ],
            queue="batch_crawls",
        )
    except Exception as e:
        # Update execution as failed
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
        "status_url": f"/n8n/status/{execution_id}",
        "table_name": request.table_name,
    }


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

        # Extract metadata from logs
        # Handle both old format (list of strings) and new format (list of dicts)
        metadata = {}
        if execution.logs and len(execution.logs) > 0:
            first_log = execution.logs[0]

            # New format: dict with metadata
            if isinstance(first_log, dict):
                metadata = first_log.get("metadata", {})
            # Old format: just strings, no metadata available
            # Will use default values below

        # Get values from metadata (with defaults)
        table_name = metadata.get("table_name")
        url_pattern = metadata.get("url_pattern")
        total_urls = metadata.get("total_urls", 0)

        # Calculate progress from logs (count success/error messages)
        processed_urls = 0
        successful_urls = 0
        failed_urls = 0

        for log in execution.logs:
            # Handle both string logs and dict logs
            msg = log if isinstance(log, str) else log.get("message", "")

            if "✅ Saved to" in msg or "success" in msg.lower():
                successful_urls += 1
            elif "❌ Failed" in msg or "error" in msg.lower():
                failed_urls += 1

        processed_urls = successful_urls + failed_urls

        # Calculate progress percentage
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
            "created_at": execution.started_at.isoformat()
            if execution.started_at
            else None,
            "completed_at": execution.completed_at.isoformat()
            if execution.completed_at
            else None,
            "error": execution.error,
        }
    finally:
        db.close()


@router.get("/results/{execution_id}")
async def get_crawl_results(execution_id: str, limit: int = 100, offset: int = 0):
    """
    Get crawl results from the execution's table
    """
    from app.database.data_service import DataService
    from app.database.models import DATABASE_URL

    # Get execution to find table name
    db = SessionLocal()
    try:
        execution = db.query(Execution).filter(Execution.id == execution_id).first()
        if not execution:
            raise HTTPException(status_code=404, detail="Execution not found")

        # Extract table_name from logs metadata
        # Handle both old format (strings) and new format (dicts)
        table_name = None
        if execution.logs and len(execution.logs) > 0:
            first_log = execution.logs[0]

            # New format: dict with metadata
            if isinstance(first_log, dict):
                metadata = first_log.get("metadata", {})
                table_name = metadata.get("table_name")
            # Old format: try to extract from string messages
            else:
                # Look for "Table: xxx" pattern in logs
                for log in execution.logs:
                    msg = log if isinstance(log, str) else log.get("message", "")
                    if "Table:" in msg or "table:" in msg:
                        # Extract table name from "Table: table_name"
                        parts = msg.split(":")
                        if len(parts) >= 2:
                            table_name = parts[1].strip().split()[0]
                            break

        if not table_name:
            raise HTTPException(
                status_code=404,
                detail="Table name not found in execution metadata. Execution may be from old format or incomplete.",
            )
    finally:
        db.close()

    # Get data from table
    data_service = DataService(DATABASE_URL)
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
    Load IDs from a text file in ./scripts/examples directory

    File format: One ID per line

    Example:
        GET /n8n/load-ids?file_name=zalo_oa_ids.txt&limit=100

    Returns:
        {
            "ids": ["123", "456", ...],
            "total": 1000,
            "loaded": 100,
            "offset": 0,
            "file_name": "zalo_oa_ids.txt"
        }
    """
    import os

    # Base directory (mapped to N8N's /home/node/.n8n-files)
    base_dir = "/app/scripts/examples"
    file_path = os.path.join(base_dir, file_name)

    # Security: Prevent directory traversal
    if ".." in file_name or "/" in file_name:
        raise HTTPException(
            status_code=400,
            detail="Invalid file name. Use simple filename only (no paths)",
        )

    # Check if file exists
    if not os.path.exists(file_path):
        raise HTTPException(
            status_code=404,
            detail=f"File not found: {file_name}. Place file in ./scripts/examples/ directory",
        )

    try:
        # Read file
        with open(file_path, "r", encoding="utf-8") as f:
            content = f.read()

        # Parse IDs (one per line)
        all_ids = [line.strip() for line in content.split("\n") if line.strip()]

        total_ids = len(all_ids)

        # Apply offset and limit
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
    Load IDs from a text file (POST method for N8N JSON body)

    Request body (JSON):
        {
            "file_name": "zalo_oa_ids.txt",
            "limit": 100,
            "offset": 0
        }

    Returns:
        {
            "ids": ["123", "456", ...],
            "total": 1000,
            "loaded": 100
        }
    """
    file_name = request.get("file_name", "zalo_oa_ids.txt")
    limit = request.get("limit")
    offset = request.get("offset", 0)

    # Reuse GET endpoint logic
    return await load_ids_from_file(file_name=file_name, limit=limit, offset=offset)


@router.get("/health")
async def n8n_health():
    """
    Health check for N8N integration
    """
    from app.tasks.celery_app import celery_app

    # Check Celery connection
    try:
        celery_app.control.inspect().stats()
        celery_status = "connected"
    except Exception as e:
        celery_status = f"error: {str(e)}"

    return {
        "service": "N8N Integration",
        "status": "healthy",
        "celery": celery_status,
        "proxy_rotation": {
            "enabled": proxy_manager.enabled,
            "total_proxies": proxy_manager.total_proxies,
            "active_proxies": proxy_manager.active_proxies,
        },
        "endpoints": {
            "crawl": "/n8n/crawl/dynamic",
            "crawl_batch_auto": "/n8n/crawl/batch-auto",
            "status": "/n8n/status/{execution_id}",
            "results": "/n8n/results/{execution_id}",
            "proxy_stats": "/n8n/proxy/stats",
        },
    }


@router.get("/proxy/stats")
async def get_proxy_stats():
    """Get proxy pool statistics and health info"""
    return proxy_manager.get_stats()


@router.post("/proxy/reload")
async def reload_proxies(request: dict = None):
    """
    Reload proxy list at runtime.

    Body (optional):
        {
            "proxies": ["http://p1:8080", "socks5://user:pass@p2:1080"],
            "file": "/app/config/proxies.txt",
            "enable": true
        }
    """
    if request and request.get("proxies"):
        proxy_manager.load_from_list(request["proxies"])
    elif request and request.get("file"):
        proxy_manager.load_from_file(request["file"])
    else:
        proxy_manager.load_from_env()

    if request and "enable" in request:
        if request["enable"]:
            proxy_manager.enable()
        else:
            proxy_manager.disable()

    return proxy_manager.get_stats()


class BatchAutoRequest(BaseModel):
    """Request body for batch-auto crawl"""

    table_name: str = "zalo_oa_companies"
    batch_size: int = 200
    url_pattern: str = "https://oa.zalo.me/{id}"
    selectors: Optional[Dict[str, Any]] = None
    enrich_google: bool = True
    enrich_website: bool = True
    max_concurrent: int = 2
    wait_after: int = 3
    timeout: int = 90
    use_proxy_rotation: bool = False


@router.post("/crawl/batch-auto")
async def crawl_batch_auto(request: BatchAutoRequest):
    """
    Auto-crawl next pending batch from database queue.

    No need to pass IDs - API automatically fetches next batch from crawl_queue table.

    Returns:
        - execution_id: Celery task ID
        - batch_number: Current batch number
        - ids_count: Number of IDs in this batch
        - status: "started" or "completed" (if all done)
    """
    from sqlalchemy import text
    from datetime import datetime

    # Extract fields from request model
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
        # Auto-recover stuck batches: reset 'processing' items older than 30 min
        db.execute(
            text("""
            UPDATE crawl_queue
            SET status = 'pending',
                execution_id = NULL,
                started_at = NULL
            WHERE status = 'processing'
              AND started_at < datetime('now', '-30 minutes')
        """)
        )
        recovered = db.execute(text("SELECT changes()")).scalar()
        if recovered and recovered > 0:
            logger.warning(
                f"[batch-auto] Recovered {recovered} stuck items back to pending"
            )
        db.commit()

        # Guard: Don't start new batch if one is already running
        processing_count = db.execute(
            text("SELECT COUNT(*) FROM crawl_queue WHERE status = 'processing'")
        ).scalar()
        if processing_count and processing_count > 0:
            return {
                "status": "processing",
                "message": f"A batch is still running ({processing_count} items processing). Skipping to avoid overlap.",
                "processing_count": processing_count,
            }

        # Get next pending batch
        result = db.execute(
            text("""
            SELECT zalo_oa_id, batch_number, id
            FROM crawl_queue
            WHERE status = 'pending'
            ORDER BY batch_number, id
            LIMIT :batch_size
        """),
            {"batch_size": batch_size},
        )

        rows = result.fetchall()

        if not rows:
            # All batches completed
            return {
                "status": "completed",
                "message": "All batches have been processed",
                "total_ids": db.execute(
                    text("SELECT COUNT(*) FROM crawl_queue")
                ).scalar(),
                "completed": db.execute(
                    text("SELECT COUNT(*) FROM crawl_queue WHERE status = 'completed'")
                ).scalar(),
                "failed": db.execute(
                    text("SELECT COUNT(*) FROM crawl_queue WHERE status = 'failed'")
                ).scalar(),
            }

        # Extract IDs and batch number
        ids = [row[0] for row in rows]
        batch_number = rows[0][1]
        queue_ids = [row[2] for row in rows]

        # Create execution
        execution_id = str(uuid.uuid4())

        # Mark as processing - SQLite compatible version
        placeholders = ", ".join([f":id_{i}" for i in range(len(queue_ids))])
        params = {f"id_{i}": queue_id for i, queue_id in enumerate(queue_ids)}
        params["exec_id"] = execution_id

        db.execute(
            text(f"""
            UPDATE crawl_queue
            SET status = 'processing',
                execution_id = :exec_id,
                started_at = CURRENT_TIMESTAMP
            WHERE id IN ({placeholders})
        """),
            params,
        )

        # Update batch progress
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

        # Prepare urls
        urls = [url_pattern.replace("{id}", str(id_val)) for id_val in ids]

        # Prepare crawl config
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

        # Save execution to database
        execution = Execution(
            id=execution_id,
            status="queued",
            logs=[
                {
                    "message": f"Batch {batch_number} queued with {len(ids)} IDs",
                    "metadata": {"batch_number": batch_number},
                }
            ],
            started_at=datetime.now(),
        )
        db.add(execution)
        db.commit()

        # Start Celery task
        task = run_dynamic_batch_crawl_task.apply_async(
            args=[
                execution_id,
                urls,
                ids,
                crawl_config,
                batch_size,
                max_concurrent,
            ],
            queue="batch_crawls",
        )

        # Get progress stats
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

        return {
            "status": "started",
            "execution_id": execution_id,
            "batch_number": batch_number,
            "ids_count": len(ids),
            "celery_task_id": task.id,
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
async def update_queue_status(execution_id: str, table_name: str = "zalo_oa_companies"):
    """
    Update queue status after batch completion (SQLite-compatible alternative to PostgreSQL node).

    Called by N8N after batch crawl completes.

    Args:
        execution_id: The execution ID to update
        table_name: Table name for progress tracking

    Returns:
        Updated progress stats
    """
    from sqlalchemy import text

    db = SessionLocal()
    try:
        # Update crawl_queue: mark as completed
        db.execute(
            text("""
            UPDATE crawl_queue
            SET status = 'completed',
                completed_at = CURRENT_TIMESTAMP
            WHERE execution_id = :exec_id
        """),
            {"exec_id": execution_id},
        )

        # Update batch_progress: increment completed_batches
        db.execute(
            text("""
            UPDATE batch_progress
            SET completed_batches = completed_batches + 1,
                last_updated = CURRENT_TIMESTAMP
            WHERE table_name = :table_name
        """),
            {"table_name": table_name},
        )

        db.commit()

        # Get updated progress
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
