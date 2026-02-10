"""
N8N Integration Router
Endpoints for N8N workflows to trigger crawls and check status
"""
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import List, Dict, Any, Optional
from app.worker import run_dynamic_batch_crawl_task
from app.database.models import Execution, SessionLocal
from datetime import datetime
import uuid

router = APIRouter()


class SchemaField(BaseModel):
    name: str
    type: str = "String"


class DynamicCrawlRequest(BaseModel):
    """
    Dynamic crawl request with flexible schema and selectors
    """
    table_name: str
    schema_def: List[SchemaField]
    url_pattern: str  # Pattern with {id} placeholder
    ids: List[str]  # List of IDs to crawl

    # Optional selector configuration
    selectors: Optional[Dict[str, Any]] = None

    # Optional extraction flags
    extract_emails: bool = False
    extract_phones: bool = False
    use_llm: bool = False
    llm_prompt: Optional[str] = None  # Custom LLM prompt for extraction

    # Optional crawl settings
    batch_size: int = 50
    max_concurrent: int = 5
    wait_after: int = 0
    timeout: int = 60

    # Optional workflow metadata
    workflow_id: Optional[str] = None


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
        "selectors": request.selectors or {},
        "extract_emails": request.extract_emails,
        "extract_phones": request.extract_phones,
        "use_llm": request.use_llm,
        "schema_def": [{"name": f.name, "type": f.type} for f in request.schema_def],
        "wait_after": request.wait_after,
        "timeout": request.timeout,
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
            status="queued"
        )

        # Add initial log entry with metadata
        execution.logs = [{
            "timestamp": datetime.utcnow().isoformat(),
            "level": "info",
            "message": f"Started crawl for table {request.table_name}",
            "metadata": {
                "table_name": request.table_name,
                "url_pattern": request.url_pattern,
                "total_urls": len(request.ids),
                "batch_size": request.batch_size,
                "max_concurrent": request.max_concurrent
            }
        }]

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
                request.max_concurrent
            ],
            queue="batch_crawls"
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
        "table_name": request.table_name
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
            "created_at": execution.started_at.isoformat() if execution.started_at else None,
            "completed_at": execution.completed_at.isoformat() if execution.completed_at else None,
            "error": execution.error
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
                detail="Table name not found in execution metadata. Execution may be from old format or incomplete."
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
        "offset": offset
    }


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
        "endpoints": {
            "crawl": "/n8n/crawl/dynamic",
            "status": "/n8n/status/{execution_id}",
            "results": "/n8n/results/{execution_id}"
        }
    }
