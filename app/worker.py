# app/worker.py
import os
import asyncio
from datetime import datetime
from typing import List, Dict, Any, Optional
import redis

from app.tasks.broker import broker
from taskiq import TaskiqDepends
from app.tasks.dependencies import get_browser_service, get_httpx_client, get_data_service
from app.engine.crawl import crawl_url, crawl_list_page, download_url, parse_html_content
from app.database.models import Execution, SessionLocal
from app.database.data_service import DataService

# Redis URL for PubSub (for live logs streaming)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

def update_execution_status(exec_id, status, error=None, logs=None):
    db = SessionLocal()
    try:
        execution = db.query(Execution).filter(Execution.id == exec_id).first()
        if execution:
            execution.status = status
            if error:
                execution.error = str(error)
            if logs:
                execution.logs = logs
            if status in ["completed", "failed"]:
                execution.completed_at = datetime.utcnow()
            db.commit()
    except Exception as e:
        print(f"Error updating DB for execution {exec_id}: {e}")
    finally:
        db.close()


@broker.task
async def run_simple_crawl_task(
    exec_id: str,
    url: str,
    crawl_config: dict,
) -> dict:
    """
    Simplified crawl task using Taskiq
    """
    print(f"[Taskiq] Starting simple crawl: {exec_id} for {url}")
    update_execution_status(exec_id, "running")
    collected_logs = []
    redis_client = redis.from_url(REDIS_URL, decode_responses=True)

    def log(msg):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)
        try:
            redis_client.publish(f"logs:{exec_id}", msg)
        except Exception as e:
            print(f"Redis Publish Error: {e}")

    try:
        os.environ["CELERY_WORKER_RUNNING"] = "true"  # for compatibility
        from app.engine.utils.health_monitor import health_monitor

        # Initial health check
        await health_monitor.check_health()
        log("Health check: OK")

        log(f"Fetching: {url}")
        data = await crawl_url(url=url, config=crawl_config, execution_id=exec_id)
        log(f"Extracted {len(data)} fields")

        # Final health check
        await health_monitor.check_health()
        log("Completed successfully")

        update_execution_status(exec_id, "completed", logs=collected_logs)
        return {"status": "success", "data": data, "logs_count": len(collected_logs)}

    except Exception as e:
        import traceback
        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Taskiq] Error execution {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)
        raise e


@broker.task
async def run_list_crawl_task(
    exec_id: str,
    url: str,
    link_selector_config: dict,
    wait_after: int = 0
) -> dict:
    """
    Crawl list page to extract URLs
    """
    print(f"[Taskiq] Starting list crawl: {exec_id} for {url}")
    update_execution_status(exec_id, "running")

    try:
        urls = await crawl_list_page(
            url=url, link_selector_config=link_selector_config, wait_after=wait_after
        )
        update_execution_status(exec_id, "completed")
        return {"status": "success", "urls": urls, "count": len(urls)}

    except Exception as e:
        import traceback
        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Taskiq] List crawl error {exec_id}: {err_msg}")
        update_execution_status(exec_id, "failed", error=err_msg)
        raise e


@broker.task
async def run_batch_crawl_task(
    exec_id: str,
    urls: list,
    crawl_config: dict,
    max_concurrent: int = 5
) -> dict:
    """
    Crawl multiple URLs in parallel using asyncio Semaphores
    """
    print(f"[Taskiq] Starting batch crawl: {exec_id} for {len(urls)} URLs")
    update_execution_status(exec_id, "running")
    collected_logs = []

    def log(msg):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)

    async def _run():
        semaphore = asyncio.Semaphore(max_concurrent)

        async def crawl_with_semaphore(url, idx):
            async with semaphore:
                log(f"[{idx + 1}/{len(urls)}] Crawling: {url}")
                try:
                    data = await crawl_url(
                        url=url, config=crawl_config, execution_id=f"{exec_id}_{idx}"
                    )
                    log(f"[{idx + 1}/{len(urls)}] Success: {url}")
                    return {"url": url, "status": "success", "data": data}
                except Exception as e:
                    log(f"[{idx + 1}/{len(urls)}] Error: {url} - {str(e)}")
                    return {"url": url, "status": "error", "error": str(e)}

        tasks = [crawl_with_semaphore(url, idx) for idx, url in enumerate(urls)]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return results

    try:
        results = await _run()
        success_count = sum(
            1 for r in results if isinstance(r, dict) and r.get("status") == "success"
        )
        error_count = len(results) - success_count

        log(f"Batch complete: {success_count} success, {error_count} errors")
        update_execution_status(exec_id, "completed", logs=collected_logs)

        return {
            "status": "success",
            "total": len(urls),
            "success": success_count,
            "errors": error_count,
            "results": results,
        }

    except Exception as e:
        import traceback
        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Taskiq] Batch crawl error {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)
        raise e


@broker.task
async def run_dynamic_batch_crawl_task(
    exec_id: str,
    urls: list,
    ids: list,
    crawl_config: dict,
    batch_size: int = 100,
    max_concurrent: int = 5,
    flush_size: int = 20,
    stage: str = "all",  # "all", "download", "extract"
    data_service: DataService = TaskiqDepends(get_data_service),
) -> dict:
    """
    Crawl multiple URLs in batches.

    Stages:
        - "download": Only fetch and store raw HTML to disk (Stage 1).
        - "extract": Only parse previously downloaded HTML (Stage 2).
        - "all": Run both stages sequentially (default, backward compatible).
    """
    print(f"[Taskiq] Starting batch crawl (stage={stage}): {exec_id} for {len(urls)} URLs")
    update_execution_status(exec_id, "running")
    collected_logs = []
    table_name = crawl_config.get("table_name", "crawled_data")

    def log(msg):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)

    async def _run():
        batches = []
        for i in range(0, len(urls), batch_size):
            batch_urls = urls[i : i + batch_size]
            batch_ids = ids[i : i + batch_size]
            batches.append((batch_urls, batch_ids))

        log(f"Split {len(urls)} URLs into {len(batches)} batches (batch_size={batch_size})")

        total_success = 0
        total_errors = 0

        # =============================================
        # Stage 1: Download raw HTML to disk
        # =============================================
        if stage in ("all", "download"):
            log(f"[Stage 1] Downloading {len(urls)} pages to disk...")

            for batch_idx, (batch_urls, batch_ids) in enumerate(batches):
                log(f"[Stage 1] Batch {batch_idx + 1}/{len(batches)} ({len(batch_urls)} URLs)")
                semaphore = asyncio.Semaphore(max_concurrent)

                async def download_one(url, idx_in_batch):
                    async with semaphore:
                        overall_idx = batch_idx * batch_size + idx_in_batch + 1
                        max_retries = 3
                        retry_delay = 2

                        for attempt in range(max_retries):
                            try:
                                path = await asyncio.wait_for(
                                    download_url(
                                        url=url,
                                        config=crawl_config,
                                        execution_id=exec_id,
                                        data_service=data_service,
                                    ),
                                    timeout=120,
                                )
                                log(f"[Stage 1] [{overall_idx}/{len(urls)}] Saved: {url}")
                                return {"status": "success", "url": url, "path": path}
                            except Exception as e:
                                if attempt == max_retries - 1:
                                    log(f"[Stage 1] [{overall_idx}/{len(urls)}] Failed: {url} - {e}")
                                    return {"status": "error", "url": url, "error": str(e)}
                                wait_time = retry_delay * (2 ** attempt)
                                log(f"[Stage 1] [{overall_idx}/{len(urls)}] Retry {attempt + 1}/{max_retries} in {wait_time}s...")
                                await asyncio.sleep(wait_time)

                tasks = [
                    download_one(url, idx)
                    for idx, (url, _) in enumerate(zip(batch_urls, batch_ids))
                ]
                batch_results = await asyncio.gather(*tasks, return_exceptions=True)

                batch_success = sum(
                    1 for r in batch_results if isinstance(r, dict) and r.get("status") == "success"
                )
                total_success += batch_success
                total_errors += len(batch_results) - batch_success

                log(f"[Stage 1] Batch {batch_idx + 1}/{len(batches)}: {batch_success} ok, {len(batch_results) - batch_success} errors")
                if batch_idx < len(batches) - 1:
                    await asyncio.sleep(1)

            log(f"[Stage 1] Download complete: {total_success}/{len(urls)} saved")

            # Restart browser between stages
            try:
                from app.engine.crawl import browser_service
                await browser_service.restart()
                log("[Stage 1] Browser restarted")
            except Exception as e:
                log(f"[Stage 1] Browser restart failed (non-critical): {e}")

            if stage == "download":
                return {
                    "stage": "download",
                    "total": len(urls),
                    "success": total_success,
                    "errors": total_errors,
                    "table_name": table_name,
                }

        # =============================================
        # Stage 2: Extract data from saved HTML files
        # =============================================
        if stage in ("all", "extract"):
            log(f"[Stage 2] Extracting data from raw HTML for execution {exec_id}...")

            pending_pages = data_service.get_pending_raw_pages(exec_id, limit=10000)
            if not pending_pages:
                log("[Stage 2] No pending raw pages found. Skipping extraction.")
            else:
                log(f"[Stage 2] Found {len(pending_pages)} pending pages to extract")

                # Buffer for bulk insert
                result_buffer = []
                buffer_lock = asyncio.Lock()
                extract_success = 0
                extract_errors = 0

                async def flush_buffer():
                    nonlocal result_buffer
                    rows_to_insert = []
                    async with buffer_lock:
                        if result_buffer:
                            rows_to_insert = list(result_buffer)
                            result_buffer.clear()

                    if rows_to_insert:
                        try:
                            inserted = data_service.bulk_insert_data(table_name, rows_to_insert)
                            log(f"[Stage 2] Bulk inserted {inserted} rows into {table_name}")
                        except Exception as e:
                            log(f"[Stage 2] Bulk insert failed, falling back to single upsert: {e}")
                            for row in rows_to_insert:
                                try:
                                    data_service.insert_data(table_name, row)
                                except Exception as inner_e:
                                    log(f"[Stage 2] Single upsert failed: {inner_e}")

                for page in pending_pages:
                    try:
                        with open(page["storage_path"], "r", encoding="utf-8") as f:
                            html = f.read()

                        data = await parse_html_content(
                            html=html,
                            url=page["url"],
                            config=crawl_config,
                        )

                        should_flush = False
                        async with buffer_lock:
                            result_buffer.append(data)
                            if len(result_buffer) >= flush_size:
                                should_flush = True
                        if should_flush:
                            await flush_buffer()

                        data_service.mark_raw_page_processed(page["id"])
                        extract_success += 1
                    except Exception as e:
                        data_service.mark_raw_page_processed(page["id"], error=str(e))
                        extract_errors += 1
                        log(f"[Stage 2] Failed to extract {page['url']}: {e}")

                # Flush remaining
                await flush_buffer()
                log(f"[Stage 2] Extraction complete: {extract_success} ok, {extract_errors} errors")

                if stage == "extract":
                    total_success = extract_success
                    total_errors = extract_errors

        log(f"All stages complete: {total_success} success, {total_errors} errors")
        log(f"Data saved to table: {table_name}")

        return {
            "stage": stage,
            "total": len(urls),
            "success": total_success,
            "errors": total_errors,
            "table_name": table_name,
        }

    try:
        result = await _run()
        update_execution_status(exec_id, "completed", logs=collected_logs)

        # Update DB tables directly
        try:
            from sqlalchemy import text
            db = SessionLocal()
            db.execute(
                text("""
                UPDATE crawl_queue
                SET status = 'completed',
                    completed_at = CURRENT_TIMESTAMP
                WHERE execution_id = :exec_id
                """),
                {"exec_id": exec_id},
            )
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
            print(f"[Taskiq] Updated crawl_queue to 'completed' for exec_id={exec_id}")
        except Exception as queue_err:
            print(f"[Taskiq] Warning: Failed to update crawl_queue: {queue_err}")
        finally:
            db.close()

        return {"status": "success", **result, "logs_count": len(collected_logs)}

    except Exception as e:
        import traceback
        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Taskiq] Dynamic batch crawl error {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)

        try:
            from sqlalchemy import text
            db = SessionLocal()
            db.execute(
                text("""
                UPDATE crawl_queue
                SET status = 'failed',
                    completed_at = CURRENT_TIMESTAMP
                WHERE execution_id = :exec_id
                """),
                {"exec_id": exec_id},
            )
            db.execute(
                text("""
                UPDATE batch_progress
                SET failed_batches = failed_batches + 1,
                    last_updated = CURRENT_TIMESTAMP
                WHERE table_name = :table_name
                """),
                {"table_name": table_name},
            )
            db.commit()
        except Exception:
            pass
        finally:
            db.close()
        raise e
