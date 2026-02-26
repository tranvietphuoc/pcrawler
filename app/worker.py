import os
import asyncio
from app.engine.crawl import crawl_url
from app.database.models import Execution, SessionLocal
from datetime import datetime

# Import celery_app from centralized config
from app.tasks.celery_app import celery_app

# Redis URL for PubSub (not for Celery config)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Bridge logic: Celery runs in sync/thread, Engine runs in async
# We need to run async engine inside sync task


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


# ============================================================================
# Simplified Crawl Task
# ============================================================================


@celery_app.task(bind=True)
def run_simple_crawl_task(self, exec_id: str, url: str, crawl_config: dict):
    """
    Simplified crawl task using direct functions

    This is much simpler and faster than the old approach.
    """
    print(f"[Celery] Starting simple crawl: {exec_id} for {url}")

    # Update status to running
    update_execution_status(exec_id, "running")

    # Store logs
    collected_logs = []

    # Redis for PubSub
    import redis

    redis_client = redis.from_url(REDIS_URL)

    def log(msg):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)
        try:
            redis_client.publish(f"logs:{exec_id}", msg)
        except Exception as e:
            print(f"Redis Publish Error: {e}")

    # Helper to run async crawl
    async def _run():
        os.environ["CELERY_WORKER_RUNNING"] = "true"
        from app.engine.utils.health_monitor import health_monitor

        # Initial health check
        await health_monitor.check_health()
        log("Health check: OK")

        # Use new simple crawl_url function!
        log(f"Fetching: {url}")
        data = await crawl_url(url=url, config=crawl_config, execution_id=exec_id)
        log(f"Extracted {len(data)} fields")

        # Final health check
        await health_monitor.check_health()
        log("Completed successfully")

        return data

    try:
        # Run async loop in sync worker
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        result = loop.run_until_complete(_run())
        loop.close()

        update_execution_status(exec_id, "completed", logs=collected_logs)
        return {"status": "success", "data": result, "logs_count": len(collected_logs)}

    except Exception as e:
        import traceback

        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Celery] Error execution {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)
        raise e


# ============================================================================
# List Page Crawl Task (Phase 1 for Two-Phase Crawl)
# ============================================================================


@celery_app.task(bind=True, max_retries=3)
def run_list_crawl_task(
    self, exec_id: str, url: str, link_selector_config: dict, wait_after: int = 0
):
    """
    Crawl list page to extract URLs

    Used in two-phase crawl pattern:
    - Phase 1: Extract URLs from list pages
    - Phase 2: Crawl each URL for details

    Args:
        exec_id: Execution ID for tracking
        url: List page URL
        link_selector_config: Selector config for extracting links
        wait_after: Wait time after page load (ms)

    Returns:
        List of extracted URLs
    """
    print(f"[Celery] Starting list crawl: {exec_id} for {url}")

    # Update status to running
    update_execution_status(exec_id, "running")

    async def _run():
        from app.engine.crawl import crawl_list_page

        urls = await crawl_list_page(
            url=url, link_selector_config=link_selector_config, wait_after=wait_after
        )

        return urls

    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        urls = loop.run_until_complete(_run())
        loop.close()

        update_execution_status(exec_id, "completed")

        return {"status": "success", "urls": urls, "count": len(urls)}

    except Exception as e:
        import traceback

        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Celery] List crawl error {exec_id}: {err_msg}")
        update_execution_status(exec_id, "failed", error=err_msg)

        # Retry on failure
        raise self.retry(exc=e, countdown=60)  # Retry after 1 minute


# ============================================================================
# Batch Crawl Task (Parallel Crawling)
# ============================================================================


@celery_app.task(bind=True)
def run_batch_crawl_task(
    self, exec_id: str, urls: list, crawl_config: dict, max_concurrent: int = 5
):
    """
    Crawl multiple URLs in parallel

    Args:
        exec_id: Execution ID for tracking
        urls: List of URLs to crawl
        crawl_config: Crawl configuration
        max_concurrent: Max concurrent crawls (default: 5)

    Returns:
        List of results for each URL
    """
    print(f"[Celery] Starting batch crawl: {exec_id} for {len(urls)} URLs")

    # Update status to running
    update_execution_status(exec_id, "running")

    collected_logs = []

    def log(msg):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)

    async def _run():
        from app.engine.crawl import crawl_url
        import asyncio

        results = []
        semaphore = asyncio.Semaphore(max_concurrent)

        async def crawl_with_semaphore(url, idx):
            async with semaphore:
                log(f"[{idx + 1}/{len(urls)}] Crawling: {url}")
                try:
                    data = await crawl_url(
                        url=url, config=crawl_config, execution_id=f"{exec_id}_{idx}"
                    )
                    log(f"[{idx + 1}/{len(urls)}] ✅ Success: {url}")
                    return {"url": url, "status": "success", "data": data}
                except Exception as e:
                    log(f"[{idx + 1}/{len(urls)}] ❌ Error: {url} - {str(e)}")
                    return {"url": url, "status": "error", "error": str(e)}

        # Crawl all URLs concurrently (with semaphore limit)
        tasks = [crawl_with_semaphore(url, idx) for idx, url in enumerate(urls)]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        return results

    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        results = loop.run_until_complete(_run())
        loop.close()

        # Count successes and failures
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
        print(f"[Celery] Batch crawl error {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)
        raise e


# ============================================================================
# Dynamic Batch Crawl Task (With Custom Table Storage)
# ============================================================================


@celery_app.task(bind=True, soft_time_limit=1800, time_limit=2100)
def run_dynamic_batch_crawl_task(
    self,
    exec_id: str,
    urls: list,
    ids: list,
    crawl_config: dict,
    batch_size: int = 100,
    max_concurrent: int = 5,
    flush_size: int = 20,
):
    """
    Crawl multiple URLs in batches và lưu vào table tùy chỉnh

    Performance upgrades:
    - Buffer results and bulk_insert every flush_size rows
    - Retry with exponential backoff
    - httpx or Playwright auto-select via use_browser config

    Args:
        exec_id: Execution ID for tracking
        urls: List of URLs to crawl
        ids: List of IDs corresponding to URLs
        crawl_config: Crawl configuration (bao gồm table_name)
        batch_size: Số URLs mỗi batch
        max_concurrent: Max concurrent crawls per batch
        flush_size: Flush buffer every N rows (default: 20)

    Returns:
        Summary of crawl results
    """
    print(f"[Celery] Starting dynamic batch crawl: {exec_id} for {len(urls)} URLs")

    # Update status to running
    update_execution_status(exec_id, "running")

    collected_logs = []
    table_name = crawl_config.get("table_name", "crawled_data")

    def log(msg):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)

    async def _run():
        from app.engine.crawl import crawl_url
        from app.database.data_service import DataService
        import os
        import asyncio

        # Initialize DataService
        db_url = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")
        data_service = DataService(db_url)

        # Chia URLs thành batches
        batches = []
        for i in range(0, len(urls), batch_size):
            batch_urls = urls[i : i + batch_size]
            batch_ids = ids[i : i + batch_size]
            batches.append((batch_urls, batch_ids))

        log(
            f"Split {len(urls)} URLs into {len(batches)} batches (batch_size={batch_size})"
        )

        total_success = 0
        total_errors = 0

        # Process từng batch
        for batch_idx, (batch_urls, batch_ids) in enumerate(batches):
            log(
                f"Processing batch {batch_idx + 1}/{len(batches)} ({len(batch_urls)} URLs)"
            )

            semaphore = asyncio.Semaphore(max_concurrent)

            # Buffer for bulk insert
            result_buffer = []
            buffer_lock = asyncio.Lock()

            async def flush_buffer():
                """Flush buffered results to DB in bulk"""
                nonlocal result_buffer
                rows_to_insert = []
                async with buffer_lock:
                    if result_buffer:
                        rows_to_insert = list(result_buffer)
                        result_buffer.clear()

                if rows_to_insert:
                    try:
                        inserted = data_service.bulk_insert_data(
                            table_name, rows_to_insert
                        )
                        log(f"💾 Bulk inserted {inserted} rows into {table_name}")
                    except Exception as e:
                        log(f"⚠️ Bulk insert failed, falling back to single upsert: {e}")
                        # Fallback: try to insert/upsert one by one
                        for row in rows_to_insert:
                            try:
                                data_service.insert_data(table_name, row)
                            except Exception as inner_e:
                                log(
                                    f"❌ Single upsert failed for {row.get('source_url', 'unknown')}: {inner_e}"
                                )

            async def crawl_and_buffer(url, url_id, idx_in_batch):
                async with semaphore:
                    overall_idx = batch_idx * batch_size + idx_in_batch + 1
                    log(f"[{overall_idx}/{len(urls)}] Crawling: {url}")

                    # Retry logic - 3 attempts với exponential backoff
                    max_retries = 3
                    retry_delay = 2  # seconds

                    for attempt in range(max_retries):
                        try:
                            # Per-URL timeout: 2 min max (includes fetch + enrich)
                            data = await asyncio.wait_for(
                                crawl_url(
                                    url=url,
                                    config=crawl_config,
                                    execution_id=f"{exec_id}_{overall_idx}",
                                    table_name=table_name,
                                ),
                                timeout=120,
                            )

                            # Thêm metadata
                            data["source_url"] = url
                            # data["id"] = url_id  # Let DB use auto-increment ID
                            data["crawled_at"] = datetime.utcnow().isoformat()

                            # Buffer instead of direct insert
                            should_flush = False
                            async with buffer_lock:
                                result_buffer.append(data)
                                # Check if buffer is full
                                if len(result_buffer) >= flush_size:
                                    should_flush = True

                            # Flush outside the lock to prevent asyncio.Lock deadlock
                            if should_flush:
                                await flush_buffer()

                            log(f"[{overall_idx}/{len(urls)}] ✅ Buffered: {url}")
                            return {"status": "success", "url": url}

                        except Exception as e:
                            error_msg = str(e)
                            is_last_attempt = attempt == max_retries - 1

                            if is_last_attempt:
                                log(
                                    f"[{overall_idx}/{len(urls)}] ❌ Failed after {max_retries} attempts: {url} - {error_msg}"
                                )
                                return {
                                    "status": "error",
                                    "url": url,
                                    "error": error_msg,
                                }
                            else:
                                wait_time = retry_delay * (2**attempt)
                                log(
                                    f"[{overall_idx}/{len(urls)}] ⚠️ Attempt {attempt + 1}/{max_retries} failed: {error_msg}. Retrying in {wait_time}s..."
                                )
                                await asyncio.sleep(wait_time)

            # Crawl batch concurrently
            tasks = [
                crawl_and_buffer(url, url_id, idx)
                for idx, (url, url_id) in enumerate(zip(batch_urls, batch_ids))
            ]
            batch_results = await asyncio.gather(*tasks, return_exceptions=True)

            # Flush remaining buffer after batch completes
            await flush_buffer()

            # Count results
            batch_success = sum(
                1
                for r in batch_results
                if isinstance(r, dict) and r.get("status") == "success"
            )
            batch_errors = len(batch_results) - batch_success

            total_success += batch_success
            total_errors += batch_errors

            log(
                f"Batch {batch_idx + 1}/{len(batches)} complete: "
                f"{batch_success} success, {batch_errors} errors"
            )

            # Small delay between batches
            if batch_idx < len(batches) - 1:
                await asyncio.sleep(1)

        log(
            f"All batches complete: {total_success}/{len(urls)} success, "
            f"{total_errors} errors"
        )
        log(f"Data saved to table: {table_name}")

        # Restart Playwright browser to prevent zombie processes
        try:
            from app.engine.crawl import browser_service

            await browser_service.restart()
            log("🔄 Browser restarted for next batch")
        except Exception as e:
            log(f"⚠️ Browser restart failed (non-critical): {e}")

        return {
            "total": len(urls),
            "success": total_success,
            "errors": total_errors,
            "table_name": table_name,
        }

    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        result = loop.run_until_complete(_run())
        loop.close()

        update_execution_status(exec_id, "completed", logs=collected_logs)

        # Directly update crawl_queue: mark items as completed
        # This ensures consistency even if N8N fails to call /update-queue-status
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
            # Update batch_progress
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
            print(f"[Celery] Updated crawl_queue to 'completed' for exec_id={exec_id}")
        except Exception as queue_err:
            print(f"[Celery] Warning: Failed to update crawl_queue: {queue_err}")
        finally:
            db.close()

        return {"status": "success", **result, "logs_count": len(collected_logs)}

    except Exception as e:
        import traceback

        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Celery] Dynamic batch crawl error {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)

        # Mark crawl_queue items as failed too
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
