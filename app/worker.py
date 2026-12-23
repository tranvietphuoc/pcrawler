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
from app.timeutil import utcnow

# Redis URL for PubSub (for live logs streaming)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

# Execution.logs is a single JSON column; keep only the tail for huge batches
MAX_STORED_LOGS = int(os.getenv("MAX_STORED_LOGS", "500"))


def _trim_logs(logs):
    if logs and len(logs) > MAX_STORED_LOGS:
        dropped = len(logs) - MAX_STORED_LOGS
        return [f"... {dropped} earlier log lines truncated ..."] + logs[-MAX_STORED_LOGS:]
    return logs


def get_execution_status(exec_id: str) -> Optional[str]:
    db = SessionLocal()
    try:
        execution = db.query(Execution).filter(Execution.id == exec_id).first()
        return execution.status if execution else None
    finally:
        db.close()


def _update_queue_tables(exec_id: str, table_name: str, success: bool):
    """Sync crawl_queue/batch_progress with the outcome of a batch execution."""
    from sqlalchemy import text

    queue_status = "completed" if success else "failed"
    counter = "completed_batches" if success else "failed_batches"
    db = SessionLocal()
    try:
        result = db.execute(
            text("""
            UPDATE crawl_queue
            SET status = :status,
                completed_at = CURRENT_TIMESTAMP
            WHERE execution_id = :exec_id AND status = 'processing'
            """),
            {"status": queue_status, "exec_id": exec_id},
        )
        # Only count the batch once, and only for executions that own queue rows
        if result.rowcount:
            db.execute(
                text(f"""
                UPDATE batch_progress
                SET {counter} = {counter} + 1,
                    last_updated = CURRENT_TIMESTAMP
                WHERE table_name = :table_name
                """),
                {"table_name": table_name},
            )
        db.commit()
    except Exception as e:
        db.rollback()
        print(f"[Taskiq] Warning: Failed to update crawl_queue for {exec_id}: {e}")
    finally:
        db.close()


def update_execution_status(exec_id, status, error=None, logs=None):
    db = SessionLocal()
    try:
        execution = db.query(Execution).filter(Execution.id == exec_id).first()
        if execution:
            execution.status = status
            if error:
                execution.error = str(error)
            if logs:
                execution.logs = _trim_logs(logs)
            if status in ["completed", "completed_with_errors", "failed"]:
                execution.completed_at = utcnow()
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
    finally:
        redis_client.close()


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
    # A redelivered message for an execution that already finished must not re-run.
    # ("extract" legitimately re-uses a completed download execution id.)
    if stage != "extract" and get_execution_status(exec_id) in ("completed", "cancelled"):
        print(f"[Taskiq] Execution {exec_id} already finished, skipping redelivered task")
        return {"status": "skipped", "reason": "already finished"}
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

            # Resume support: skip pages saved by a previous (crashed) delivery
            already_downloaded = data_service.get_downloaded_urls(exec_id)
            if already_downloaded:
                log(f"[Stage 1] Resuming: {len(already_downloaded)} pages already downloaded")
                total_success += sum(1 for u in urls if u in already_downloaded)
                kept = [(u, i) for u, i in zip(urls, ids) if u not in already_downloaded]
                batches = [
                    ([u for u, _ in kept[i : i + batch_size]], [x for _, x in kept[i : i + batch_size]])
                    for i in range(0, len(kept), batch_size)
                ]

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

            extract_success = 0
            extract_errors = 0
            page_limit = 1000

            async def flush_rows(rows, page_ids):
                """Write rows, then mark their pages processed only if the write succeeded."""
                nonlocal extract_success, extract_errors
                if not rows:
                    return
                try:
                    inserted = data_service.bulk_insert_data(table_name, rows)
                    data_service.mark_raw_pages_processed(page_ids)
                    extract_success += len(page_ids)
                    log(f"[Stage 2] Bulk inserted {inserted} rows into {table_name}")
                except Exception as e:
                    log(f"[Stage 2] Bulk insert failed, falling back to single upsert: {e}")
                    for row, page_id in zip(rows, page_ids):
                        try:
                            data_service.insert_data(table_name, row)
                            data_service.mark_raw_page_processed(page_id)
                            extract_success += 1
                        except Exception as inner_e:
                            data_service.mark_raw_page_processed(page_id, error=str(inner_e))
                            extract_errors += 1
                            log(f"[Stage 2] Single upsert failed: {inner_e}")

            # Page through all pending rows; each pass marks pages done, so the
            # next query returns the following chunk.
            while True:
                pending_pages = data_service.get_pending_raw_pages(exec_id, limit=page_limit)
                if not pending_pages:
                    break
                log(f"[Stage 2] Extracting {len(pending_pages)} pending pages")

                rows, page_ids = [], []
                for page in pending_pages:
                    try:
                        with open(page["storage_path"], "r", encoding="utf-8") as f:
                            html = f.read()

                        data = await parse_html_content(
                            html=html,
                            url=page["url"],
                            config=crawl_config,
                        )
                        rows.append(data)
                        page_ids.append(page["id"])
                    except Exception as e:
                        data_service.mark_raw_page_processed(page["id"], error=str(e))
                        extract_errors += 1
                        log(f"[Stage 2] Failed to extract {page['url']}: {e}")

                    if len(rows) >= flush_size:
                        await flush_rows(rows, page_ids)
                        rows, page_ids = [], []

                await flush_rows(rows, page_ids)

            if extract_success or extract_errors:
                log(f"[Stage 2] Extraction complete: {extract_success} ok, {extract_errors} errors")
            else:
                log("[Stage 2] No pending raw pages found. Skipping extraction.")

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

        _update_queue_tables(exec_id, table_name, success=True)

        return {"status": "success", **result, "logs_count": len(collected_logs)}

    except Exception as e:
        import traceback
        err_msg = f"{str(e)}\n{traceback.format_exc()}"
        print(f"[Taskiq] Dynamic batch crawl error {exec_id}: {err_msg}")
        log(f"Critical Error: {str(e)}")
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)

        _update_queue_tables(exec_id, table_name, success=False)
        raise e


@broker.task
async def run_flow_task(
    exec_id: str,
    definition: dict,
    flow_id: Optional[int] = None,
    flow_name: str = "",
    data_service: DataService = TaskiqDepends(get_data_service),
) -> dict:
    """
    Run a user-defined crawler flow (app.flow). The definition is a snapshot taken
    at enqueue time, so editing the flow doesn't affect a running execution.
    Safe to redeliver: saves are upserts on each save node's unique_key.
    """
    from app.flow.engine import FlowEngine
    from app.flow.fetcher import EngineFetcher
    from app.flow.schema import FlowDefinition

    if get_execution_status(exec_id) in ("completed", "completed_with_errors", "cancelled"):
        return {"status": "skipped", "reason": "already finished"}
    update_execution_status(exec_id, "running")

    from app.flow.notify import build_payload, events_for, send_email, send_webhook

    notify_cfg = (definition.get("settings") or {}).get("notify")

    async def notify(status: str, saved: int, errors: int):
        if not notify_cfg or not events_for(status, saved) & set(notify_cfg.get("on", [])):
            return
        payload = build_payload(flow_name, flow_id, exec_id, status, saved, errors)
        if notify_cfg.get("webhook_url"):
            ok, code, err = await send_webhook(notify_cfg["webhook_url"], payload)
            log(f"[notify] webhook {'sent' if ok else 'failed'} ({code or err})")
        if notify_cfg.get("email_to"):
            ok, err = await send_email(notify_cfg["email_to"], payload)
            log(f"[notify] email {'sent' if ok else 'failed'}" + (f" ({err})" if err else ""))

    collected_logs: List[str] = []
    last_flush = [0]

    def log(msg: str):
        print(f"[{exec_id}] {msg}")
        collected_logs.append(msg)
        # Periodic progress so pollers see something before the run ends
        if len(collected_logs) - last_flush[0] >= 50:
            last_flush[0] = len(collected_logs)
            update_execution_status(exec_id, "running", logs=collected_logs)

    try:
        from app.flow.runtime import make_sink, make_table_reader, send_webhook_batch

        flow = FlowDefinition.model_validate(definition)
        result = await FlowEngine(
            flow,
            EngineFetcher(),
            sink=make_sink(data_service, log),
            log=log,
            webhook_sender=send_webhook_batch,
            table_reader=make_table_reader(data_service),
            run_id=exec_id,
        ).run()
        if result.llm_usage:
            from app.llm.service import save_usage

            await asyncio.to_thread(save_usage, "run", result.llm_usage, flow_id, exec_id)
            cost = sum(u["cost_usd"] or 0 for u in result.llm_usage)
            tokens = sum(u["input_tokens"] + u["output_tokens"] for u in result.llm_usage)
            log(f"[llm] {tokens} tokens, ${cost:.4f}")
        status = "completed_with_errors" if result.errors else "completed"
        log(f"Flow complete: {result.saved} records saved, {len(result.errors)} errors")
        await notify(status, result.saved, len(result.errors))
        update_execution_status(exec_id, status, logs=collected_logs)
        return {
            "status": status,
            "saved": result.saved,
            "node_stats": result.node_stats,
            "errors": result.errors[:50],
        }
    except Exception as e:
        import traceback

        err_msg = f"{e}\n{traceback.format_exc()}"
        log(f"Critical Error: {e}")
        await notify("failed", 0, 1)
        update_execution_status(exec_id, "failed", error=err_msg, logs=collected_logs)
        raise


@broker.task(task_name="app.worker:run_scheduled_flow_task")
async def run_scheduled_flow_task(flow_id: int) -> dict:
    """
    Fired by app.tasks.scheduler on the flow's cron. Creates an execution and
    hands off to run_flow_task, skipping if the previous run is still active.
    """
    from datetime import timedelta

    from app.flow.service import (
        FlowNotFound,
        create_flow_execution,
        has_active_execution,
        set_execution_task_id,
    )
    from app.tasks.broker import IDLE_TIMEOUT_MS

    stale_after = timedelta(milliseconds=IDLE_TIMEOUT_MS)
    if await asyncio.to_thread(has_active_execution, flow_id, stale_after):
        print(f"[Scheduler] Flow {flow_id} still running, skipping this tick")
        return {"status": "skipped", "reason": "previous run still active"}
    try:
        created = await asyncio.to_thread(create_flow_execution, flow_id, "schedule")
    except FlowNotFound:
        return {"status": "skipped", "reason": "flow deleted"}
    task = await run_flow_task.kiq(
        exec_id=created["execution_id"],
        definition=created["definition"],
        flow_id=flow_id,
        flow_name=created["flow_name"],
    )
    await asyncio.to_thread(set_execution_task_id, created["execution_id"], task.task_id)
    return {"status": "queued", "execution_id": created["execution_id"]}
