# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

---

## Project Overview

**PCrawler v2.0** - Production-grade web crawler với N8N + API orchestration

- **Purpose**: Web crawling platform với visual workflow automation (N8N), API orchestration, và async batch processing
- **Main Use Cases**:
  - Crawl company directories (Zalo OA, 1900.com.vn)
  - Two-phase crawling (list pages → detail pages)
  - Large-scale batch crawling (20k+ URLs)
  - LLM-powered data extraction (Crawl4AI)

---

## Tech Stack

**Core:**
- **Python 3.12+** with `uv` package manager
- **FastAPI** - REST API server
- **Taskiq** - Async task queue (`RedisStreamBroker`, ack after result saved → tasks redelivered if a worker dies)
- **Redis** - db 0: broker stream + results (TTL 24h); db 1: search cache (`REDIS_CACHE_URL`)
- **SQLite (WAL)** - Default database via `DATABASE_URL` (SQLAlchemy; Postgres also works)

**Crawling:**
- **Playwright** - Headless browser (with rate limiting)
- **lxml** - Fast CSS/XPath extraction
- **LLM extraction** - `app/llm/`: OpenAI-compatible adapter (OpenAI, xAI Grok, Gemini, Groq, DeepSeek, OpenRouter, Ollama, LM Studio) + Anthropic SDK adapter (structured outputs, server-side refusal fallback). No crawl4ai
- **Regex** - Email/phone pattern extraction

**Orchestration:**
- **N8N** - Visual workflow automation (primary)
- **Airflow** - Optional for heavy batch workflows

**Infrastructure:**
- **Docker Compose** - All services containerized
- Security: set `PCRAWLER_API_KEY` (clients send `X-API-Key`) and `CORS_ORIGINS`; auth is disabled if unset

---

## Architecture

### High-Level Flow

```
N8N Workflow (Visual) ─┐
                        ├─→ FastAPI (/crawl/dynamic) ─→ Taskiq Worker ─→ SQLite
Direct API Call ───────┘    (app.api)                        (app.worker)
```

### Key Components

**1. API Layer** (`app/api/`)
- `main.py` - FastAPI app với CORS, Prometheus metrics
- `routers/crawl.py` - Crawl endpoints (`/crawl/dynamic`, `/crawl/yaml`, `/crawl/extract`, `/crawl/status/{id}`, `/crawl/results/{id}`, `/crawl/crawl/batch-auto`)
- `routers/data.py` - Data management endpoints (`/data/tables`, `/data/tables/{name}/data`)
- `security.py` - `X-API-Key` dependency applied to all routers

**Reliability invariants (don't break):**
- Table/column names must match `IDENTIFIER_PATTERN` (they're interpolated into SQL); invalid data keys are dropped
- Tasks must stay idempotent/resumable: broker may redeliver after `TASKIQ_IDLE_TIMEOUT_MS` (default 2h). Stage 1 skips URLs already in `raw_pages`; Stage 2 marks pages processed only after the DB write succeeds
- `BATCH_STALE_MINUTES` (default 150) must exceed the redelivery timeout
- `batch-auto` claims rows with one atomic UPDATE; queue counters are updated only via `_update_queue_tables` (idempotent)

**Flow engine** (`app/flow/`) — user-configurable crawlers (the main direction going forward)
- `schema.py` - Source of truth for the flow graph: node types `start → fetch → paginate → extract → follow → fetch … → save`, `ALLOWED_EDGES`, validation (one start, DAG, identifiers). Mirrored in `frontend/src/types/flow.ts` — change both together
- `engine.py` - `FlowEngine`: concurrent work queue of (node_id, item). Pagination loops back into the producing fetch node (visited-set stops cycles); preview mode caps via `PreviewLimits`
- `extract.py` - lxml field extraction (css/xpath/regex/emails/phones) + transforms
- `fetcher.py` - `EngineFetcher` (static httpx / Playwright with actions / auto fallback). Tests inject a fake `Fetcher`
- API: `app/api/routers/flows.py` (`/flows` CRUD, `/flows/preview`, `/flows/render`, `/flows/{id}/run`); task `run_flow_task` in `app/worker.py` runs a definition snapshot
- JSON: payloads starting with `{`/`[` are treated as JSON — `item_path` + field `kind: json` use a mini path syntax (`a.b[0]`, `items[*].name`); paginate/follow selectors become JSON paths. Browser fetch can capture XHR JSON via `capture_json_url_contains`
- Scheduling: flows have `schedule` (5-field cron, `SCHEDULE_TIMEZONE`) + `schedule_enabled`. `app/tasks/scheduler.py` reads them from DB each tick; run exactly ONE `taskiq scheduler app.tasks.scheduler:scheduler` process (compose service `scheduler`). Ticks are skipped while the previous run is active
- Node groups (`schema.py`): page stage `fetch → paginate/discover`, extractors `extract/llm_extract`, record processors `filter/transform/dedupe/split` (pure functions in `app/flow/records.py`; never mutate a record in place — items are shared between branches), sinks `save/webhook_out`. `ALLOWED_EDGES` is built from these groups
- Start sources: urls, url_pattern+ids, `sitemap_url` (+ regex filter, sitemap index; no .gz), `from_table/from_column` (chain crawls). Fetch: GET/POST, headers, body with `{field}` placeholders, `retries` (only transient errors, see `is_retryable`). Follow: `url_field` | `url_template` | `link_selector`
- Save schema modes: `auto` (TEXT columns added on the fly, `DataService.bulk_insert_data`), `strict`/`hybrid` (typed `columns`, coercion + required checks, hybrid keeps the rest in JSON `_extra`; `app/database/table_store.py`, SQLAlchemy Core dialect upserts). Declared columns are added to existing tables; type changes are only warned about. `_execution_id`/`_crawled_at` added on real runs (not preview)
- Data API: `/data/tables/{t}/rows` (total, `execution_id`, `q`) and `/data/tables/{t}/export?format=csv|xlsx` (CSV has BOM for Excel; cells starting with = + - @ are prefixed with ' against formula injection)
- Engine callbacks are injected (`app/flow/runtime.py`): `sink(SaveConfig, rows)`, `webhook_sender`, `table_reader`; preview passes no sink/sender
- Session/login: `settings.session` (login via browser actions once per run → cookies + headers applied to static and browser fetches). Secrets: `{{secret:NAME}}` → env `FLOW_SECRET_NAME` (`app/flow/secrets.py`); never store raw credentials in definitions
- LLM: connections are stored in `llm_connections` with API keys encrypted (Fernet; master key `PCRAWLER_SECRET_KEY` or auto-generated `data/.secret_key`) and never returned by the API (`/llm/*` router). `llm_extract` picks connection/model per node; adapters in `app/llm/` share `LlmClient.complete_json(system, user, OutputSpec, GenerationOptions) -> LlmResult(data, usage, model)`. Token usage is aggregated per run by `UsageTracker` and stored in `llm_usage` (kind run/preview/legacy) with cost only when the provider reports the billed cost in the response (OpenRouter `usage.cost`, xAI `usage.cost_in_usd_ticks`); other providers track tokens only — no price lists, no estimates (`ProviderInfo.reports_cost`). `LLM_*` env is only a fallback when no connection exists. Engine accepts an injected `llm` for tests
- Notifications: `settings.notify` webhook (Slack-style `text`) on failed/completed/no_records; runs end as `completed`, `completed_with_errors` or `failed`
- SSRF: `ensure_public_url` on every URL; static fetch follows redirects manually and checks each hop; browser checks the redirect chain before returning content. `FLOW_ALLOW_PRIVATE_URLS=true` for local dev only
- Postgres: `DATABASE_URL=postgresql+psycopg://...`, compose `--profile postgres`; `scripts/migrate_sqlite_to_postgres.py` copies data. Inferred dynamic columns are TEXT (Postgres is strict about types). Run tests on both: `DATABASE_URL=... uv run pytest tests/test_flow_*.py tests/test_queue_db.py`
- Config template: `.env.example`
- New columns on existing tables must be added in `_add_missing_columns()` (models.py) — there are no migrations
- Example flows in `config/flows/*.json` are seeded when the table is empty
- Frontend: `frontend/` (Vite + React Flow), dev `npm run dev` (proxies `/api` → :8000), docker service `frontend` on :8080
- Tests: `uv run pytest tests/test_flow_*.py`

**2. Worker Layer** (`app/worker.py`)
- Taskiq tasks: `run_dynamic_batch_crawl_task`, `run_batch_crawl_task`, `run_list_crawl_task`
- Batch processing: Split URLs into batches (default 10 URLs/batch)
- Rate limiting: Exponential backoff per domain
- **CRITICAL**: Always pass `table_name` parameter to `crawl_url()` to avoid UUID table creation

**3. Crawl Engine** (`app/engine/`)
- `crawl.py` - Core crawl logic (`fetch_page`, `crawl_url`)
- `extractors.py` - Data extraction strategies:
  - `LxmlExtractor` - Fast CSS/XPath (production default)
  - `Crawl4AIExtractor` - LLM-powered extraction
  - `RegexExtractor` - Email/phone patterns
  - `SmartExtractor` - Auto-combine all extractors
- `browser_service.py` - Playwright browser pool management

**4. Database Layer** (`app/database/`)
- `models.py` - SQLAlchemy models (Execution, DataItem)
- `data_service.py` - CRUD operations, dynamic table creation

### Data Flow for Dynamic Crawl

1. **N8N calls** → `POST /crawl/dynamic` with `{table_name, schema_def, url_pattern, ids, selectors}`
2. **API creates execution** → Saves to `executions` table with status="queued"
3. **Taskiq task dispatched** → `run_dynamic_batch_crawl_task.kiq(execution_id, crawl_config)`
4. **Worker processes batches**:
   - Split URLs into batches (batch_size=10)
   - For each URL: `fetch_page()` → `extract()` → `save_to_db()`
   - Rate limiting between requests (1-34s delay)
   - Update execution logs with progress
5. **Data saved** → Dynamic table created based on `schema_def`, data inserted
6. **N8N polls status** → `GET /crawl/status/{execution_id}` until status="completed"
7. **N8N fetches results** → `GET /crawl/results/{execution_id}` or `GET /data/tables/{table_name}/data`

---

## Common Commands

### Development Setup

```bash
# Start all services (API, Worker, N8N, Redis, PostgreSQL)
docker compose -f docker-compose.n8n.yml up -d

# Check services
docker compose ps

# View logs
docker logs pcrawler-api --tail 100 -f
docker logs pcrawler-worker --tail 100 -f
docker logs pcrawler-n8n --tail 100 -f

# Restart services
docker restart pcrawler-worker  # Often needed after code changes
docker restart pcrawler-api
```

### Access Services

- **API**: http://localhost:8000
- **API Docs**: http://localhost:8000/docs
- **N8N**: http://localhost:5678
- **Flower**: http://localhost:5555
- **Airflow** (optional): http://localhost:8080 (admin/admin)

### Testing

```bash
# Test dynamic crawl API
curl -X POST http://localhost:8000/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test",
    "url_pattern": "https://example.com/{id}",
    "ids": ["1"],
    "selectors": {"title": ["h1"]}
  }'

# Check execution status
curl http://localhost:8000/crawl/status/{execution_id}

# Get results
curl http://localhost:8000/tables/test/data?limit=10
```

### Database

```bash
# Access PostgreSQL
docker exec -it pcrawler-postgres psql -U pcrawler -d pcrawler

# Common queries
\dt                                    # List tables
SELECT * FROM executions LIMIT 10;     # Recent executions
SELECT * FROM test LIMIT 10;           # Data from 'test' table
```

### Worker Management

```bash
# View active tasks
docker logs pcrawler-worker --tail 50 | grep "Crawling"

# Inspect the task stream (pending = delivered but not yet acked)
docker exec pcrawler-redis redis-cli XINFO GROUPS pcrawler
docker exec pcrawler-redis redis-cli XPENDING pcrawler pcrawler-workers

# Restart worker (kills stuck tasks)
docker restart pcrawler-worker
```

---

## Critical Implementation Details

### 1. Table Name Parameter Flow

**MUST** pass `table_name` through entire call chain:

```python
# app/worker.py - CRITICAL FIX
table_name = crawl_config.get("table_name", "crawled_data")

data = await crawl_url(
    url=url,
    config=crawl_config,
    execution_id=f"{exec_id}_{idx}",
    table_name=table_name  # ← MUST pass this!
)
```

**Why**: Without this, `crawl_url()` falls back to `execution_id` (UUID) as table name, creating 200+ random tables.

### 2. Execution Logs Format

**Two formats exist** (backward compatibility required):

```python
# OLD format (strings)
logs = ["Log message 1", "Log message 2"]

# NEW format (dicts with metadata)
logs = [
    {"message": "Log message", "metadata": {"table_name": "...", "total_urls": 100}},
    ...
]

# Always check format:
if isinstance(log, dict):
    msg = log.get("message")
    metadata = log.get("metadata", {})
else:
    msg = log
```

### 3. Rate Limiting

**Exponential backoff per domain** in `app/engine/crawl.py`:

```python
# domain_request_tracker = {domain: last_request_time}
# Delay increases: 1s, 2s, 4s, 8s, ... up to 60s max
```

**Why**: Prevents Zalo/target sites from blocking. Can cause URL 1/100 to appear "stuck" for 30-60s.

### 4. LLM Prompt Strategy (Phase 2 Crawl)

**Priority-based search** for contact extraction:

1. **Contact/Liên hệ section** (highest priority)
2. **Footer/cuối trang** (fallback)
3. **Header/top** (supplementary for hotline)

Extract: phone (from website), email, facebook fanpage, address, description

### 5. Playwright Timeout

```python
# app/engine/crawl.py
async def fetch_page(url: str, timeout: int = 60000):  # 60s default
```

**Issue**: Task can still hang if Playwright process gets stuck. Solution: `docker restart pcrawler-worker`

---

## N8N Workflow Patterns

### Two-Phase Crawl with LLM

**File**: `docs/n8n-workflows/two-phase-crawl-with-llm.json`

**Flow**:
1. **Phase 1**: Crawl Zalo OA pages (CSS selectors) → Extract phone, website, address
2. **Phase 2**: Crawl websites from Phase 1 (LLM extraction) → Extract email, phone, facebook, description
3. **Format Data**: Map to Google Sheets columns (business_type, company_name, website_url, phone_zalo, phone_website, email, facebook, description)
4. **Append to Google Sheets**: Skip sensitive fields (source_url, oa_id)

**Usage**:
1. Import JSON to N8N
2. Configure Google Sheets OAuth2 credential
3. Create spreadsheet with header row
4. Execute workflow

### Dynamic Crawl Workflow

**Flow**:
1. Read IDs from file (`/home/node/.n8n-files/zalo_oa_ids.txt`)
2. Parse IDs (limit to 100 for testing)
3. Call `/crawl/dynamic` with selectors
4. Poll `/crawl/status/{id}` every 10s
5. When complete, fetch results from `/tables/{name}/data`

---

## Code Style and Conventions

### Python Style

- **Type hints required** for function signatures
- **Docstrings** for public functions/classes (Google style)
- **Async/await** for I/O operations
- **FastAPI dependency injection** for database sessions
- **SQLAlchemy ORM** for database operations

### Naming Conventions

- **Functions**: `snake_case` (e.g., `fetch_page`, `crawl_url`)
- **Classes**: `PascalCase` (e.g., `LxmlExtractor`, `WorkflowEngine`)
- **Constants**: `UPPER_SNAKE_CASE` (e.g., `REDIS_URL`, `MAX_RETRIES`)
- **Private**: Prefix with `_` (e.g., `_internal_helper`)

### Error Handling

```python
# Log errors but don't crash entire batch
try:
    result = await crawl_url(url)
except Exception as e:
    logger.error(f"Failed to crawl {url}: {e}")
    errors.append({"url": url, "error": str(e)})
    continue  # Continue with next URL
```

### Logging

```python
import logging
logger = logging.getLogger(__name__)

# Use WARNING for business logic events (visible in Celery logs)
logger.warning(f"[{exec_id}] [1/100] Crawling: {url}")
logger.warning(f"[{exec_id}] ✅ Saved to {table_name}: {url}")

# Use INFO for debug details
logger.info(f"Successfully fetched {url}")
```

---

## Common Issues and Solutions

### Task Stuck at "STARTED"

**Symptom**: Flower shows STARTED but no logs, task hangs on first URL

**Causes**:
1. Playwright browser stuck/timeout
2. URL blocking/unresponsive
3. No error handling for timeout

**Fix**:
```bash
docker restart pcrawler-worker  # Kills stuck process
```

### 200+ Random UUID Tables

**Symptom**: Database has tables like `f66b32e9_3210_4083_...` instead of `zalo_oa_companies`

**Cause**: `table_name` not passed to `crawl_url()` in `app/worker.py`

**Fix**: See "Table Name Parameter Flow" above

### Status Endpoint 500 Error

**Symptom**: N8N fails to check status with AttributeError

**Causes**:
1. Code accessing non-existent Execution model fields
2. Mixing old/new log formats

**Fix**: Extract metadata from `logs[0].metadata` instead of direct field access, handle both log formats

### Rate Limit Issues

**Symptom**: "Rate limit reached" in logs, slow crawling

**Not a bug**: Exponential backoff working as designed to avoid bans

**To speed up**: Implement proxy rotation (see `docs/PROXY-ROTATION-PLAN.md`)

---

## When Making Changes

### After Modifying Worker Code

```bash
docker restart pcrawler-worker  # Worker doesn't auto-reload
```

### After Modifying API Code

API auto-reloads with `--reload` flag (in development)

### After Changing N8N Workflows

1. Export workflow to JSON
2. Save to `docs/n8n-workflows/`
3. Document changes in workflow-specific docs

### Before Deploying

1. Test with small batch (10-20 URLs)
2. Check logs for errors
3. Verify data in database
4. Scale up gradually

---

## Documentation Files

- **README.md** - Quick start, architecture overview
- **AIRFLOW.md** - Airflow setup, DAG configuration (optional feature)
- **N8N.md** - N8N integration, workflow patterns
- **REFERENCE.md** - Command cheatsheet, troubleshooting
- **docs/QUICK-START-DYNAMIC-CRAWL.md** - Dynamic crawl API guide
- **docs/DYNAMIC-CRAWL-WORKFLOW.md** - Complete workflow documentation
- **docs/GOOGLE-SHEETS-INTEGRATION.md** - Google Sheets export setup
- **docs/PROXY-ROTATION-PLAN.md** - Proxy implementation plan
