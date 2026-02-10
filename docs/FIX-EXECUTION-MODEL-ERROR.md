# FIX: TypeError 'table_name' is an invalid keyword argument for Execution

## ❌ Lỗi gặp phải

```
TypeError: 'table_name' is an invalid keyword argument for Execution
```

**Error Location**: `app/api/routers/n8n.py:90`

## 🔍 Root Cause

Code đang pass các fields không tồn tại vào Execution model:

```python
# ❌ SAI - Fields không tồn tại trong model
execution = Execution(
    id=execution_id,
    table_name=request.table_name,      # ❌ Không tồn tại
    url_pattern=request.url_pattern,    # ❌ Không tồn tại
    total_urls=len(request.ids),        # ❌ Không tồn tại
    workflow_id=request.workflow_id,
    status="queued",
    created_at=datetime.utcnow()        # ❌ Không tồn tại
)
```

**Execution model chỉ có các fields**:
- `id` (String, primary key)
- `workflow_id` (String, nullable)
- `task_id` (String, nullable)
- `status` (String)
- `logs` (JSON)
- `started_at` (DateTime, auto)
- `completed_at` (DateTime, nullable)
- `error` (Text, nullable)

## ✅ Giải pháp

### 1. Fix Execution creation

```python
# ✅ ĐÚNG - Chỉ pass valid fields
execution = Execution(
    id=execution_id,
    workflow_id=request.workflow_id or "n8n-dynamic-crawl",
    status="queued"
)

# Add metadata vào logs thay vì fields riêng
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
```

### 2. Added llm_prompt support

**Request Model**:
```python
class DynamicCrawlRequest(BaseModel):
    # ...existing fields...

    # Optional extraction flags
    extract_emails: bool = False
    extract_phones: bool = False
    use_llm: bool = False
    llm_prompt: Optional[str] = None  # ⭐ NEW
```

**Crawl Config**:
```python
crawl_config = {
    "strategy": "auto",
    "selectors": request.selectors or {},
    "extract_emails": request.extract_emails,
    "extract_phones": request.extract_phones,
    "use_llm": request.use_llm,
    "schema_def": [...],
    "wait_after": request.wait_after,
    "timeout": request.timeout,
}

# Add LLM prompt if provided
if request.llm_prompt:
    crawl_config["llm_prompt"] = request.llm_prompt
```

## 🔧 Changes Made

### File: `app/api/routers/n8n.py`

**Lines 33-37**: Added `llm_prompt` field
```python
extract_emails: bool = False
extract_phones: bool = False
use_llm: bool = False
llm_prompt: Optional[str] = None  # Custom LLM prompt for extraction
```

**Lines 88-90**: Add LLM prompt to config
```python
# Add LLM prompt if provided
if request.llm_prompt:
    crawl_config["llm_prompt"] = request.llm_prompt
```

**Lines 95-113**: Fixed Execution creation
```python
execution = Execution(
    id=execution_id,
    workflow_id=request.workflow_id or "n8n-dynamic-crawl",
    status="queued"
)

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
```

## 🚀 Testing

### Restart API
```bash
docker compose -f docker-compose.n8n.yml restart api
```

### Test Endpoint
```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "zalo_oa_test",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "business_type", "type": "String"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3370719631441531597"],
    "selectors": {
      "company_name": [".main__profile-name"],
      "business_type": [".main__profile-type"]
    },
    "extract_phones": true,
    "use_llm": false,
    "batch_size": 1,
    "max_concurrent": 1
  }'
```

**Expected Response**:
```json
{
  "execution_id": "...",
  "status": "queued",
  "status_url": "/n8n/status/{execution_id}",
  "message": "Crawl started"
}
```

### Test with LLM Prompt
```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_website",
    "schema_def": [
      {"name": "email", "type": "String"},
      {"name": "phone", "type": "String"}
    ],
    "url_pattern": "{id}",
    "ids": ["https://example.com"],
    "selectors": {},
    "use_llm": true,
    "llm_prompt": "Extract email and phone from contact section",
    "batch_size": 1,
    "max_concurrent": 1
  }'
```

## ✅ Verification

1. **No more TypeError**: Execution object created successfully
2. **Metadata in logs**: `table_name`, `url_pattern`, etc. stored in logs.metadata
3. **LLM prompt support**: Can pass custom prompt to worker
4. **API restarted**: New code deployed

## 📝 Related

- Execution model: `app/database/models.py:10-21`
- Worker task: `app/worker.py` (handles crawl_config with llm_prompt)
- N8N workflow: Uses `llm_prompt` in Phase 2 request

---

**TL;DR:**
- Fixed Execution model fields (removed invalid fields)
- Moved metadata to logs.metadata
- Added llm_prompt support to API
- Restarted API container ✅
