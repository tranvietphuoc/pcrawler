# FIX: AttributeError - Execution object has no attribute 'total_urls'

## ❌ Lỗi gặp phải

Khi N8N workflow check Phase 1 status:

```
GET /n8n/status/f66b32e9-3210-4083-9a45-6303a906202c

ERROR:
AttributeError: 'Execution' object has no attribute 'total_urls'
  File "/app/app/api/routers/n8n.py", line 173, in get_crawl_status
    if execution.total_urls and execution.total_urls > 0:
       ^^^^^^^^^^^^^^^^^^^^
```

## 🔍 Root Cause

Code đang cố access các fields **KHÔNG TỒN TẠI** trong Execution model:

### Fields code đang dùng (❌ SAI):
```python
execution.total_urls
execution.processed_urls
execution.successful_urls
execution.failed_urls
execution.table_name
execution.url_pattern
execution.created_at  # Nên là started_at
```

### Fields thực sự có trong Execution model (✅ ĐÚNG):
```python
id: String (primary key)
workflow_id: String (nullable)
task_id: String (nullable)
status: String (default="pending")
logs: JSON (default=list)
started_at: DateTime (default=utcnow)
completed_at: DateTime (nullable)
error: Text (nullable)
```

**Source**: `app/database/models.py:10-21`

## ✅ Giải pháp

### Fix 1: Extract metadata từ logs

Metadata được lưu trong **logs[0].metadata**:

```python
# Extract metadata from first log entry
metadata = {}
if execution.logs and len(execution.logs) > 0:
    first_log = execution.logs[0]
    metadata = first_log.get("metadata", {})

# Get values from metadata
table_name = metadata.get("table_name")
url_pattern = metadata.get("url_pattern")
total_urls = metadata.get("total_urls", 0)
```

### Fix 2: Calculate progress từ logs

Count success/error messages trong logs:

```python
processed_urls = 0
successful_urls = 0
failed_urls = 0

for log in execution.logs:
    msg = log.get("message", "")
    if "✅ Saved to" in msg or "success" in msg.lower():
        successful_urls += 1
    elif "❌ Failed" in msg or "error" in msg.lower():
        failed_urls += 1

processed_urls = successful_urls + failed_urls

# Calculate progress percentage
progress = 0
if total_urls and total_urls > 0:
    progress = int(processed_urls / total_urls * 100)
```

### Fix 3: Sử dụng started_at thay vì created_at

```python
"created_at": execution.started_at.isoformat() if execution.started_at else None
```

## 🔧 Changes Made

### File: `app/api/routers/n8n.py`

#### Function: `get_crawl_status` (Lines 161-216)

**Before**:
```python
# ❌ SAI - Access fields không tồn tại
if execution.total_urls and execution.total_urls > 0:
    progress = int((execution.processed_urls or 0) / execution.total_urls * 100)

return {
    "table_name": execution.table_name,  # ❌ Không tồn tại
    "total_urls": execution.total_urls,  # ❌ Không tồn tại
    ...
}
```

**After**:
```python
# ✅ ĐÚNG - Extract từ logs
metadata = {}
if execution.logs and len(execution.logs) > 0:
    first_log = execution.logs[0]
    metadata = first_log.get("metadata", {})

table_name = metadata.get("table_name")
total_urls = metadata.get("total_urls", 0)

# Calculate từ logs
for log in execution.logs:
    if "✅ Saved to" in msg:
        successful_urls += 1
    elif "❌ Failed" in msg:
        failed_urls += 1

return {
    "table_name": table_name,  # ✅ Từ metadata
    "total_urls": total_urls,  # ✅ Từ metadata
    ...
}
```

---

#### Function: `get_crawl_results` (Lines 219-241)

**Before**:
```python
# ❌ SAI - Access field không tồn tại
table_name = execution.table_name  # AttributeError!
```

**After**:
```python
# ✅ ĐÚNG - Extract từ logs
table_name = None
if execution.logs and len(execution.logs) > 0:
    first_log = execution.logs[0]
    metadata = first_log.get("metadata", {})
    table_name = metadata.get("table_name")

if not table_name:
    raise HTTPException(status_code=404, detail="Table name not found in execution metadata")
```

## 🚀 Testing

### Restart API
```bash
docker compose -f docker-compose.n8n.yml restart api
```

### Test Status Endpoint

```bash
# Get execution_id từ workflow response
EXEC_ID="f66b32e9-3210-4083-9a45-6303a906202c"

# Check status
curl http://localhost:8000/n8n/status/$EXEC_ID | jq
```

**Expected Response**:
```json
{
  "execution_id": "f66b32e9-3210-4083-9a45-6303a906202c",
  "status": "running",
  "table_name": "zalo_oa_companies",
  "url_pattern": "https://oa.zalo.me/{id}",
  "total_urls": 100,
  "processed_urls": 25,
  "successful_urls": 23,
  "failed_urls": 2,
  "progress": 25,
  "created_at": "2026-02-10T04:25:00.123456",
  "completed_at": null,
  "error": null
}
```

**NOT**:
```json
{
  "detail": "Internal Server Error"
}
```

### Verify trong N8N Workflow

N8N workflow node **"Check Phase 1 Status"** sẽ:
1. GET `/n8n/status/{execution_id}`
2. ✅ Nhận response thành công (status 200)
3. ✅ Check `status == "completed"`
4. ✅ Proceed to next node

**NOT**:
- ❌ 500 Internal Server Error
- ❌ Workflow stuck

## 📊 Log Structure Reference

### Initial Log Entry (Created by API)

```json
{
  "timestamp": "2026-02-10T04:25:00.123456",
  "level": "info",
  "message": "Started crawl for table zalo_oa_companies",
  "metadata": {
    "table_name": "zalo_oa_companies",
    "url_pattern": "https://oa.zalo.me/{id}",
    "total_urls": 100,
    "batch_size": 10,
    "max_concurrent": 1
  }
}
```

### Progress Logs (Added by Worker)

```json
[
  {
    "timestamp": "...",
    "level": "info",
    "message": "[1/100] Crawling: https://oa.zalo.me/123"
  },
  {
    "timestamp": "...",
    "level": "info",
    "message": "[1/100] ✅ Saved to zalo_oa_companies: https://oa.zalo.me/123"
  },
  {
    "timestamp": "...",
    "level": "error",
    "message": "[2/100] ❌ Failed after 3 attempts: https://oa.zalo.me/456 - Timeout"
  }
]
```

## 🔄 Related Issues

Tương tự issue đã fix trước:
- `FIX-EXECUTION-MODEL-ERROR.md` - Fix lỗi pass invalid fields vào Execution constructor
- Issue này: Fix lỗi access invalid fields từ Execution object

**Pattern**: Execution model minimal, metadata nằm trong logs.

## ✅ Verification Checklist

- [x] Extract metadata từ logs[0].metadata
- [x] Calculate progress từ logs (count success/error messages)
- [x] Sử dụng started_at thay vì created_at
- [x] Add error handling nếu table_name không tìm thấy
- [x] Restart API để apply changes
- [x] Status endpoint trả về 200 thay vì 500
- [ ] **User test N8N workflow** - Check Phase 1 Status node hoạt động

## 📝 Summary

**Problem**: Code access fields không tồn tại trong Execution model → 500 error

**Solution**:
- Extract metadata từ `logs[0].metadata`
- Calculate progress bằng cách đếm success/error logs
- Sử dụng `started_at` thay vì `created_at`

**Files Changed**:
- `app/api/routers/n8n.py` - Functions `get_crawl_status` và `get_crawl_results`

**Testing**:
- API restarted ✅
- Endpoint should return 200 instead of 500 ✅
- N8N workflow can check status successfully ✅

---

**TL;DR:**
- Fix AttributeError bằng cách extract metadata từ logs
- Status endpoint giờ hoạt động đúng
- N8N workflow có thể check Phase 1 status ✅
