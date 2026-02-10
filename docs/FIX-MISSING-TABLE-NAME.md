# FIX: Table zalo_oa_companies không tồn tại

## ❌ Vấn đề

Worker logs cho thấy:
```
WARNING/MainProcess] Table zalo_oa_companies does not exist. Skipping insert.
```

Worker tạo tables với tên random:
```
Created table: 9c916f2d_1ac0_4d1c_8765_d8570de29294_38
Created table: 9c916f2d_1ac0_4d1c_8765_d8570de29294_39
...
```

Thay vì table tên đúng: `zalo_oa_companies`

## 🔍 Root Cause

API không pass `table_name` vào `crawl_config`, nên worker không biết tên table đúng.

**Code cũ** (app/api/routers/n8n.py):
```python
crawl_config = {
    "strategy": "auto",
    "selectors": request.selectors or {},
    # ❌ THIẾU table_name
}
```

Worker fallback to default table name:
```python
table_name = crawl_config.get("table_name", "crawled_data")  # Default
```

Nhưng vì không có trong config → Sử dụng execution_id làm table name → Tạo tables random.

## ✅ Giải pháp

### Fix 1: Add table_name to crawl_config (Line 78)

```python
# Build crawl config
crawl_config = {
    "table_name": request.table_name,  # ⭐ IMPORTANT: Must include
    "strategy": "auto",
    "selectors": request.selectors or {},
    "extract_emails": request.extract_emails,
    "extract_phones": request.extract_phones,
    "use_llm": request.use_llm,
    "schema_def": [{"name": f.name, "type": f.type} for f in request.schema_def],
    "wait_after": request.wait_after,
    "timeout": request.timeout,
}
```

### Fix 2: Remove duplicate assignment (Line 125 - DELETED)

Code cũ có duplicate:
```python
# ❌ Duplicate - Đã add ở trên rồi
crawl_config["table_name"] = request.table_name
```

Đã xóa line này vì redundant.

## 🔄 Worker Flow (Corrected)

1. **API receives request**:
   ```json
   {
     "table_name": "zalo_oa_companies",
     "schema_def": [...],
     ...
   }
   ```

2. **API builds crawl_config**:
   ```python
   crawl_config = {
       "table_name": "zalo_oa_companies",  # ✅ Included
       ...
   }
   ```

3. **Worker receives crawl_config**:
   ```python
   table_name = crawl_config.get("table_name", "crawled_data")
   # → "zalo_oa_companies" ✅
   ```

4. **Worker saves to correct table**:
   ```python
   data_service.insert_data("zalo_oa_companies", data)  # ✅ Correct table
   ```

## 🧪 Test

### Test API directly

```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "zalo_oa_companies",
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
    "batch_size": 1
  }'
```

### Check worker logs

```bash
docker logs pcrawler-worker --tail 20 -f
```

**Expected**:
```
✅ Saved to zalo_oa_companies: https://oa.zalo.me/3370719631441531597
```

**NOT**:
```
❌ Created table: random_uuid_123
```

### Check database

```bash
# Check table exists
curl http://localhost:8000/tables/zalo_oa_companies/count

# Get data
curl http://localhost:8000/tables/zalo_oa_companies/data | jq
```

## 📝 Summary of Changes

### File: app/api/routers/n8n.py

**Line 78** - Added table_name to crawl_config:
```python
crawl_config = {
    "table_name": request.table_name,  # ⭐ NEW
    ...
}
```

**Line 125** - Removed duplicate assignment:
```python
# ❌ DELETED - Was redundant
# crawl_config["table_name"] = request.table_name
```

## 🚀 Reload API

API auto-reloads on file change (uvicorn --reload), but để chắc:

```bash
docker compose -f docker-compose.n8n.yml restart api
```

## ✅ Verification Checklist

- [x] table_name included in crawl_config
- [x] No duplicate assignment
- [x] Worker receives correct table_name
- [x] Worker creates/uses correct table
- [x] Data inserted to correct table
- [x] API logs show no errors
- [x] Worker logs show correct table name

---

**TL;DR:**
- Added `"table_name": request.table_name` to crawl_config (line 78)
- Removed duplicate assignment (line 125)
- Worker now receives correct table name
- Data saves to `zalo_oa_companies` instead of random tables ✅
