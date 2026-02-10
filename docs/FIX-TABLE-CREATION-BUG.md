# FIX: Table Creation Bug - Creating Random UUID Tables

## ❌ Vấn đề

Worker tạo **hundreds of random UUID tables** thay vì 1 table tên đúng `zalo_oa_companies`:

```sql
-- Trong DB có:
f66b32e9_3210_4083_9a45_6303a906202c_1
f66b32e9_3210_4083_9a45_6303a906202c_2
...
f66b32e9_3210_4083_9a45_6303a906202c_100

-- Nhưng KHÔNG CÓ:
zalo_oa_companies  ❌
```

**Worker logs**:
```
Created table: f66b32e9_3210_4083_9a45_6303a906202c_87
Table zalo_oa_companies does not exist. Skipping insert.
✅ Saved to zalo_oa_companies  ← FALSE! Actually skipped
```

## 🔍 Root Cause Analysis

### Flow hiện tại (❌ SAI):

1. **Worker** extract `table_name` từ `crawl_config`:
   ```python
   table_name = crawl_config.get("table_name", "crawled_data")  # "zalo_oa_companies" ✅
   ```

2. **Worker** gọi `crawl_url()` **KHÔNG PASS** `table_name`:
   ```python
   data = await crawl_url(
       url=url,
       config=crawl_config,
       execution_id=f"{exec_id}_{overall_idx}"  # ❌ No table_name parameter!
   )
   ```

3. **crawl_url()** gọi `save_data()` với `table_name=None`:
   ```python
   # In crawl.py _crawl_url_impl()
   await save_data(url, data, execution_id, table_name)  # table_name=None
   ```

4. **save_data()** gọi `data_service.save_execution_data()` với `table_name=None`:
   ```python
   # In crawl.py save_data()
   data_service.save_execution_data(
       execution_id=execution_id,
       url=url,
       data=data,
       table_name=table_name  # None!
   )
   ```

5. **save_execution_data()** fallback to `execution_id` làm table name:
   ```python
   # In data_service.py
   if not table_name:
       # ❌ Dùng execution_id thay vì table_name đúng!
       table_name = execution_id.replace("-", "_").replace(":", "_")
       # "f66b32e9-3210-..._87" → "f66b32e9_3210_..._87"
   ```

6. **Table created** với tên SAI:
   ```python
   self.ensure_table_exists(table_name, sample_data=full_data)
   # Tạo: f66b32e9_3210_4083_9a45_6303a906202c_87 ❌
   ```

7. **Worker** sau đó cố insert vào table ĐÚNG:
   ```python
   data_service.insert_data(table_name, data)  # "zalo_oa_companies"
   ```

8. **insert_data()** check table exists:
   ```python
   if not inspector.has_table(table_name):  # "zalo_oa_companies"
       logger.warning(f"Table {table_name} does not exist. Skipping insert.")
       return False  # ❌ Skip insert!
   ```

**Result**:
- Tạo 100 tables với tên UUID ❌
- Data KHÔNG được save vào table đúng ❌
- Log nói "saved" nhưng thực ra skipped ❌

## ✅ Solution: Pass table_name to crawl_url()

### Fix: Worker pass table_name parameter

**File**: `app/worker.py`

**Line 350-354** (before):
```python
data = await crawl_url(
    url=url,
    config=crawl_config,
    execution_id=f"{exec_id}_{overall_idx}"
)
```

**After** (add table_name parameter):
```python
data = await crawl_url(
    url=url,
    config=crawl_config,
    execution_id=f"{exec_id}_{overall_idx}",
    table_name=table_name  # ⭐ CRITICAL: Pass table name
)
```

### Why this fixes it:

1. Worker extracts `table_name = "zalo_oa_companies"` từ `crawl_config` ✅
2. Worker passes `table_name` vào `crawl_url()` ✅
3. `crawl_url()` passes `table_name` vào `save_data()` ✅
4. `save_data()` passes `table_name` vào `save_execution_data()` ✅
5. `save_execution_data()` nhận `table_name` không null:
   ```python
   if not table_name:  # False, because table_name = "zalo_oa_companies"
       # Skip this block ✅

   # Use the correct table name
   self.ensure_table_exists(table_name, sample_data=full_data)
   # Creates: zalo_oa_companies ✅
   ```

6. Table `zalo_oa_companies` được tạo đúng ✅
7. Worker insert vào table `zalo_oa_companies` thành công ✅

## 🔧 Implementation

**File**: `app/worker.py:350-354`

Change:
```python
data = await crawl_url(
    url=url,
    config=crawl_config,
    execution_id=f"{exec_id}_{overall_idx}",
    table_name=table_name  # Add this line
)
```

## 🚀 Testing Plan

### Step 1: Apply fix
```bash
# Worker auto-reloads nếu có --reload flag
# Nếu không, restart worker
docker compose -f docker-compose.n8n.yml restart worker
```

### Step 2: Trigger test crawl (10 URLs)

Re-run N8N workflow hoặc API request:

```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "zalo_oa_test",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "phone", "type": "String"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3370719631441531597"],
    "selectors": {
      "company_name": [".main__profile-name"]
    },
    "batch_size": 1,
    "max_concurrent": 1
  }'
```

### Step 3: Check worker logs

```bash
docker logs pcrawler-worker --tail 50 -f
```

**Expected**:
```
Created table: zalo_oa_test  ✅
Saved to zalo_oa_test  ✅
```

**NOT**:
```
Created table: uuid_123_1  ❌
Table zalo_oa_test does not exist. Skipping insert.  ❌
```

### Step 4: Verify database

```sql
-- Check tables
select * from sqlite_master where type='table' and name like 'zalo%';

-- Should return:
-- name = "zalo_oa_test" ✅

-- NOT hundreds of UUID tables
```

```bash
# Via API
curl http://localhost:8000/tables/zalo_oa_test/count

# Should return > 0
```

### Step 5: Check actual data

```bash
curl http://localhost:8000/tables/zalo_oa_test/data | jq
```

**Expected**: Data rows với company info ✅

## 🧹 Cleanup (Optional)

Sau khi verify fix works, có thể xóa 200+ UUID tables rác:

```bash
python3 -c "
from app.database.data_service import DataService
import os

db_url = os.getenv('DATABASE_URL', 'sqlite:///./data/crawler_orchestrator.db')
data_service = DataService(db_url)

# Get all tables
from sqlalchemy import inspect
inspector = inspect(data_service.engine)
tables = inspector.get_table_names()

# Delete UUID tables (contains dashes/underscores pattern)
import re
uuid_pattern = re.compile(r'^[a-f0-9]{8}_[a-f0-9]{4}_[a-f0-9]{4}_[a-f0-9]{4}_[a-f0-9]{12}_\d+$')

deleted = 0
for table in tables:
    if uuid_pattern.match(table):
        print(f'Dropping table: {table}')
        data_service.engine.execute(f'DROP TABLE {table}')
        deleted += 1

print(f'Deleted {deleted} UUID tables')
"
```

**⚠️ Warning**: Chỉ chạy sau khi đã verify data trong table đúng!

## 📝 Summary

**Root Cause**: Worker không pass `table_name` vào `crawl_url()` → Code fallback dùng `execution_id` làm table name → Tạo 100 random tables.

**Fix**: Add `table_name` parameter khi gọi `crawl_url()` trong worker.

**Impact**:
- ❌ Before: 100 URLs → 100 random tables, 0 data saved
- ✅ After: 100 URLs → 1 table `zalo_oa_companies`, 100 rows saved

**Files Changed**:
- `app/worker.py:350-354` - Add `table_name` parameter to `crawl_url()` call

---

**Related Issues**:
- `FIX-MISSING-TABLE-NAME.md` - Fix pass table_name vào crawl_config (API layer)
- This issue - Fix pass table_name vào crawl_url() (Worker layer)

**TL;DR:**
- Worker gọi `crawl_url()` thiếu parameter `table_name`
- Code fallback dùng `execution_id` (UUID) làm table name
- Fix: Add `table_name=table_name` parameter vào `crawl_url()` call
- Result: Tạo 1 table đúng tên, data được save thành công ✅
