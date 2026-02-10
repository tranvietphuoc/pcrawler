# Quick Start: Crawl 20K Zalo OA IDs từ File

## 🎯 Mục tiêu

Crawl 20,262 Zalo OA IDs từ file `scripts/examples/zalo_oa_ids.txt`

## ✅ File đã mount vào N8N

File đã sẵn sàng trong container:
```bash
docker exec pcrawler-n8n ls -lh /data/zalo_oa_ids.txt
# Output: -rw-r--r-- 1 node node 391K Feb  9 10:09 /data/zalo_oa_ids.txt
```

## 🚀 Cách sử dụng (3 bước)

### Bước 1: Truy cập N8N UI
```
http://localhost:5678
```

### Bước 2: Import Workflow

**QUAN TRỌNG:** Không copy file vào thư mục workflows! Phải import qua UI.

1. Click nút **"+"** (Add workflow) góc trên bên phải
2. Click **menu icon (3 dots)** → chọn **"Import from file"**
3. Chọn file: `docs/n8n-workflows/dynamic-crawl-from-file.json`
4. Click **"Import"**
5. Click **"Save"** (đặt tên nếu muốn)

### Bước 3: Execute Workflow

1. Click nút **"Execute Workflow"** ở góc trên
2. Workflow sẽ:
   - ✅ Đọc file `/data/zalo_oa_ids.txt` (20,262 IDs)
   - ✅ Parse thành JSON array
   - ✅ Gửi request crawl tới API
   - ✅ Poll status mỗi 30s
   - ✅ Export CSV khi hoàn thành

## 📊 Monitor Progress

### Xem workflow execution
- Trong N8N UI, xem từng node đã chạy
- Node "Parse IDs" sẽ show: `{ "ids": [...], "total_count": 20262 }`

### Xem worker logs
```bash
docker logs pcrawler-worker --tail 100 -f
```

### Xem API logs
```bash
docker logs pcrawler-api --tail 50 -f
```

### Xem Flower UI (Celery monitoring)
```
http://localhost:5555
```

## ⏱️ Thời gian ước tính

Với config mặc định:
- **Total IDs:** 20,262
- **Batch size:** 100
- **Max concurrent:** 5
- **Avg time/URL:** 3-5s

**Tổng thời gian: ~3-5 giờ**

## 🔧 Tùy chỉnh Config

Sau khi import workflow, click vào node **"Start Crawl"** để sửa:

### Giảm số IDs để test
```javascript
// Trong node "Parse IDs", sửa function code:
const ids = fileContent
  .split('\n')
  .map(id => id.trim())
  .filter(id => id.length > 0)
  .slice(0, 100);  // Chỉ lấy 100 IDs đầu

return [{
  json: {
    ids: ids,
    total_count: ids.length
  }
}];
```

### Tăng tốc độ crawl
Trong node "Start Crawl", sửa `bodyParametersJson`:
```json
{
  "batch_size": 100,
  "max_concurrent": 10,  // Tăng từ 5 → 10
  "timeout": 60          // Giảm từ 90 → 60
}
```

### Bật LLM extraction
```json
{
  "use_llm": true,
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "tax_code", "type": "String"},
    {"name": "address", "type": "String"},
    {"name": "phone", "type": "String"},
    {"name": "email", "type": "String"}
  ]
}
```

## 🐛 Troubleshooting

### ❌ "User attempted to access a workflow without permissions"

**Nguyên nhân:** Workflow chưa import đúng cách (copy file thay vì import)

**Fix:** Import lại workflow qua UI (Bước 2 ở trên)

### ❌ "ENOENT: no such file or directory '/data/zalo_oa_ids.txt'"

**Nguyên nhân:** File chưa mount vào container

**Fix:**
```bash
# Kiểm tra file:
docker exec pcrawler-n8n ls -la /data/

# Nếu không thấy, restart N8N:
docker compose restart n8n
```

### ❌ Workflow stuck ở "running"

**Check worker:**
```bash
docker compose ps worker
docker logs pcrawler-worker --tail 100
```

**Check task queue trong Flower:**
```
http://localhost:5555/tasks
```

### ❌ Connection refused

**API chưa chạy:**
```bash
docker compose ps api
docker compose restart api
```

## 📝 Example: Test với 10 IDs

Nếu muốn test nhanh với 10 IDs trước:

1. Import workflow như bình thường
2. Sửa node "Parse IDs":
   ```javascript
   const ids = fileContent
     .split('\n')
     .map(id => id.trim())
     .filter(id => id.length > 0)
     .slice(0, 10);  // Chỉ lấy 10 IDs

   return [{
     json: {
       ids: ids,
       total_count: ids.length
     }
   }];
   ```
3. Execute workflow
4. Thời gian: ~30-60 giây

## 📤 Export kết quả

Khi workflow hoàn thành, node "Export CSV" sẽ tạo file CSV.

**Download từ N8N UI:**
- Click vào node "Export CSV"
- Click tab "Output"
- Click "Download" để tải file CSV

**Hoặc query database:**
```bash
# Access database
docker exec -it pcrawler-postgres psql -U pcrawler -d pcrawler

# Query data
SELECT * FROM zalo_oa_companies LIMIT 10;
SELECT COUNT(*) FROM zalo_oa_companies;
```

## 📚 Related Docs

- [Load File IDs Guide](./LOAD-FILE-IDS-GUIDE.md) - Chi tiết kỹ thuật
- [N8N Workflow Import](./N8N-WORKFLOW-IMPORT.md) - Cách import workflows
- [Dynamic Crawl Workflow](./DYNAMIC-CRAWL-WORKFLOW.md) - Workflow architecture
- [LLM Extraction](./LLM-EXTRACTION-GUIDE.md) - Dùng Llama 8B extraction
