# Load File IDs vào N8N Workflow

## 🎯 Vấn đề

Bạn có file `zalo_oa_ids.txt` với **20,262 IDs** và muốn load vào N8N workflow để crawl.

## ✅ Giải pháp

### Bước 1: Mount file vào N8N container

File `docker-compose.yml` đã được cập nhật với volume mount:

```yaml
n8n:
  volumes:
    - ./scripts/examples:/data:z  # Mount data files
```

Trong N8N container, file sẽ ở: `/data/zalo_oa_ids.txt`

### Bước 2: Restart N8N để apply mount

```bash
docker compose restart n8n

# Kiểm tra file đã mount chưa:
docker exec -it pcrawler-n8n ls -lh /data/
docker exec -it pcrawler-n8n head -5 /data/zalo_oa_ids.txt
```

### Bước 3: Import workflow mới

Workflow mới đã được tạo: `docs/n8n-workflows/dynamic-crawl-from-file.json`

**Import vào N8N:**
1. Truy cập http://localhost:5678
2. Click **"Add workflow"**
3. Click **"Import from file"**
4. Chọn `docs/n8n-workflows/dynamic-crawl-from-file.json`
5. Click **"Save"**

## 📋 Workflow Flow

```
1. Read IDs File (/data/zalo_oa_ids.txt)
   ↓
2. Parse IDs (split by newline, remove empty)
   ↓
3. Start Crawl (POST to API với 20K+ IDs)
   ↓
4. Wait 10s
   ↓
5. Check Status
   ↓
6. Is Completed?
   ├─ Yes → Get Data → Get Count → Export CSV
   └─ No  → Wait 30s → Check Status (loop)
```

## 🔍 Chi tiết các Node

### Node 1: Read IDs File
- **Type:** Read Binary File
- **Path:** `/data/zalo_oa_ids.txt`
- Đọc toàn bộ file (20K+ lines)

### Node 2: Parse IDs
- **Type:** Function
- **Code:**
  ```javascript
  // Parse file content to array of IDs
  const fileContent = items[0].binary.data.data.toString('utf-8');
  const ids = fileContent
    .split('\n')
    .map(id => id.trim())
    .filter(id => id.length > 0);

  return [{
    json: {
      ids: ids,
      total_count: ids.length
    }
  }];
  ```
- Output: `{ "ids": [...], "total_count": 20262 }`

### Node 3: Start Crawl
- **Type:** HTTP Request
- **URL:** `http://api:8000/n8n/crawl/dynamic`
- **Body:** Full config với `{{ $json.ids }}` từ node Parse
- **Config:**
  - `batch_size: 100` - Crawl 100 URLs/batch
  - `max_concurrent: 5` - Max 5 concurrent requests
  - `timeout: 90` - 90s timeout cho Zalo
  - `use_llm: false` - Dùng selector extraction (nhanh hơn)

### Nodes 4-10: Status Polling & Export
- Giống workflow cũ
- Polling mỗi 30s cho đến khi xong
- Export CSV khi completed

## 🚀 Cách sử dụng

### 1. Restart N8N (nếu chưa làm)
```bash
docker compose restart n8n
```

### 2. Verify file mount
```bash
docker exec -it pcrawler-n8n cat /data/zalo_oa_ids.txt | wc -l
# Output: 20262
```

### 3. Import workflow
- Vào http://localhost:5678
- Import `docs/n8n-workflows/dynamic-crawl-from-file.json`

### 4. Execute workflow
- Click **"Execute Workflow"**
- Workflow sẽ:
  - Đọc 20,262 IDs từ file
  - Gửi request crawl toàn bộ
  - Poll status mỗi 30s
  - Export CSV khi xong

### 5. Monitor progress
```bash
# Xem worker logs:
docker logs pcrawler-worker --tail 100 -f

# Xem API logs:
docker logs pcrawler-api --tail 50 -f

# Xem N8N logs:
docker logs pcrawler-n8n --tail 50 -f
```

## ⚙️ Tùy chỉnh

### Thay đổi file path
Nếu muốn dùng file khác:

1. **Mount thêm folder:**
   ```yaml
   n8n:
     volumes:
       - ./your-data-folder:/custom-data:z
   ```

2. **Update node "Read IDs File":**
   - Change path: `/custom-data/your-file.txt`

### Thay đổi batch config
Edit node "Start Crawl" → bodyParametersJson:

```json
{
  "batch_size": 50,        // Giảm xuống 50 nếu quá nhiều errors
  "max_concurrent": 3,     // Giảm xuống 3 nếu server chậm
  "timeout": 120           // Tăng lên 120s nếu cần
}
```

### Bật LLM extraction
Edit node "Start Crawl":

```json
{
  "use_llm": true,  // Bật LLM
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "tax_code", "type": "String"},
    {"name": "address", "type": "String"},
    {"name": "phone", "type": "String"},
    {"name": "email", "type": "String"}
  ]
}
```

**⚠️ Lưu ý:** LLM sẽ chậm hơn selector-based extraction.

## 🐛 Troubleshooting

### Lỗi: "ENOENT: no such file or directory"

**Nguyên nhân:** File chưa được mount vào container.

**Fix:**
```bash
# 1. Restart N8N
docker compose restart n8n

# 2. Kiểm tra file có tồn tại không:
docker exec -it pcrawler-n8n ls -la /data/
```

### Lỗi: "Cannot read property 'data' of undefined"

**Nguyên nhân:** Node "Read IDs File" chưa execute.

**Fix:**
- Click vào node "Read IDs File"
- Click "Execute Node" để test

### Workflow stuck ở polling

**Nguyên nhân:** Worker chưa chạy hoặc quá tải.

**Check:**
```bash
# Worker có chạy không?
docker compose ps worker

# Xem worker logs:
docker logs pcrawler-worker --tail 100 -f

# Check task queue:
# Truy cập http://localhost:5555 (Flower UI)
```

### Too many IDs, timeout

**Nguyên nhân:** 20K IDs quá lớn cho 1 request.

**Fix 1: Giảm batch size**
```json
{
  "batch_size": 50,  // Giảm từ 100 → 50
  "max_concurrent": 3
}
```

**Fix 2: Split file thành nhiều phần**
```bash
# Split file thành 4 files (mỗi file ~5K IDs)
cd scripts/examples
split -l 5000 zalo_oa_ids.txt zalo_oa_ids_part_

# Tạo 4 workflows riêng, mỗi workflow crawl 1 file
```

## 📊 Ước tính thời gian

Với **20,262 IDs**:
- Batch size: 100
- Max concurrent: 5
- Avg time/URL: 3-5s

**Thời gian ước tính:**
- Total batches: 203 batches (20262 / 100)
- Time per batch: ~60-100s (100 URLs / 5 concurrent * 3-5s)
- **Total time: ~3-5 giờ**

**Tips để nhanh hơn:**
1. Tăng `max_concurrent: 10` (nếu server đủ mạnh)
2. Giảm `timeout: 60` (nếu Zalo load nhanh)
3. Tắt `use_llm: false` (selector nhanh hơn)

## 📚 Related Docs

- [N8N Workflow Import Guide](./N8N-WORKFLOW-IMPORT.md)
- [Dynamic Crawl Workflow Guide](./DYNAMIC-CRAWL-WORKFLOW.md)
- [LLM Extraction Guide](./LLM-EXTRACTION-GUIDE.md)
- [API Reference](../REFERENCE.md)
