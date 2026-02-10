# N8N Workflow Import Guide

## 🎯 Vấn đề

N8N workflows không thể load trực tiếp từ file JSON do permission requirements. Workflows cần được import qua N8N UI hoặc API.

## ✅ Cách Import Workflows

### Option 1: Import qua N8N UI (Khuyến nghị)

1. **Truy cập N8N:**
   ```
   http://localhost:5678
   ```

2. **Login** (nếu đã setup credentials)

3. **Import workflow:**
   - Click **"Add workflow"** (góc trên bên phải)
   - Click **"Import from file"**
   - Chọn file JSON từ `docs/n8n-workflows/`:
     - `test-api.json` - Test đơn giản
     - `dynamic-crawl-simple.json` - Full workflow với polling
     - `dynamic-crawl-zalo-oa.json` - Zalo OA specific

4. **Save workflow**

### Option 2: Import qua API

```bash
# Get workflows directory
cd docs/n8n-workflows

# Import workflow via N8N API
curl -X POST http://localhost:5678/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d @dynamic-crawl-simple.json
```

**Note:** Nếu N8N có authentication, cần thêm header:
```bash
curl -X POST http://localhost:5678/api/v1/workflows \
  -H "Content-Type: application/json" \
  -H "X-N8N-API-KEY: your-api-key" \
  -d @dynamic-crawl-simple.json
```

### Option 3: Copy-Paste Workflow JSON

1. Mở file workflow JSON (vd: `dynamic-crawl-simple.json`)
2. Copy toàn bộ nội dung
3. Trong N8N UI:
   - Click **"Add workflow"**
   - Click **"Import from URL or File"**
   - Paste JSON vào
   - Click **"Import"**

## 📋 Workflows Available

### 1. test-api.json
**Mục đích:** Test API endpoint nhanh

**Flow:**
```
POST /n8n/crawl/dynamic → Wait 3s → GET Status
```

**Sử dụng:** Kiểm tra API có hoạt động không

### 2. dynamic-crawl-simple.json
**Mục đích:** Full workflow với status polling và export

**Flow:**
```
Start Crawl → Wait 5s → Check Status →
  ├─ Completed → Get Data → Export CSV
  └─ Not Done → Wait 10s → Check Status (loop)
```

**Sử dụng:** Production workflow cho Zalo OA hoặc bất kỳ site nào

### 3. dynamic-crawl-zalo-oa.json
**Mục đích:** Tối ưu cho Zalo OA với config sẵn

**Flow:** Giống dynamic-crawl-simple nhưng có:
- Config sẵn selectors cho Zalo OA
- Timeout 90s
- Batch size 50, max concurrent 5

## 🔧 Sau khi Import

1. **Kiểm tra API URL:**
   - Mở workflow
   - Check node "POST Dynamic Crawl"
   - URL phải là: `http://api:8000/n8n/crawl/dynamic`

2. **Customize config:**
   - Edit `table_name`
   - Edit `ids` array
   - Adjust `selectors` nếu cần

3. **Execute workflow:**
   - Click **"Execute Workflow"**
   - Xem kết quả trong N8N UI

## 🐛 Troubleshooting

### "User attempted to access a workflow without permissions"

**Nguyên nhân:** N8N không cho phép access workflows không thuộc owner.

**Fix:**
1. Login vào N8N với account đã tạo workflow
2. Hoặc re-import workflow qua UI/API

### Workflow không execute

**Check:**
1. API container đang chạy: `docker compose ps api`
2. URL đúng: `http://api:8000` (internal docker network)
3. Credentials nếu có

### Workflow stuck ở "queued"

**Check:**
1. Worker container đang chạy: `docker compose ps worker`
2. Xem worker logs: `docker logs pcrawler-worker --tail 50`
3. Redis đang chạy: `docker compose ps redis`

## 📚 Example: Import All Workflows

```bash
# Vào thư mục workflows
cd docs/n8n-workflows

# Import tất cả workflows (cần N8N API key nếu có auth)
for file in *.json; do
  echo "Importing $file..."
  curl -X POST http://localhost:5678/api/v1/workflows \
    -H "Content-Type: application/json" \
    -d @"$file"
done
```

## 🎯 Quick Start

**Cách nhanh nhất:**

1. Truy cập: http://localhost:5678
2. Click **"Add workflow"**
3. Click **"Import from file"**
4. Chọn `docs/n8n-workflows/dynamic-crawl-simple.json`
5. Click **"Save"**
6. Click **"Execute Workflow"**

Done! Workflow sẽ crawl và return data.

## 📖 Related Docs

- [Dynamic Crawl Workflow Guide](./DYNAMIC-CRAWL-WORKFLOW.md)
- [LLM Extraction Guide](./LLM-EXTRACTION-GUIDE.md)
- [API Reference](../REFERENCE.md)
