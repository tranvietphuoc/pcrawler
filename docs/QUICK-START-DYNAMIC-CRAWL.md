# Quick Start - Dynamic Crawl Workflow

Hướng dẫn nhanh để crawl 20k+ Zalo OA pages (hoặc bất kỳ trang nào khác).

## 🚀 Setup trong 3 bước

### 1. Start Services

```bash
# Start PostgreSQL, Redis, API, Worker
docker compose up -d

# Kiểm tra services
docker compose ps
```

### 2. Tạo Table (hoặc để API tự tạo)

**Option A: Tạo thủ công trước**
```bash
curl -X POST http://localhost:8000/tables \
  -H "Content-Type: application/json" \
  -d '{
    "name": "zalo_oa_companies",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "phone", "type": "String"},
      {"name": "email", "type": "String"},
      {"name": "website", "type": "String"},
      {"name": "address", "type": "String"}
    ]
  }'
```

**Option B: Để API tự tạo** (khi gọi crawl lần đầu)

### 3. Bắt đầu Crawl

```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "zalo_oa_companies",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "phone", "type": "String"},
      {"name": "email", "type": "String"},
      {"name": "website", "type": "String"},
      {"name": "address", "type": "String"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["1967905539750115938", "1234567890123456789"],
    "selectors": {
      "company_name": ["h1.profile-name", ".oa-name"],
      "phone": ["a[href^=\"tel:\"]"],
      "email": ["a[href^=\"mailto:\"]"],
      "address": [".contact-address"],
      "website": ["a.website-link"]
    },
    "batch_size": 100,
    "max_concurrent": 5
  }'
```

**Response:**
```json
{
  "execution_id": "abc-123",
  "status": "queued",
  "status_url": "/n8n/status/abc-123",
  "results_url": "/n8n/results/abc-123"
}
```

## 📊 Theo dõi Progress

### Check Status
```bash
curl http://localhost:8000/n8n/status/abc-123
```

### Watch Progress
```bash
watch -n 5 "curl -s http://localhost:8000/tables/zalo_oa_companies/count | jq"
```

### View Data
```bash
# Lấy 50 records đầu
curl "http://localhost:8000/tables/zalo_oa_companies/data?limit=50&offset=0" | jq

# Export CSV
curl http://localhost:8000/tables/zalo_oa_companies/export -o data.csv
```

## 📝 Load IDs từ File

Nếu có file chứa 20k IDs:

```bash
# ids.txt
1967905539750115938
1234567890123456789
9876543210987654321
...

# Convert sang JSON array
IDS=$(cat ids.txt | jq -R -s -c 'split("\n") | map(select(length > 0))')

# Call API
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d "{
    \"table_name\": \"zalo_oa_companies\",
    \"url_pattern\": \"https://oa.zalo.me/{id}\",
    \"ids\": $IDS,
    \"selectors\": {
      \"company_name\": [\"h1.profile-name\"]
    },
    \"batch_size\": 100
  }"
```

## 🔧 Tùy chỉnh cho từng trang

### Ví dụ: Trang khác với selectors khác

```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "linkedin_companies",
    "url_pattern": "https://linkedin.com/company/{id}",
    "ids": ["microsoft", "google", "facebook"],
    "selectors": {
      "company_name": ["h1.org-top-card-summary__title"],
      "industry": [".org-top-card-summary__industry"],
      "followers": [".org-top-card-summary__followers-count"]
    },
    "batch_size": 50,
    "max_concurrent": 3,
    "timeout": 45
  }'
```

## 🎯 N8N Integration

Import workflow từ file:
```
docs/n8n-workflows/dynamic-crawl-zalo-oa.json
```

Hoặc tạo workflow mới với các nodes:
1. **Load IDs** - Set node với danh sách IDs
2. **Start Crawl** - HTTP Request POST /n8n/crawl/dynamic
3. **Wait** - Wait 10s
4. **Check Status** - HTTP Request GET /n8n/status/{exec_id}
5. **Is Completed?** - IF node kiểm tra status
6. **Get Data** - HTTP Request GET /tables/{name}/data
7. **Export CSV** - HTTP Request GET /tables/{name}/export

## 🐛 Troubleshooting

### Lỗi: "Table already exists"
```bash
# List tables
curl http://localhost:8000/tables

# Drop table (nếu cần)
# TODO: Add delete table endpoint
```

### Lỗi: "Too many requests"
```
Solution: Giảm max_concurrent từ 5 xuống 3
```

### Không extract được data
```
Solution:
1. Test với 1 URL trước
2. Kiểm tra selectors bằng DevTools
3. Thêm wait_for_selectors nếu cần
```

## 📚 Docs

- [Full Documentation](./DYNAMIC-CRAWL-WORKFLOW.md)
- [N8N Guide](../N8N.md)
- [API Reference](../REFERENCE.md)

## ⚡ Performance

Với 20,000 URLs:
- Batch size: 100
- Max concurrent: 5
- Avg 3s/URL

**Ước tính: ~3-4 giờ** để hoàn thành toàn bộ.

Monitor:
```bash
# Celery tasks
docker compose logs -f worker

# Database count
watch -n 10 "curl -s http://localhost:8000/tables/zalo_oa_companies/count"
```
