# Dynamic Crawl Workflow - N8N Integration

Workflow chung để cào dữ liệu từ bất kỳ trang web nào với table động và URL pattern linh hoạt.

## 🎯 Tổng quan

Workflow này cho phép bạn:
- ✅ Tạo table động với schema tùy chỉnh
- ✅ Cào dữ liệu từ hàng chục nghìn URLs
- ✅ Tự động phân chia thành batches
- ✅ Crawl song song với giới hạn concurrent
- ✅ Lưu kết quả vào table chỉ định
- ✅ Theo dõi tiến trình real-time
- ✅ Export dữ liệu ra CSV

## 📋 Flow hoàn chỉnh

```mermaid
graph TB
    A[N8N Workflow] --> B[POST /n8n/crawl/dynamic]
    B --> C{Table tồn tại?}
    C -->|Không| D[Tạo table với schema]
    C -->|Có| E[Kiểm tra schema]
    D --> F[Build URLs từ pattern + IDs]
    E --> F
    F --> G[Chia thành batches]
    G --> H[Dispatch vào Celery]
    H --> I[Celery Worker]
    I --> J[Crawl từng batch]
    J --> K[Extract data]
    K --> L[Lưu vào table]
    L --> M{Còn batch?}
    M -->|Có| J
    M -->|Không| N[Hoàn thành]
    N --> O[GET /tables/{table_name}/data]
```

## 🚀 API Endpoints

### 1. Tạo Table (Optional)

Nếu muốn tạo table trước, sử dụng endpoint này:

```http
POST /tables
Content-Type: application/json

{
  "name": "zalo_oa_companies",
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "phone", "type": "String"},
    {"name": "email", "type": "String"},
    {"name": "website", "type": "String"},
    {"name": "address", "type": "String"}
  ]
}
```

**Hoặc** để API tự động tạo trong bước tiếp theo.

### 2. Bắt đầu Crawl với Dynamic Workflow

```http
POST /n8n/crawl/dynamic
Content-Type: application/json

{
  "table_name": "zalo_oa_companies",
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "phone", "type": "String"},
    {"name": "email", "type": "String"},
    {"name": "website", "type": "String"},
    {"name": "address", "type": "String"}
  ],
  "url_pattern": "https://oa.zalo.me/{id}",
  "ids": [
    "1967905539750115938",
    "1234567890123456789",
    "9876543210987654321"
  ],
  "selectors": {
    "company_name": ["h1.profile-name", ".oa-name", "meta[property='og:title']"],
    "phone": ["a[href^='tel:']", ".contact-phone"],
    "email": ["a[href^='mailto:']", ".contact-email"],
    "address": [".contact-address", ".location"],
    "website": ["a.website-link", ".official-website"]
  },
  "batch_size": 100,
  "max_concurrent": 5,
  "extract_emails": true,
  "extract_phones": true,
  "wait_for_selectors": [".profile-name", ".oa-name"],
  "timeout": 30
}
```

**Response:**

```json
{
  "execution_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "queued",
  "status_url": "/n8n/status/550e8400-e29b-41d4-a716-446655440000",
  "results_url": "/n8n/results/550e8400-e29b-41d4-a716-446655440000",
  "callback_url": null
}
```

### 3. Kiểm tra Status

```http
GET /n8n/status/{execution_id}
```

**Response:**

```json
{
  "execution_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "running",
  "progress": 45,
  "message": "Processing batch 45 of 100",
  "error": null,
  "started_at": "2025-01-15T10:30:00Z",
  "completed_at": null
}
```

### 4. Lấy dữ liệu từ Table

```http
GET /tables/{table_name}/data?limit=50&offset=0
```

**Response:**

```json
{
  "table_name": "zalo_oa_companies",
  "total_count": 20000,
  "data": [
    {
      "id": "1967905539750115938",
      "url": "https://oa.zalo.me/1967905539750115938",
      "company_name": "Công ty ABC",
      "phone": "+84123456789",
      "email": "contact@abc.com",
      "website": "https://abc.com",
      "address": "123 Đường XYZ, TP.HCM",
      "crawled_at": "2025-01-15T10:30:00Z"
    }
  ],
  "limit": 50,
  "offset": 0
}
```

### 5. Export CSV

```http
GET /tables/{table_name}/export
```

Response: File CSV stream

### 6. Lấy thống kê

```http
GET /tables/{table_name}/count
```

**Response:**

```json
{
  "count": 20000
}
```

## 🔧 Tham số cấu hình

### Request Parameters

| Tham số | Bắt buộc | Mô tả | Mặc định |
|---------|----------|-------|----------|
| `table_name` | ✅ | Tên bảng lưu kết quả | - |
| `schema_def` | ⚠️ | Schema cho table (bỏ qua nếu table đã tồn tại) | - |
| `url_pattern` | ✅ | Pattern URL với `{id}` placeholder | - |
| `ids` | ✅ | Danh sách IDs để build URLs | - |
| `selectors` | ✅ | CSS selectors để extract data | - |
| `batch_size` | ❌ | Số URLs mỗi batch (1-1000) | 100 |
| `max_concurrent` | ❌ | Số crawl đồng thời (1-20) | 5 |
| `extract_emails` | ❌ | Tự động extract emails | true |
| `extract_phones` | ❌ | Tự động extract phones | true |
| `wait_for_selectors` | ❌ | Chờ selector trước khi parse | null |
| `timeout` | ❌ | Timeout mỗi page (5-120s) | 30 |
| `callback_url` | ❌ | Webhook URL khi hoàn thành | null |

### Schema Types

Các kiểu dữ liệu hỗ trợ:
- `String` - Chuỗi ký tự
- `Integer` - Số nguyên
- `Float` - Số thực
- `Boolean` - True/False
- `DateTime` - Thời gian
- `JSON` - Object/Array

## 📝 Ví dụ N8N Workflow

### Workflow đầy đủ cho Zalo OA

```json
{
  "nodes": [
    {
      "name": "Load IDs from File",
      "type": "n8n-nodes-base.readBinaryFile",
      "parameters": {
        "filePath": "/data/zalo_oa_ids.txt"
      }
    },
    {
      "name": "Split IDs",
      "type": "n8n-nodes-base.splitInBatches",
      "parameters": {
        "batchSize": 20000
      }
    },
    {
      "name": "Start Crawl",
      "type": "n8n-nodes-base.httpRequest",
      "parameters": {
        "method": "POST",
        "url": "http://localhost:8000/n8n/crawl/dynamic",
        "bodyParameters": {
          "parameters": [
            {
              "name": "table_name",
              "value": "zalo_oa_companies_2025"
            },
            {
              "name": "schema_def",
              "value": "={{ [{name: 'company_name', type: 'String'}, {name: 'phone', type: 'String'}] }}"
            },
            {
              "name": "url_pattern",
              "value": "https://oa.zalo.me/{id}"
            },
            {
              "name": "ids",
              "value": "={{ $json.ids }}"
            },
            {
              "name": "selectors",
              "value": {
                "company_name": ["h1.profile-name"],
                "phone": ["a[href^='tel:']"]
              }
            },
            {
              "name": "batch_size",
              "value": 100
            }
          ]
        }
      }
    },
    {
      "name": "Poll Status",
      "type": "n8n-nodes-base.httpRequest",
      "parameters": {
        "method": "GET",
        "url": "={{ $json.status_url }}",
        "options": {
          "timeout": 300000
        }
      }
    },
    {
      "name": "Wait Until Complete",
      "type": "n8n-nodes-base.wait",
      "parameters": {
        "resume": "webhook",
        "amount": 60
      }
    },
    {
      "name": "Get Results",
      "type": "n8n-nodes-base.httpRequest",
      "parameters": {
        "method": "GET",
        "url": "http://localhost:8000/tables/zalo_oa_companies_2025/data",
        "qs": {
          "limit": 1000,
          "offset": 0
        }
      }
    },
    {
      "name": "Export CSV",
      "type": "n8n-nodes-base.httpRequest",
      "parameters": {
        "method": "GET",
        "url": "http://localhost:8000/tables/zalo_oa_companies_2025/export"
      }
    }
  ]
}
```

## ⚡ Performance Tips

### Tối ưu hóa cho 20k+ URLs

1. **Batch Size**:
   - Nhỏ (50-100): Phù hợp với trang phức tạp, cần nhiều thời gian
   - Lớn (200-500): Phù hợp với trang đơn giản, nhanh

2. **Max Concurrent**:
   - 5-10: An toàn, ít bị block
   - 10-20: Nhanh hơn nhưng dễ bị rate limit

3. **Timeout**:
   - Trang nhanh: 10-15s
   - Trang chậm: 30-60s

### Ước tính thời gian

```
Ví dụ: 20,000 URLs
- Batch size: 100
- Max concurrent: 5
- Avg time per URL: 3s

Thời gian ước tính:
= (20,000 / 5) * 3s
= 4,000 * 3s
= 12,000s
≈ 3.3 giờ
```

## 🛠 Troubleshooting

### Lỗi thường gặp

**1. Table already exists**
```
Solution: Bỏ qua schema_def hoặc đổi table_name
```

**2. Too many concurrent requests**
```
Solution: Giảm max_concurrent xuống 3-5
```

**3. Timeout errors**
```
Solution: Tăng timeout hoặc thêm wait_for_selectors
```

**4. No data extracted**
```
Solution: Kiểm tra lại selectors, thử crawl 1 URL thủ công
```

## 📊 Monitoring

### Theo dõi qua logs

```bash
# Xem logs của execution
curl http://localhost:8000/n8n/status/{execution_id}

# Xem progress real-time
watch -n 5 "curl -s http://localhost:8000/tables/{table_name}/count"
```

### Dashboard

```bash
# Flower (Celery monitoring)
celery -A app.tasks.celery_app flower

# Truy cập: http://localhost:5555
```

## 🔐 Security Notes

1. **Rate Limiting**: Tự động retry với exponential backoff
2. **Circuit Breaker**: Dừng crawl nếu quá nhiều lỗi
3. **Data Validation**: Validate schema trước khi insert
4. **Error Handling**: Lỗi 1 URL không ảnh hưởng đến URLs khác

## 📚 Related Docs

- [N8N Integration Guide](../N8N.md)
- [API Reference](../REFERENCE.md)
