# Google Search Enrich - Tìm Website và Contact Info Tự Động

## Tính Năng Mới

Khi crawl Zalo OA **không có website**, hệ thống tự động:
1. **Google search** theo tên công ty
2. **Lấy kết quả đầu tiên** (website chính thức)
3. **Crawl website đó** để extract:
   - Email
   - Phone (từ website)
   - Facebook fanpage
   - Zalo link (nếu có)

---

## Cách Hoạt Động

### Flow Diagram

```
Crawl Zalo OA
  ↓
Parse data (company_name, phone, descriptions, ...)
  ↓
Có website?
  ├─ YES → (optional) Enrich từ website (nếu enrich_website=true)
  └─ NO  → Google Search tên công ty
              ↓
          Lấy kết quả đầu tiên
              ↓
          Crawl website → Extract email, phone, facebook
              ↓
          Merge vào data
```

### Logic Chi Tiết

**File**: `app/engine/crawl.py`

1. **`google_search_first_result(query)`**
   - Search Google với query = tên công ty
   - Parse HTML kết quả Google
   - Extract URL đầu tiên từ organic results
   - Filter các domain junk (youtube.com, facebook.com/pages)
   - Return URL hoặc None

2. **`enrich_from_google_search(company_name)`**
   - Gọi `google_search_first_result(company_name)`
   - Nếu có URL → save vào `data["website"]`
   - Crawl URL đó bằng `enrich_from_website()`
   - Extract email, phone, facebook từ website
   - Return dict với các fields đã extract

3. **Integration trong `_crawl_url_impl`**
   ```python
   # Step 2.6: Enrich from Google search (if NO website and Google enrich enabled)
   if config.get("enrich_google", False) and not data.get("website"):
       company_name = data.get("company_name")
       if company_name:
           enriched = await enrich_from_google_search(
               company_name,
               proxy=config.get("proxy"),
               timeout=timeout_sec,
           )
           data.update(enriched)
   ```

---

## Configuration

### Workflow JSON

**File**: `docs/n8n-workflows/zalo-oa-full-pipeline.json`

**Node "Crawl Zalo OA Pages"** → JSON Body:

```json
{
  "table_name": "zalo_oa_companies",
  "url_pattern": "https://oa.zalo.me/{id}",
  "ids": [...],
  "selectors": {...},
  "extraction_strategy": "lxml",

  "enrich_website": false,     // Tắt enrich từ website có sẵn
  "enrich_google": true,        // ✅ BẬT Google enrich (MỚI!)

  "batch_size": 10,
  "max_concurrent": 2,
  "timeout": 90
}
```

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `enrich_website` | bool | false | Enrich từ website đã có (từ Zalo OA) |
| `enrich_google` | bool | false | **Google search nếu KHÔNG có website** |

**Priority**:
1. Nếu **có website** từ Zalo OA → dùng `enrich_website` (nếu bật)
2. Nếu **không có website** → dùng `enrich_google` (nếu bật)

---

## Example

### Input (Zalo OA Data)

```json
{
  "source_url": "https://oa.zalo.me/123456789",
  "company_name": "Công Ty TNHH ABC",
  "business_type": "Doanh nghiệp",
  "phone": "0901234567",
  "descriptions": "Sản xuất và kinh doanh...",
  "website": null,              // ← KHÔNG CÓ WEBSITE
  "zalo_link": "https://oa.zalo.me/123456789"
}
```

### Processing

1. **Google Search**: Query = "Công Ty TNHH ABC"
2. **Kết quả đầu tiên**: `https://abccompany.vn`
3. **Crawl abccompany.vn**:
   - Extract email: `contact@abccompany.vn`
   - Extract phone: `0281234567`
   - Extract facebook: `https://facebook.com/abccompany`

### Output (Enriched Data)

```json
{
  "source_url": "https://oa.zalo.me/123456789",
  "company_name": "Công Ty TNHH ABC",
  "business_type": "Doanh nghiệp",
  "phone": "0901234567",
  "descriptions": "Sản xuất và kinh doanh...",
  "website": "https://abccompany.vn",           // ✅ Tìm thấy từ Google
  "email": "contact@abccompany.vn",             // ✅ Từ website
  "phone_website": "0281234567",                // ✅ Từ website
  "facebook": "https://facebook.com/abccompany", // ✅ Từ website
  "zalo_link": "https://oa.zalo.me/123456789"
}
```

---

## Testing

### Test với 1 URL

```bash
# Restart worker để load code mới
docker restart pcrawler-worker

# Test API endpoint
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_google_enrich",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["123456789"],
    "selectors": {
      "company_name": [".main__name"],
      "business_type": [".main__profile-type"],
      "website": [".profile__list-item a[href^=\"http\"]"]
    },
    "extraction_strategy": "lxml",
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 90
  }'

# Check logs
docker logs pcrawler-worker --tail 50 -f

# Expected log output:
# [Enrich Google] No website found, searching Google for: Công Ty TNHH ABC
# [Google Search] First result for 'Công Ty TNHH ABC': https://abccompany.vn
# [Enrich] Found from https://abccompany.vn: ['email', 'phone_website', 'facebook']
# [Enrich Google] Found from Google search 'Công Ty TNHH ABC' → https://abccompany.vn: ['email', 'phone_website', 'facebook']
```

### Test trong N8N Workflow

1. **Import workflow**: `docs/n8n-workflows/zalo-oa-full-pipeline.json`
2. **Sửa node "Load OA IDs"** → JSON Body:
   ```json
   {
     "file_name": "zalo_oa_ids.test.txt",
     "limit": 5
   }
   ```
3. **Execute workflow**
4. **Check database**:
   ```sql
   SELECT
     company_name,
     website,
     email,
     phone_website,
     facebook
   FROM zalo_oa_companies
   WHERE website IS NOT NULL
   LIMIT 10;
   ```

---

## Performance

### Time Estimate

**Per URL** (nếu không có website):
- Google search: ~2-3s
- Crawl website: ~3-5s
- **Total**: ~5-8s thêm

**Batch 10,000 URLs**:
- Giả sử 50% không có website = 5,000 URLs
- 5,000 × 7s = ~9.7 giờ thêm
- **Total estimate**: ~15-20 giờ (thay vì 5.5 giờ)

### Optimization

1. **Chỉ bật cho URLs quan trọng**:
   ```json
   {
     "enrich_google": true,
     "batch_size": 5  // Giảm batch size để tránh timeout
   }
   ```

2. **Filter trước**: Chỉ crawl những OA có số phone/descriptions đầy đủ

3. **Proxy rotation** (future): Tránh Google block

---

## Troubleshooting

### Google Block

**Symptom**: Log shows "No valid results" hoặc timeout

**Cause**: Google phát hiện bot traffic

**Fix**:
1. Implement proxy rotation
2. Add random delays
3. Use Google Custom Search API (paid)

### Sai Website

**Symptom**: Google trả về website không liên quan

**Cause**: Tên công ty quá chung hoặc trùng tên

**Fix**: Filter bằng tay hoặc thêm keywords (e.g., "+ Việt Nam")

### Timeout

**Symptom**: Task timeout sau 90s

**Cause**: Google + website crawl mất quá nhiều thời gian

**Fix**: Tăng timeout trong workflow:
```json
{
  "timeout": 120  // 2 phút
}
```

---

## Summary

✅ **Tự động tìm website** qua Google search
✅ **Extract contact info** từ website tìm được
✅ **Chỉ chạy khi KHÔNG có website** (không duplicate effort)
✅ **Config linh động** (`enrich_google: true/false`)
✅ **Compatible** với workflow hiện tại

**Trade-off**: Chậm hơn ~7s/URL nhưng **tăng data quality đáng kể** 🚀
