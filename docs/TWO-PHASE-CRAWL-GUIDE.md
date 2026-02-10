# Two-Phase Crawl Workflow Guide

## 🎯 Mục đích

Workflow này thực hiện 2 giai đoạn crawl:
1. **Phase 1**: Crawl Zalo OA pages để lấy thông tin cơ bản (company_name, phone, website, address)
2. **Phase 2**: Crawl websites của companies với LLM để extract thông tin chi tiết (email, phone từ contact/footer)

## 📊 Workflow Flow

```
Manual Trigger
    ↓
Read File (/data/zalo_oa_ids.txt)
    ↓
Parse IDs (100 IDs đầu - có thể tùy chỉnh)
    ↓
═══════════════════════════════════════════
PHASE 1: CRAWL ZALO OA PAGES
═══════════════════════════════════════════
    ↓
POST /n8n/crawl/dynamic
  • Table: zalo_oa_companies
  • Fields: company_name, phone, website, address, description
  • Selectors: CSS selectors cho Zalo OA
  • LLM: Disabled (nhanh hơn)
    ↓
Poll Status (Wait 10s → Check → Loop nếu chưa xong)
    ↓
Get Data từ zalo_oa_companies
    ↓
Extract Websites (filter companies có website)
    ↓
═══════════════════════════════════════════
PHASE 2: CRAWL COMPANY WEBSITES với LLM
═══════════════════════════════════════════
    ↓
POST /n8n/crawl/dynamic
  • Table: zalo_oa_companies_website
  • Fields: company_name, email, phone, address, website
  • LLM: ENABLED (extract từ contact/footer)
  • Prompt: Tự động extract email/phone từ HTML
    ↓
Poll Status (Wait 15s → Check → Loop)
    ↓
Get Data từ zalo_oa_companies_website
    ↓
Count Records (cả 2 bảng)
    ↓
Export CSV (cả 2 bảng)
```

## 📋 Nodes Chi tiết

### 1. Manual Trigger
- **Type**: Manual Trigger
- **Mục đích**: Khởi động workflow thủ công

### 2. Read IDs File
- **Type**: Read Binary File
- **Path**: `/data/zalo_oa_ids.txt`
- **Mục đích**: Đọc file chứa 20,262 Zalo OA IDs

### 3. Parse IDs
- **Type**: Function
- **Code**:
  ```javascript
  const fileContent = items[0].binary.data.data.toString('utf-8');
  const ids = fileContent.split('\n')
    .map(id => id.trim())
    .filter(id => id.length > 0);

  // Limit 100 IDs for testing
  const limitedIds = ids.slice(0, 100);

  return [{
    json: {
      ids: limitedIds,
      total_count: limitedIds.length
    }
  }];
  ```
- **Output**: `{ ids: [...], total_count: 100 }`
- **Note**: Xóa `.slice(0, 100)` để crawl tất cả 20K IDs

### 4. Phase 1: Crawl Zalo OA
- **Type**: HTTP Request
- **Method**: POST
- **URL**: `http://api:8000/n8n/crawl/dynamic`
- **Body**:
  ```json
  {
    "table_name": "zalo_oa_companies",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "phone", "type": "String"},
      {"name": "website", "type": "String"},
      {"name": "address", "type": "String"},
      {"name": "description", "type": "String"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": {{ $json.ids }},
    "selectors": {
      "company_name": ["h1.profile-name", ".oa-name"],
      "phone": ["a[href^='tel:']"],
      "website": ["a[href^='http']"],
      "address": [".contact-address"],
      "description": [".description"]
    },
    "batch_size": 50,
    "max_concurrent": 5,
    "use_llm": false,
    "timeout": 90
  }
  ```
- **Output**: `{ execution_id, status_url, table_name }`

### 5-8. Poll Phase 1 Status
- **Wait 10s** → **Check Status** → **IF Completed?**
  - ✅ Completed → Get Data
  - ❌ Not Done → Wait 30s → Check Again (loop)

### 9. Get Zalo OA Data
- **Type**: HTTP Request
- **URL**: `http://api:8000/tables/zalo_oa_companies/data?limit=10000`
- **Output**: `{ data: [{company_name, phone, website, ...}, ...] }`

### 10. Extract Websites
- **Type**: Function
- **Code**:
  ```javascript
  const companies = items[0].json.data || [];

  // Filter companies có website
  const companiesWithWebsites = companies.filter(company => {
    const website = company.website;
    return website &&
           website.startsWith('http') &&
           !website.includes('zalo.me') &&
           !website.includes('facebook.com');
  });

  const websites = companiesWithWebsites.map((company, idx) => ({
    id: company.id || idx,
    company_name: company.company_name,
    website: company.website,
    zalo_phone: company.phone || '',
    zalo_address: company.address || ''
  }));

  return [{
    json: {
      websites: websites,
      total_websites: websites.length
    }
  }];
  ```
- **Output**: `{ websites: [...], total_websites: N }`

### 11. Phase 2: Crawl Websites with LLM
- **Type**: HTTP Request
- **Method**: POST
- **URL**: `http://api:8000/n8n/crawl/dynamic`
- **Body**:
  ```json
  {
    "table_name": "zalo_oa_companies_website",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "website", "type": "String"},
      {"name": "email", "type": "String"},
      {"name": "phone", "type": "String"},
      {"name": "address", "type": "String"},
      {"name": "description", "type": "String"},
      {"name": "zalo_phone", "type": "String"},
      {"name": "zalo_address", "type": "String"}
    ],
    "url_pattern": "{id}",
    "ids": {{ $json.websites.map(w => w.website) }},
    "batch_size": 20,
    "max_concurrent": 3,
    "extract_emails": true,
    "extract_phones": true,
    "use_llm": true,
    "timeout": 120
  }
  ```
- **Note**:
  - `url_pattern: "{id}"` vì IDs chính là full URLs
  - `use_llm: true` → Llama 8B extract email/phone từ HTML
  - Slower nhưng accurate hơn cho websites phức tạp

### 12-15. Poll Phase 2 Status
- Similar to Phase 1 polling

### 16. Get Website Data
- **URL**: `http://api:8000/tables/zalo_oa_companies_website/data?limit=10000`

### 17-18. Count Records
- Count từ cả 2 bảng để verify

### 19-20. Export CSV
- **Export Zalo OA CSV**: `/tables/zalo_oa_companies/export`
- **Export Website CSV**: `/tables/zalo_oa_companies_website/export`

## 🚀 Cách sử dụng

### Bước 1: Import Workflow

```bash
# 1. Truy cập N8N (incognito mode)
http://localhost:5678

# 2. Click "+" → "Import from file"
# 3. Chọn: docs/n8n-workflows/two-phase-crawl-complete.json
# 4. Click "Save"
```

### Bước 2: Tùy chỉnh (Optional)

**Test với ít IDs trước:**
- Node "Parse IDs" đã limit 100 IDs
- Muốn test 10 IDs: Sửa `.slice(0, 100)` → `.slice(0, 10)`
- Muốn crawl ALL 20K IDs: Xóa dòng `.slice(0, 100)`

**Adjust batch size:**
- Phase 1: `batch_size: 50, max_concurrent: 5`
- Phase 2: `batch_size: 20, max_concurrent: 3` (slower vì LLM)

### Bước 3: Execute Workflow

```bash
# Click "Execute Workflow" button
```

### Bước 4: Monitor Progress

**Trong N8N UI:**
- Xem từng node execution
- Check data output của mỗi node
- Monitor polling loops

**Xem Worker Logs:**
```bash
docker logs pcrawler-worker --tail 100 -f
```

**Xem API Logs:**
```bash
docker logs pcrawler-api --tail 50 -f
```

**Flower UI (Celery tasks):**
```
http://localhost:5555
```

## ⏱️ Thời gian ước tính

### Test với 100 IDs:

**Phase 1 (Zalo OA):**
- Batch size: 50
- Max concurrent: 5
- Time/URL: ~3-5s
- **Total: ~3-5 phút**

**Phase 2 (Websites với LLM):**
- Companies có website: ~30-50 (30-50% có website)
- Batch size: 20
- Max concurrent: 3
- Time/URL: ~10-15s (LLM chậm hơn)
- **Total: ~5-10 phút**

**Tổng cộng: ~10-15 phút** (cho 100 IDs)

### Full 20,262 IDs:

**Phase 1:**
- ~2-3 giờ

**Phase 2:**
- ~6,000-10,000 websites (assume 30-50% có website)
- ~5-8 giờ

**Tổng cộng: ~8-11 giờ**

## 📊 Kết quả

### Bảng 1: zalo_oa_companies

| Field | Type | Example |
|-------|------|---------|
| id | String | 1967905539750115938 |
| url | String | https://oa.zalo.me/1967905539750115938 |
| company_name | String | TRẺ TRÂU |
| phone | String | 0932913326 |
| website | String | https://tretrau.com |
| address | String | 123 Đường ABC, TP.HCM |
| description | String | Công ty... |
| crawled_at | String | 2026-02-10T... |

### Bảng 2: zalo_oa_companies_website

| Field | Type | Example |
|-------|------|---------|
| id | String | Website URL |
| url | String | https://tretrau.com |
| company_name | String | TRẺ TRÂU |
| email | String | contact@tretrau.com |
| phone | String | 028-1234-5678 |
| address | String | 456 Main St, District 1 |
| website | String | https://tretrau.com |
| zalo_phone | String | 0932913326 (từ Phase 1) |
| zalo_address | String | 123 Đường ABC (từ Phase 1) |
| crawled_at | String | 2026-02-10T... |

## 🔧 Troubleshooting

### Lỗi: Phase 1 stuck ở "running"

**Check:**
```bash
docker logs pcrawler-worker --tail 100
```

**Fix:** Giảm batch_size hoặc max_concurrent

### Lỗi: Phase 2 timeout

**Nguyên nhân:** LLM chậm hoặc server không response

**Fix:**
1. Tăng timeout: `timeout: 180` (3 phút)
2. Giảm concurrent: `max_concurrent: 2`
3. Check LM Studio server: http://192.168.1.101:4321

### Lỗi: "Table already exists"

**Không sao** - API tự động handle, sẽ insert vào bảng hiện có

### Extract Websites trả về 0 websites

**Nguyên nhân:** Không có companies nào có website valid

**Check:**
```bash
# Query database
docker exec -it pcrawler-postgres psql -U pcrawler -d pcrawler
SELECT company_name, website FROM zalo_oa_companies LIMIT 10;
```

### LLM extraction empty

**Nguyên nhân:**
1. LM Studio server không chạy
2. Model chưa load
3. Prompt không phù hợp với website structure

**Fix:**
1. Check LM Studio: http://192.168.1.101:4321
2. Test LLM extraction manually với 1 URL
3. Xem logs để debug

## 📝 Tips

### 1. Test Incremental

```javascript
// Trong node "Parse IDs"
// Test 10 IDs trước
const limitedIds = ids.slice(0, 10);

// OK? → 100 IDs
const limitedIds = ids.slice(0, 100);

// OK? → All IDs
const limitedIds = ids; // Xóa slice
```

### 2. Resume từ checkpoint

Nếu workflow bị dừng giữa chừng:

**Phase 1 chưa xong:**
- Chạy lại workflow
- API sẽ crawl lại (có thể duplicate data)
- Hoặc: Query DB để lấy IDs đã crawl, filter ra IDs chưa crawl

**Phase 2 chưa xong:**
- Comment out Phase 1 nodes
- Direct execute từ node "Get Zalo OA Data"

### 3. Parallel Multiple Workflows

Nếu muốn nhanh hơn:
```bash
# Split file thành 4 parts
split -l 5000 /data/zalo_oa_ids.txt /data/zalo_part_

# Tạo 4 workflows riêng
# Mỗi workflow crawl 1 file
# Chạy song song
```

### 4. Monitor Database Size

```bash
# Check database size
docker exec -it pcrawler-postgres psql -U pcrawler -d pcrawler

# Count records
SELECT COUNT(*) FROM zalo_oa_companies;
SELECT COUNT(*) FROM zalo_oa_companies_website;

# Check duplicates
SELECT company_name, COUNT(*) as count
FROM zalo_oa_companies
GROUP BY company_name
HAVING COUNT(*) > 1;
```

## 📚 Related Docs

- [Load File IDs Guide](./LOAD-FILE-IDS-GUIDE.md)
- [LLM Extraction Guide](./LLM-EXTRACTION-GUIDE.md)
- [Dynamic Crawl Workflow](./DYNAMIC-CRAWL-WORKFLOW.md)
- [API Reference](../REFERENCE.md)
