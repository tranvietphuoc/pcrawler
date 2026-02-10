# Two-Phase Crawl with LLM Extraction - Complete Guide

## 🎯 Workflow Overview

Workflow này thực hiện crawl 2 phase với LLM extraction:

```
Phase 1: Zalo OA (CSS Selectors - Fast)
  → Get: company_name, phone, website, address, description

Phase 2: Company Websites (Crawl4AI + LLM - Accurate)
  → Extract: email, phone, address từ contact page/footer
  → Sử dụng LLM prompt tiếng Việt
```

## 📋 Flow chi tiết

### Phase 1: Crawl Zalo OA Pages

1. **Manual Trigger** - Start workflow
2. **Read IDs File** - Đọc `/home/node/.n8n-files/zalo_oa_ids.txt`
3. **Parse IDs** - Parse 100 IDs đầu (có thể remove limit)
4. **Phase 1: Crawl Zalo OA**
   - Method: CSS Selectors (fast)
   - Table: `zalo_oa_companies`
   - Fields: company_name, phone, website, address, description
   - Config:
     - `extract_emails: false`
     - `extract_phones: true`
     - `use_llm: false`
     - `batch_size: 50`
     - `max_concurrent: 5`

5. **Wait & Check Status** - Poll cho đến khi completed
6. **Get Zalo OA Data** - Đọc data từ DB

### Phase 2: Crawl Company Websites with LLM

7. **Extract Websites**
   - Filter companies có website
   - Bỏ zalo.me, facebook.com
   - Output: List of websites to crawl

8. **Phase 2: Crawl Websites with LLM**
   - Method: Crawl4AI + LLM extraction
   - Table: `zalo_oa_companies_website`
   - Fields: email, phone, address, description, website, zalo_phone, zalo_address
   - Config:
     - `extract_emails: true`
     - `extract_phones: true`
     - `use_llm: true`
     - `llm_prompt`: Vietnamese extraction prompt
     - `batch_size: 20` (slower vì LLM)
     - `max_concurrent: 3`
     - `timeout: 120s`

9. **Wait & Check Status** - Poll cho đến khi completed
10. **Get Website Data** - Đọc enriched data từ DB

### Final: Export Results

11. **Count Zalo OA** - Count records in table 1
12. **Count Website Data** - Count records in table 2
13. **Export Zalo OA CSV** - Download CSV file
14. **Export Website CSV** - Download enriched CSV file

## 🔧 Key Features

### ✅ Manual Trigger
Workflow có manual trigger để start bằng tay.

### ✅ Code Node thay vì Function Node
Dùng `n8n-nodes-base.code` với `this.helpers.getBinaryDataBuffer()` để đọc file content đúng.

### ✅ Body Parameters
Dùng `sendBody: true` + `bodyParameters` thay vì `bodyParametersJson`:

```json
{
  "sendBody": true,
  "bodyParameters": {
    "parameters": [
      {"name": "table_name", "value": "..."},
      {"name": "ids", "value": "={{ $json.ids }}"}
    ]
  }
}
```

### ✅ Vietnamese LLM Prompt

Prompt được optimize cho website Việt Nam:

```
Bạn là chuyên gia trích xuất thông tin từ website Việt Nam. Hãy phân tích nội dung HTML và tìm:

1. Email liên hệ (thường ở phần Contact, Liên hệ, hoặc footer)
2. Số điện thoại (thường ở phần Contact, Liên hệ, header, hoặc footer)
3. Địa chỉ văn phòng (thường ở phần About, Giới thiệu, hoặc footer)
4. Mô tả ngắn về công ty

Tập trung vào:
- Phần 'Liên hệ', 'Contact', 'Contact Us'
- Phần footer (cuối trang)
- Phần 'Về chúng tôi', 'About', 'Giới thiệu'

Trả về JSON với format:
{
  "email": "email@company.com",
  "phone": "0123456789",
  "address": "123 Đường ABC, Quận XYZ, TP. HCM",
  "description": "Mô tả ngắn về công ty"
}

Nếu không tìm thấy thì để giá trị rỗng "".
```

### ✅ Retry & Polling Logic

- Phase 1 & 2: Check status every 30s until completed
- Initial wait: 10s (Phase 1), 15s (Phase 2)
- Retry loop nếu chưa completed

## 📊 Expected Results

### Phase 1 Output (zalo_oa_companies)
- Input: 100 IDs
- Output: ~100 companies
- With website: ~30-50 companies
- Duration: 3-5 phút

### Phase 2 Output (zalo_oa_companies_website)
- Input: ~30-50 websites
- Output: ~30-50 enriched records
- LLM extraction success: ~70-80%
- Duration: 10-15 phút

### Total
- Duration: 15-20 phút (100 IDs)
- Tables: 2
- CSV exports: 2 files

## 🚀 Usage

### Import Workflow

1. Mở N8N: http://localhost:5678
2. Click "+" → "Import from file"
3. Chọn: `docs/n8n-workflows/two-phase-crawl-with-llm.json`
4. Click "Import"

### Execute Workflow

1. Click "Execute Workflow"
2. Monitor progress:
   - Parse IDs → Check output có 100 IDs
   - Phase 1 → Wait for completion
   - Extract Websites → Check có bao nhiêu websites
   - Phase 2 → Wait for completion (slower)
   - Export → Download 2 CSV files

### Remove Test Limit

Để crawl tất cả 20,262 IDs, edit "Parse IDs" node:

```javascript
// Remove this line:
const limitedIds = ids.slice(0, 100);

// Return all IDs:
return {
  ids: ids,
  total_count: ids.length
};
```

## 🔍 Troubleshooting

### Parse IDs trả về empty array

**Fix**: Re-import workflow. Code node phải dùng `this.helpers.getBinaryDataBuffer()`.

### Phase 2 không extract được data

**Check**:
1. LLM server đang chạy: http://192.168.1.101:4321
2. Model loaded: `meta-llama-3.1-8b-instruct`
3. Check API logs: `docker logs pcrawler-api`

### HTTP Request lỗi "body not sent"

**Fix**: Ensure `sendBody: true` và `bodyParameters` được set đúng.

### Workflow stuck ở Check Status

**Check**:
- Worker đang chạy: `docker logs pcrawler-worker`
- Celery tasks: http://localhost:5555 (Flower)

## 📝 Files

- ✅ `two-phase-crawl-with-llm.json` - Complete workflow với LLM prompt
- 📄 `two-phase-crawl-complete.json` - Old version (reference)
- 📄 `dynamic-crawl-from-file.json` - Simple version (reference)

## 🎯 Next Steps

Sau khi workflow completed:
1. Download 2 CSV files từ N8N UI
2. Check data quality
3. Merge 2 tables nếu cần (join by company_name hoặc zalo_phone)
4. Use data cho CRM, marketing, etc.

---

**TL;DR:**
- Import `two-phase-crawl-with-llm.json`
- Execute workflow
- Wait 15-20 phút
- Download 2 CSV files ✅
