# ✅ Google Sheets Integration - Thay CSV Export

## 🎯 Yêu cầu người dùng

"Sửa workflow 1 chút, ở cuối workflow thay vì export csv, hãy tạo một google sheets, sau đó append vào các cột business_type, company_name, website_url, phone(zalo), phone(website), email, facebook, description, không show source_url và oa id (vì lý do bảo mật)"

## 🔧 Thay đổi

### 1. Nodes bị xóa (CSV Export):
- ❌ **Export Zalo OA CSV** - CSV export của Phase 1
- ❌ **Export Website CSV** - CSV export của Phase 2

### 2. Nodes mới (Google Sheets):
- ✅ **Format Data for Sheets** - Map fields theo yêu cầu
- ✅ **Append to Google Sheets** - Append data vào Google Sheets

### 3. Workflow Flow mới:

```
1. Manual Trigger
2. Read IDs File
3. Parse IDs
4. Phase 1: Crawl Zalo OA (CSS selectors)
5. Wait & Check Status
6. Get Zalo Results
7. Phase 2: Crawl Websites (LLM extraction)
8. Wait & Check Status
9. Get Website Data
10. Format Data for Sheets ⭐ NEW
11. Append to Google Sheets ⭐ NEW
```

---

## 📊 Google Sheets Columns

### Columns được include (8 cột):

| # | Column Name | Source | Description |
|---|-------------|--------|-------------|
| 1 | **business_type** | Phase 1 | Loại hình doanh nghiệp (từ Zalo OA) |
| 2 | **company_name** | Phase 1 | Tên công ty |
| 3 | **website_url** | Phase 1 | Website URL (từ Zalo OA) |
| 4 | **phone_zalo** | Phase 1 | Số điện thoại từ Zalo OA |
| 5 | **phone_website** | Phase 2 LLM | Số điện thoại từ website (trích xuất bằng LLM) |
| 6 | **email** | Phase 2 LLM | Email liên hệ |
| 7 | **facebook** | Phase 2 LLM | Facebook Fanpage URL |
| 8 | **description** | Phase 1/2 | Mô tả công ty |

### Fields KHÔNG include (bảo mật):

- ❌ **source_url** - URL nguồn (Zalo OA URL)
- ❌ **oa_id** - Zalo OA ID
- ❌ **id** - Internal database ID

---

## 🔧 Node: Format Data for Sheets

### JavaScript Code:

```javascript
// Format data for Google Sheets
// Input: Website data from Phase 2 (with LLM extraction)
// Output: Clean data with required columns only

const items = $input.all();
const formattedData = items.map(item => {
  const data = item.json.data || item.json;

  return {
    business_type: data.business_type || '',
    company_name: data.company_name || '',
    website_url: data.website || data.zalo_website || '',
    phone_zalo: data.zalo_phone || data.phone || '',
    phone_website: data.phone || '',
    email: data.email || '',
    facebook: data.facebook || '',
    description: data.description || ''
  };
});

return formattedData;
```

### Logic:
- Extract từng item từ Phase 2 data
- Map fields về format chuẩn cho Google Sheets
- Default empty string nếu không có data
- Filter out sensitive fields (source_url, oa_id)

---

## 📝 Node: Append to Google Sheets

### Configuration:

**Operation**: `appendOrUpdate`

**Document**: `Zalo OA Crawl Results` (spreadsheet name)

**Sheet**: `Sheet1` (default sheet)

**Columns Mapping**:
```json
{
  "business_type": "={{ $json.business_type }}",
  "company_name": "={{ $json.company_name }}",
  "website_url": "={{ $json.website_url }}",
  "phone_zalo": "={{ $json.phone_zalo }}",
  "phone_website": "={{ $json.phone_website }}",
  "email": "={{ $json.email }}",
  "facebook": "={{ $json.facebook }}",
  "description": "={{ $json.description }}"
}
```

**Options**:
- ✅ Use Append (thêm data vào cuối sheet, không overwrite)

---

## 🚀 Setup Instructions

### Bước 1: Setup Google Sheets OAuth2 Credentials

1. Mở N8N: http://localhost:5678
2. Settings → Credentials → Add Credential
3. Chọn: **Google Sheets OAuth2 API**
4. Follow OAuth flow:
   - Click "Connect my account"
   - Login với Google account
   - Authorize N8N access
   - Save credential

### Bước 2: Tạo Google Spreadsheet

1. Mở Google Sheets: https://sheets.google.com
2. Tạo new spreadsheet:
   - Name: **Zalo OA Crawl Results**
3. Add header row (row 1):
   ```
   business_type | company_name | website_url | phone_zalo | phone_website | email | facebook | description
   ```

### Bước 3: Re-import Workflow

1. N8N: http://localhost:5678
2. Delete old workflow (nếu có)
3. Import workflow mới:
   - File: `docs/n8n-workflows/two-phase-crawl-with-llm.json`
4. Save

### Bước 4: Configure Google Sheets Node

1. Click vào node **Append to Google Sheets**
2. Credential: Select your Google Sheets OAuth2 credential
3. Document: Select **Zalo OA Crawl Results**
4. Sheet: Select **Sheet1**
5. Verify column mappings (should auto-populate)
6. Save

### Bước 5: Test Workflow

1. Test với 1-5 URLs đầu tiên:
   ```
   /home/node/.n8n-files/zalo_oa_ids.txt
   ```
   Add 5 IDs vào file

2. Execute workflow manually

3. Check Google Sheets:
   - Mở spreadsheet: Zalo OA Crawl Results
   - Verify data được append vào Sheet1
   - Check tất cả 8 columns có data

4. Verify data quality:
   - business_type: Có giá trị
   - company_name: Correct
   - website_url: Valid URLs
   - phone_zalo: Format đúng
   - phone_website: Extracted từ website (có thể khác phone_zalo)
   - email: Valid emails
   - facebook: Facebook fanpage URLs
   - description: Có content

---

## 📈 Benefits

### Before (CSV Export):
- ⚠️ Phải download CSV files
- ⚠️ Manual import vào spreadsheet
- ⚠️ Không real-time
- ⚠️ Include sensitive fields (source_url, oa_id)

### After (Google Sheets):
- ✅ Tự động append vào Google Sheets
- ✅ Real-time updates
- ✅ Dễ share với team
- ✅ Security: Không show sensitive fields
- ✅ Integration với Google ecosystem (Data Studio, Apps Script, etc.)
- ✅ Collaborative editing

---

## 🔒 Security Features

### Fields bị filter:
1. **source_url** - URL gốc của Zalo OA page
   - Lý do: Prevent reverse engineering crawl targets

2. **oa_id** - Zalo Official Account ID
   - Lý do: Prevent tracing back to source data

3. **id** - Internal database ID
   - Lý do: No business value, just clutter

### Data được include:
- Chỉ include business information hữu ích
- Không include technical metadata
- Clean format cho end users

---

## 🧪 Testing Checklist

- [ ] Google Sheets OAuth2 credential setup
- [ ] Spreadsheet "Zalo OA Crawl Results" created
- [ ] Header row với 8 columns
- [ ] Workflow imported vào N8N
- [ ] Google Sheets node configured
- [ ] Test với 1-5 URLs
- [ ] Verify data appended correctly
- [ ] Check tất cả 8 columns có giá trị
- [ ] Verify NO sensitive fields (source_url, oa_id)
- [ ] Test với 50-100 URLs (batch lớn hơn)
- [ ] Verify performance (append speed)

---

## 📝 Example Output

### Google Sheets Row:

| business_type | company_name | website_url | phone_zalo | phone_website | email | facebook | description |
|---------------|--------------|-------------|------------|---------------|-------|----------|-------------|
| Doanh nghiệp | ABC Company | https://abc.com | 0123456789 | 0987654321 | contact@abc.com | https://facebook.com/abccompany | Công ty ABC chuyên... |

---

## 🔧 Troubleshooting

### Issue: Google Sheets credential error
**Fix**: Re-authenticate Google OAuth2
```
Settings → Credentials → Edit → Re-connect
```

### Issue: Spreadsheet not found
**Fix**: Verify spreadsheet name exact match
```
Name: "Zalo OA Crawl Results" (exact, case-sensitive)
```

### Issue: Data không append
**Fix**: Check node connections
```
Get Website Data → Format Data → Google Sheets
```

### Issue: Columns bị lỗi mapping
**Fix**: Re-configure columns trong Google Sheets node
```
Click node → Parameters → Columns → Define Below → Re-map
```

---

## 📋 Files Changed

1. **`docs/n8n-workflows/two-phase-crawl-with-llm.json`**
   - Removed: 2 CSV export nodes
   - Added: Format Data, Google Sheets nodes
   - Updated: Connections

2. **`update_workflow_google_sheets.py`** (NEW)
   - Script to automate workflow update
   - Reusable for future changes

3. **`docs/GOOGLE-SHEETS-INTEGRATION.md`** (NEW)
   - This documentation

---

**TL;DR:**
- Replaced CSV export with Google Sheets append
- 8 columns: business_type, company_name, website_url, phone_zalo, phone_website, email, facebook, description
- Security: NO source_url, NO oa_id
- Setup: OAuth2 credential → Create spreadsheet → Import workflow → Configure → Test
