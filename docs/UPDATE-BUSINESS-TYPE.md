# Quick Update Summary - Added business_type Field

## ✅ Đã thêm vào Workflow

### Field mới: `business_type`

**Selector**: `.main__profile-type`

**Vị trí trong schema**: Vị trí thứ 2 (sau company_name)

**Giá trị ví dụ**:
- "Doanh nghiệp"
- "Cá nhân"
- "Tổ chức"
- "Thương hiệu"

### Field bonus: `followers`

**Selector**: `.main__profile-follower`

**Giá trị ví dụ**: "1.2K người quan tâm"

## 📊 Schema Updated

### Phase 1: zalo_oa_companies

**Fields** (9 total):
1. company_name
2. **business_type** ⭐ NEW
3. phone
4. website
5. address
6. description
7. **followers** ⭐ NEW
8. id
9. url

### Phase 2: zalo_oa_companies_website

**Fields remain unchanged** (10 total):
- company_name, website, email, phone, address, description
- zalo_phone, zalo_address, id, url

## 🔧 Updated Selectors

### Improved Selectors (Phase 1)

```json
{
  "company_name": [
    ".main__profile-name",    /* ⭐ NEW - Primary */
    "h1.profile-name",
    ".oa-name",
    "meta[property='og:title']"
  ],
  "business_type": [
    ".main__profile-type"     /* ⭐ NEW */
  ],
  "phone": [
    "a[href^='tel:']",
    ".za-profile-phone a",    /* ⭐ NEW */
    ".contact-phone",
    ".profile-info-phone"     /* ⭐ NEW */
  ],
  "website": [
    "a.za-profile-link[href^='http']", /* ⭐ NEW */
    "a[href^='http']",
    ".website-link",
    ".za-profile-website a"   /* ⭐ NEW */
  ],
  "address": [
    ".za-profile-address",    /* ⭐ NEW */
    ".contact-address",
    ".location",
    ".profile-info-address"   /* ⭐ NEW */
  ],
  "description": [
    ".za-profile-desc",       /* ⭐ NEW */
    ".description",
    "meta[property='og:description']"
  ],
  "followers": [
    ".main__profile-follower", /* ⭐ NEW */
    ".follower-count"
  ]
}
```

## 🚀 Test URL

https://oa.zalo.me/3370719631441531597

**Expected extraction**:
- ✅ business_type từ `.main__profile-type`
- ✅ company_name từ `.main__profile-name`
- ✅ followers từ `.main__profile-follower`
- ✅ phone, website, address, description từ các selectors mới

## 📁 Files Updated

1. ✅ `docs/n8n-workflows/two-phase-crawl-with-llm.json`
   - Added `business_type` field to schema_def
   - Added `followers` field to schema_def
   - Updated all selectors với Zalo-specific classes

2. ✅ `docs/ZALO-OA-SELECTORS.md` (NEW)
   - Complete selector mapping
   - Field-by-field analysis
   - Testing guide
   - Troubleshooting

## 🎯 Next Steps

1. **Re-import workflow**:
   ```
   N8N → Delete old workflow → Import two-phase-crawl-with-llm.json
   ```

2. **Test với single ID**:
   ```
   Execute workflow → Check Parse IDs (100 IDs) → Monitor Phase 1
   ```

3. **Verify data**:
   ```
   GET /tables/zalo_oa_companies/data
   ```

   Check fields:
   - ✅ business_type có value?
   - ✅ followers có value?
   - ✅ Selectors mới extract được data?

---

**TL;DR:**
- Added `business_type` field (selector: `.main__profile-type`)
- Added `followers` field (selector: `.main__profile-follower`)
- Improved selectors với Zalo-specific classes
- Re-import workflow để test! ✅
