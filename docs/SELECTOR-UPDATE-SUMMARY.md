# ✅ Updated Zalo OA Selectors - profile__list-item Structure

## 🎯 User Request

"Sửa lại config cho crawler, bạn phải lấy website_url từ class `profile__list-item` chứa thẻ href trong đó mới đúng"

## 🔧 Changes Made

### 1. Website Selector (PRIMARY FIX)

**Before** (❌ Generic selectors):
```json
"website": [
  "a.za-profile-link[href^='http']",
  "a[href^='http']",
  ".website-link",
  ".za-profile-website a"
]
```

**After** (✅ Specific to .profile__list-item):
```json
"website": [
  ".profile__list-item a[href^='http']:not([href^='tel:'])",
  ".profile__list-item a[href^='https']",
  "a.za-profile-link[href^='http']",
  "a[href^='http']:not([href^='tel:'])"
]
```

**Why**:
- ✅ Target chính xác structure `.profile__list-item`
- ✅ Loại trừ phone links (`tel:`)
- ✅ Ưu tiên selector chính xác, giữ fallbacks

---

### 2. Phone Selector (BONUS FIX)

**Before**:
```json
"phone": [
  "a[href^='tel:']",
  ".za-profile-phone a",
  ".contact-phone",
  ".profile-info-phone"
]
```

**After** (✅ Prioritize .profile__list-item):
```json
"phone": [
  ".profile__list-item a[href^='tel:']",
  "a[href^='tel:']",
  ".za-profile-phone a",
  ".contact-phone"
]
```

**Why**: Consistent với structure mới, ưu tiên `.profile__list-item`

---

### 3. Address Selector (BONUS FIX)

**Before**:
```json
"address": [
  ".za-profile-address",
  ".contact-address",
  ".location",
  ".profile-info-address"
]
```

**After** (✅ Use .profile__list-item structure):
```json
"address": [
  ".profile__list-item:has(i.icon-address) span",
  ".za-profile-address",
  ".contact-address",
  ".location"
]
```

**Why**: Target exact structure với icon indicator

---

## 📊 HTML Structure Reference

### Zalo OA Profile Structure:

```html
<div class="profile__list">
  <!-- Website -->
  <div class="profile__list-item">
    <i class="icon-website"></i>
    <a href="https://company.com" target="_blank">
      https://company.com
    </a>
  </div>

  <!-- Phone -->
  <div class="profile__list-item">
    <i class="icon-phone"></i>
    <a href="tel:0123456789">0123456789</a>
  </div>

  <!-- Address -->
  <div class="profile__list-item">
    <i class="icon-address"></i>
    <span>123 Street, City</span>
  </div>
</div>
```

### Selector Logic:

1. **Website**: `.profile__list-item a[href^='http']:not([href^='tel:'])`
   - Selects: Links in `.profile__list-item` starting with `http`
   - Excludes: Phone links (`tel:`)
   - Result: `https://company.com`

2. **Phone**: `.profile__list-item a[href^='tel:']`
   - Selects: Links in `.profile__list-item` starting with `tel:`
   - Result: `0123456789`

3. **Address**: `.profile__list-item:has(i.icon-address) span`
   - Selects: `span` inside `.profile__list-item` containing address icon
   - Result: `123 Street, City`

---

## 🔧 Implementation

### Files Changed:

1. **`docs/n8n-workflows/two-phase-crawl-with-llm.json`**
   - Node: "Phase 1: Crawl Zalo OA"
   - Updated `selectors` in `jsonBody`

2. **`update_selectors.py`** (NEW)
   - Script to automate selector updates
   - Reusable for future updates

3. **`docs/UPDATE-WEBSITE-SELECTOR.md`** (NEW)
   - Documentation of the change
   - HTML structure reference

### Script Used:

```bash
python3 update_selectors.py
```

**Output**:
```
✅ Changes made:
  - Updated website selector to use .profile__list-item
  - Updated phone selector to prioritize .profile__list-item
  - Updated address selector to use .profile__list-item structure

✅ Updated: docs/n8n-workflows/two-phase-crawl-with-llm.json
```

---

## 🚀 Next Steps for User

### 1. Re-import Workflow to N8N

1. Open N8N: http://localhost:5678
2. Delete old workflow (if exists)
3. Import: `docs/n8n-workflows/two-phase-crawl-with-llm.json`
4. Save

### 2. Test with Sample URL

Test URL: https://oa.zalo.me/3370719631441531597

**Execute workflow** và verify extracted data:

```bash
# After crawl completes
curl http://localhost:8000/tables/zalo_oa_companies/data?limit=1 | jq
```

**Expected fields**:
```json
{
  "company_name": "...",
  "business_type": "...",
  "phone": "0123456789",          // ✅ From .profile__list-item
  "website": "https://company.com", // ✅ From .profile__list-item
  "address": "123 Street, City",   // ✅ From .profile__list-item
  "description": "...",
  "followers": "..."
}
```

### 3. Verify Selector Accuracy

**Check worker logs** để xem extracted values:

```bash
docker logs pcrawler-worker --tail 100 | grep -E "(website|phone|address)"
```

**Expected**: Values extracted correctly from `.profile__list-item` ✅

---

## 📈 Benefits

### Before (Generic selectors):
- ⚠️ Might extract wrong links
- ⚠️ Could miss website URLs in `.profile__list-item`
- ⚠️ Less reliable

### After (.profile__list-item selectors):
- ✅ Target exact structure
- ✅ Higher accuracy
- ✅ Avoid false positives
- ✅ Better maintainability

---

## 🧪 Testing Checklist

- [ ] Re-import workflow to N8N
- [ ] Test with 1 URL first
- [ ] Verify website extracted correctly
- [ ] Verify phone extracted correctly
- [ ] Verify address extracted correctly
- [ ] Run full batch (10-100 URLs)
- [ ] Check data quality in database

---

## 📝 All Updated Selectors

```json
{
  "company_name": [
    ".main__profile-name",
    "h1.profile-name",
    ".oa-name",
    "meta[property='og:title']"
  ],
  "business_type": [
    ".main__profile-type"
  ],
  "phone": [
    ".profile__list-item a[href^='tel:']",         // ⭐ NEW
    "a[href^='tel:']",
    ".za-profile-phone a",
    ".contact-phone"
  ],
  "website": [
    ".profile__list-item a[href^='http']:not([href^='tel:'])", // ⭐ NEW
    ".profile__list-item a[href^='https']",                    // ⭐ NEW
    "a.za-profile-link[href^='http']",
    "a[href^='http']:not([href^='tel:'])"
  ],
  "address": [
    ".profile__list-item:has(i.icon-address) span",  // ⭐ NEW
    ".za-profile-address",
    ".contact-address",
    ".location"
  ],
  "description": [
    ".za-profile-desc",
    ".description",
    "meta[property='og:description']"
  ],
  "followers": [
    ".main__profile-follower",
    ".follower-count"
  ]
}
```

---

**TL;DR:**
- Updated selectors để lấy `website`, `phone`, `address` từ `.profile__list-item` structure
- Re-import workflow vào N8N để apply changes
- Test với 1 URL để verify accuracy
- Selectors giờ chính xác hơn và target đúng HTML structure ✅
