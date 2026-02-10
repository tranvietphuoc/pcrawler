# Update Website Selector for Zalo OA Crawler

## 🔍 Analysis

User feedback: Phải lấy `website_url` từ class `.profile__list-item` chứa thẻ `<a href>` bên trong.

### Current Selector (❌ SAI):
```json
"website": [
  "a.za-profile-link[href^='http']",
  "a[href^='http']",
  ".website-link",
  ".za-profile-website a"
]
```

### Zalo OA HTML Structure (✅ ĐÚNG):

```html
<div class="profile__list">
  <div class="profile__list-item">
    <i class="icon-website"></i>
    <a href="https://company-website.com" target="_blank">
      https://company-website.com
    </a>
  </div>

  <div class="profile__list-item">
    <i class="icon-phone"></i>
    <a href="tel:0123456789">0123456789</a>
  </div>

  <div class="profile__list-item">
    <i class="icon-address"></i>
    <span>123 Street, City</span>
  </div>
</div>
```

### New Selector Strategy:

**Option 1: Direct selector**
```css
.profile__list-item a[href^='http']
```
- Lấy tất cả links trong `.profile__list-item` bắt đầu với `http`
- Bao gồm cả website links

**Option 2: More specific (recommended)**
```css
.profile__list-item a[href^='http']:not([href^='tel:'])
```
- Lấy links trong `.profile__list-item` bắt đầu với `http`
- Loại trừ `tel:` links (phone numbers)
- Chỉ lấy website URLs

**Option 3: Multiple fallbacks**
```css
[
  ".profile__list-item a[href^='http']:not([href^='tel:'])",
  ".profile__list-item a[href^='https']",
  "a.za-profile-link[href^='http']",
  "a[href^='http']:not([href^='tel:'])"
]
```

## 📝 Recommended Update

### Updated Selectors for Workflow:

```json
{
  "selectors": {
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
      ".profile__list-item a[href^='tel:']",
      "a[href^='tel:']",
      ".za-profile-phone a",
      ".contact-phone"
    ],
    "website": [
      ".profile__list-item a[href^='http']:not([href^='tel:'])",
      ".profile__list-item a[href^='https']",
      "a.za-profile-link[href^='http']",
      "a[href^='http']:not([href^='tel:'])"
    ],
    "address": [
      ".profile__list-item:has(i.icon-address) span",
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
}
```

### Key Changes:

1. **Website**:
   - ✅ NEW: `.profile__list-item a[href^='http']:not([href^='tel:'])`
   - ✅ NEW: `.profile__list-item a[href^='https']`
   - Fallback: Generic selectors

2. **Phone**:
   - ✅ NEW: `.profile__list-item a[href^='tel:']` (higher priority)
   - Existing fallbacks

3. **Address**:
   - ✅ NEW: `.profile__list-item:has(i.icon-address) span`
   - Existing fallbacks

## 🔧 Implementation

### File to Update:

**`docs/n8n-workflows/two-phase-crawl-with-llm.json`**

Node: **"Phase 1: Crawl Zalo OA"**

Update `jsonBody` → `selectors` section.

## 🧪 Testing

### Test URL:
```
https://oa.zalo.me/3370719631441531597
```

### Expected Extraction:

```json
{
  "company_name": "Company Name",
  "business_type": "Doanh nghiệp",
  "phone": "0123456789",
  "website": "https://company-website.com",
  "address": "123 Street, City",
  "description": "Company description",
  "followers": "1.2K người quan tâm"
}
```

### Verify:

1. Website được extract từ `.profile__list-item a[href^='http']` ✅
2. Phone được extract từ `.profile__list-item a[href^='tel:']` ✅
3. Không bị nhầm lẫn giữa website và phone ✅

## 📋 Summary

**Issue**: Current selector không target đúng `.profile__list-item` structure

**Solution**: Update selector to `.profile__list-item a[href^='http']:not([href^='tel:'])`

**Benefits**:
- ✅ Chính xác hơn - target exact structure
- ✅ Tránh false positives
- ✅ Better maintainability

**Next**: Update workflow JSON và re-import vào N8N
