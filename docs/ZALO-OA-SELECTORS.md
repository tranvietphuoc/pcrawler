# Zalo OA Page - CSS Selectors Mapping

## 🎯 Page Structure Analysis

URL: `https://oa.zalo.me/{id}`

Example: https://oa.zalo.me/3370719631441531597

## 📊 Fields & Selectors

### 1. Company Name / OA Name
**Field**: `company_name`

**CSS Selectors** (priority order):
```css
.main__profile-name        /* Primary - Current Zalo UI */
h1.profile-name            /* Fallback 1 */
.oa-name                   /* Fallback 2 */
meta[property='og:title']  /* Fallback 3 - Meta tag */
```

**Example Content**: "Công ty TNHH ABC", "Nhà hàng XYZ"

---

### 2. Business Type ⭐ NEW
**Field**: `business_type`

**CSS Selector**:
```css
.main__profile-type  /* Example: "Doanh nghiệp", "Cá nhân", "Tổ chức" */
```

**Example Content**:
- "Doanh nghiệp" (Enterprise)
- "Cá nhân" (Individual)
- "Tổ chức" (Organization)
- "Thương hiệu" (Brand)

---

### 3. Phone Number
**Field**: `phone`

**CSS Selectors**:
```css
a[href^='tel:']              /* Tel link - Most reliable */
.za-profile-phone a          /* Zalo profile phone link */
.contact-phone               /* Contact section */
.profile-info-phone          /* Profile info section */
```

**Note**: Also use `extract_phones: true` để extract từ text content.

**Example Content**: "0123456789", "028-1234-5678"

---

### 4. Website
**Field**: `website`

**CSS Selectors**:
```css
a.za-profile-link[href^='http']  /* Zalo profile link with http */
a[href^='http']                  /* Any HTTP link (filter needed) */
.website-link                    /* Explicit website link */
.za-profile-website a            /* Zalo profile website section */
```

**Example Content**: "https://example.com", "https://tretrau.com"

---

### 5. Address
**Field**: `address`

**CSS Selectors**:
```css
.za-profile-address       /* Zalo profile address */
.contact-address          /* Contact section address */
.location                 /* Location field */
.profile-info-address     /* Profile info address */
```

**Example Content**: "123 Đường ABC, Quận 1, TP.HCM"

---

### 6. Description
**Field**: `description`

**CSS Selectors**:
```css
.za-profile-desc              /* Zalo profile description */
.description                  /* General description */
meta[property='og:description'] /* Meta tag fallback */
```

**Example Content**: "Chuyên cung cấp...", "Dịch vụ..."

---

### 7. Followers Count ⭐ NEW
**Field**: `followers`

**CSS Selectors**:
```css
.main__profile-follower  /* Follower count */
.follower-count          /* Fallback */
```

**Example Content**: "1.2K người quan tâm", "5000 followers"

---

## 🔧 Selector Strategy

### Priority Order
1. **Class-based selectors** (`.main__profile-name`) - Most specific
2. **Generic class selectors** (`.oa-name`) - Fallback
3. **Meta tags** (`meta[property='og:title']`) - Last resort

### Multiple Selectors Per Field
Crawler sẽ thử theo thứ tự cho đến khi tìm thấy content:
```javascript
selectors: {
  company_name: [
    ".main__profile-name",    // Try first
    "h1.profile-name",        // Then this
    ".oa-name",               // Then this
    "meta[property='og:title']" // Finally this
  ]
}
```

## 📋 Complete Schema

```json
{
  "table_name": "zalo_oa_companies",
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "business_type", "type": "String"},
    {"name": "phone", "type": "String"},
    {"name": "website", "type": "String"},
    {"name": "address", "type": "String"},
    {"name": "description", "type": "String"},
    {"name": "followers", "type": "String"},
    {"name": "id", "type": "String"},
    {"name": "url", "type": "String"}
  ]
}
```

## 🎯 Extraction Methods

### CSS Selectors (Fast)
- Used for Phase 1
- Structured data
- Fast extraction
- Good for known layouts

### Extract Phones (Regex)
```javascript
extract_phones: true
```
- Finds phone numbers in text content
- Pattern: `0\d{9,10}`, `(028) \d{7,8}`, etc.
- Fallback nếu CSS selector không tìm thấy

### Extract Emails (Regex)
```javascript
extract_emails: true
```
- Finds emails in text content
- Pattern: `[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}`

## 🧪 Testing

### Test Single ID
```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "zalo_oa_test",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "business_type", "type": "String"},
      {"name": "phone", "type": "String"},
      {"name": "website", "type": "String"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3370719631441531597"],
    "selectors": {
      "company_name": [".main__profile-name"],
      "business_type": [".main__profile-type"],
      "phone": ["a[href^=\"tel:\"]"],
      "website": ["a[href^=\"http\"]"]
    },
    "extract_phones": true,
    "batch_size": 1,
    "max_concurrent": 1
  }'
```

### Verify Results
```bash
# Check status
curl http://localhost:8000/n8n/status/{execution_id}

# Get data
curl http://localhost:8000/tables/zalo_oa_test/data
```

## 📊 Expected Data Sample

```json
{
  "company_name": "TRẺ TRÂU",
  "business_type": "Doanh nghiệp",
  "phone": "0932913326",
  "website": "https://tretrau.com",
  "address": "123 Đường ABC, Quận 1, TP.HCM",
  "description": "Chuyên cung cấp thực phẩm organic",
  "followers": "1.2K người quan tâm",
  "id": "3370719631441531597",
  "url": "https://oa.zalo.me/3370719631441531597"
}
```

## 🔍 Common Issues

### Selector Not Found
**Problem**: `.main__profile-name` không tìm thấy

**Solution**: Fallback selectors sẽ tự động thử:
- `h1.profile-name`
- `.oa-name`
- `meta[property='og:title']`

### Dynamic Content
**Problem**: Content load bằng JavaScript

**Solution**:
- Crawler đã có browser rendering support
- Wait for selectors with timeout
- Scroll to load lazy content

### Multiple Values
**Problem**: Selector match nhiều elements

**Solution**: Lấy first element:
```python
element.query_selector(".main__profile-name")  # First match
```

---

**Updated**: 2026-02-10
**Version**: 2.0 (Added business_type, followers fields)
