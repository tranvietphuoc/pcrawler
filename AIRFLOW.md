# 📘 Airflow + PCrawler Complete Guide

**Everything about Airflow integration and two-phase crawl pattern**

---

## Table of Contents

- [Setup & Access](#setup--access)
- [Available DAGs](#available-dags)
- [Two-Phase Crawl Guide](#two-phase-crawl-guide)
- [Config Templates](#config-templates)
- [Advanced Patterns](#advanced-patterns)
- [Troubleshooting](#troubleshooting)

---

## Setup & Access

### Start Airflow

```bash
docker compose up -d
```

Wait ~2 minutes for initialization.

### Access UI

- **URL:** http://localhost:8080
- **Login:** `admin` / `admin`

### Verify Installation

```bash
# Check services
docker compose ps | grep airflow

# Check DAGs loaded
docker compose exec airflow-webserver \
  airflow dags list | grep pcrawler
```

Should see:
- `pcrawler_simple_crawl`
- `pcrawler_batch_crawl`
- `pcrawler_two_phase_crawl`

---

## Available DAGs

### 1. Simple Crawl (`pcrawler_simple_crawl`)

**Purpose:** Test single URL

**Trigger:**
```bash
# From UI: Click Play button

# From CLI:
docker compose exec airflow-webserver \
  airflow dags trigger pcrawler_simple_crawl \
  --conf '{"url": "https://example.com"}'
```

---

### 2. Batch Crawl (`pcrawler_batch_crawl`)

**Purpose:** Crawl multiple URLs, scheduled daily

**Schedule:** 2 AM every day (or manual)

**Trigger:**
```bash
# With custom URLs
docker compose exec airflow-webserver \
  airflow dags trigger pcrawler_batch_crawl \
  --conf '{"urls": ["https://site1.com", "https://site2.com"]}'
```

**Customize Schedule:**

Edit `airflow/dags/pcrawler_batch_crawl.py`:
```python
schedule_interval='0 2 * * *',  # Daily at 2 AM
# Change to:
# '0 */6 * * *'  # Every 6 hours
# '0 9 * * 1'    # Monday 9 AM
```

---

### 3. Two-Phase Crawl (`pcrawler_two_phase_crawl`) ⭐

**Purpose:** Crawl listing pages → extract URLs → crawl each detail page

**Perfect for:**
- Company directories
- E-commerce sites
- Job boards
- Real estate listings
- News/blog sites

**See:** [Two-Phase Crawl Guide](#two-phase-crawl-guide) below

---

## Two-Phase Crawl Guide

### Overview

Two-phase pattern crawls websites in 2 stages:

```
Phase 1 (List):
  Listing Page 1 → Extract URLs → [url1, url2, url3...]
  Listing Page 2 → Extract URLs → [url4, url5, url6...]
  ...
  → Deduplicate → [unique_urls]

Phase 2 (Detail):
  For each URL:
    Fetch → Extract data → Save to DB
```

### Quick Setup (5 minutes)

#### Step 1: Inspect Target Website

**List page** (e.g., https://1900.com.vn/danh-sach-cong-ty?page=1):
- Open DevTools (F12)
- Find selector for company links
- Check pagination pattern

**Detail page** (e.g., https://1900.com.vn/cong-ty/example.html):
- Find selectors for each field (name, address, phone, etc.)

**Test selectors in console:**
```javascript
// Test link selector
document.querySelectorAll('a.company-link')

// Test field selector
document.querySelectorAll('h1.company-name')
```

#### Step 2: Edit DAG Config

File: `airflow/dags/pcrawler_two_phase_crawl.py`

**Find these sections:**

```python
# ============================================================================
# Configuration Section
# ============================================================================

# Phase 1: List crawl config
LIST_CRAWL_CONFIG = {
    "base_url": "https://YOUR-SITE.com/list",  # ← Change this
    "pages": list(range(1, 4)),  # ← Start with 3 pages for testing

    "selectors": {
        "company_links": {
            "selector": "a.YOUR-SELECTOR",  # ← Your CSS selector
            "attr": "href",
            "multiple": True,
        },
    },

    "pagination": {
        "param": "page",  # URL param name (e.g., ?page=1)
        "type": "query_param",  # or "path" for /page/1/
    }
}

# Phase 2: Detail crawl config
DETAIL_CRAWL_CONFIG = {
    "selectors": {
        "company_name": "h1.name",      # ← Your selectors
        "address": ".company-address",
        "phone": ".company-phone",
        "website": "a.company-website",
        "email": "a[href^='mailto:']",
        # Add more fields as needed
    },

    "extract_emails": True,   # Auto-extract emails
    "extract_phones": True,   # Auto-extract phones
    "strategy": "auto",       # Use SmartExtractor
}
```

#### Step 3: Trigger DAG

**From UI:**
1. Open http://localhost:8080
2. Find `pcrawler_two_phase_crawl`
3. Click Play button
4. Monitor in Graph View

**From CLI:**
```bash
docker compose exec airflow-webserver \
  airflow dags trigger pcrawler_two_phase_crawl
```

#### Step 4: Monitor Progress

Click on DAG → **Graph View** to see:
- `phase1_list_crawl` - Green when complete
- `phase2_detail_crawl` - Running or complete
- `export_results` - Final step

**View Logs:**
- Click task → **Log** button
- See progress: "Found 60 URLs", "Success: 58, Errors: 2"

#### Step 5: Check Results

```bash
# Query database
docker compose exec api sqlite3 data/crawler_orchestrator.db

# SQL query
SELECT
  json_extract(data, '$.company_name') as name,
  json_extract(data, '$.address') as address,
  json_extract(data, '$.phone') as phone,
  url,
  created_at
FROM data_items
WHERE execution_id LIKE 'detail_%'
ORDER BY created_at DESC
LIMIT 10;
```

#### Step 6: Scale Up

If test successful, increase pages:

```python
"pages": list(range(1, 51)),  # Crawl 50 pages
```

Re-trigger DAG.

---

## Config Templates

### Template 1: Company Directory (1900.com.vn)

```python
LIST_CRAWL_CONFIG = {
    "base_url": "https://1900.com.vn/danh-sach-cong-ty",
    "pages": list(range(1, 11)),
    "selectors": {
        "company_links": {
            "selector": "a.company-link",  # Adjust to actual selector
            "attr": "href",
            "multiple": True,
        }
    },
    "pagination": {"param": "page", "type": "query_param"}
}

DETAIL_CRAWL_CONFIG = {
    "selectors": {
        "company_name": "h1.company-name",
        "address": "span.company-address",
        "phone": "span.company-phone",
        "website": "a.company-website",
        "email": "a[href^='mailto:']",
        "industry": "span.company-industry",
        "employees": "span.company-employees",
    },
    "extract_emails": True,
    "extract_phones": True,
    "strategy": "auto",
}
```

---

### Template 2: E-commerce (Product Listings)

```python
LIST_CRAWL_CONFIG = {
    "base_url": "https://shop.example.com/products",
    "pages": list(range(1, 21)),
    "selectors": {
        "product_links": {
            "selector": "a.product-card",
            "attr": "href",
            "multiple": True,
        }
    },
    "pagination": {"param": "page", "type": "query_param"}
}

DETAIL_CRAWL_CONFIG = {
    "selectors": {
        "product_name": "h1.product-title",
        "price": "span.price",
        "description": "div.description",
        "category": "a.breadcrumb",
        "brand": "span.brand",
        "sku": "span.sku",
        "image": {
            "selector": "img.main-image",
            "attr": "src",
        },
    },
    "strategy": "auto",
}
```

---

### Template 3: Job Board

```python
LIST_CRAWL_CONFIG = {
    "base_url": "https://jobs.example.com/listings",
    "pages": list(range(1, 31)),
    "selectors": {
        "job_links": {
            "selector": "a.job-listing",
            "attr": "href",
            "multiple": True,
        }
    },
    "pagination": {"param": "p", "type": "query_param"}
}

DETAIL_CRAWL_CONFIG = {
    "selectors": {
        "job_title": "h1.job-title",
        "company": "span.company-name",
        "location": "span.location",
        "salary": "span.salary",
        "description": "div.job-description",
        "requirements": "ul.requirements",
        "posted_date": "time.posted",
    },
    "extract_emails": True,
    "strategy": "auto",
}
```

---

### Template 4: Real Estate

```python
LIST_CRAWL_CONFIG = {
    "base_url": "https://realestate.example.com/properties",
    "pages": list(range(1, 51)),
    "selectors": {
        "property_links": {
            "selector": "a.property-card",
            "attr": "href",
            "multiple": True,
        }
    },
    "pagination": {"param": "page", "type": "path"}  # /page/1/
}

DETAIL_CRAWL_CONFIG = {
    "selectors": {
        "title": "h1.property-title",
        "price": "span.price",
        "address": "div.address",
        "bedrooms": "span.bedrooms",
        "bathrooms": "span.bathrooms",
        "area": "span.area",
        "description": "div.description",
        "agent_name": "span.agent-name",
        "images": {
            "selector": "img.gallery-image",
            "attr": "src",
            "multiple": True,
        },
    },
    "extract_emails": True,
    "extract_phones": True,
    "strategy": "auto",
}
```

---

## Advanced Patterns

### XPath Selectors

When CSS is not enough:

```python
DETAIL_CRAWL_CONFIG = {
    "selectors": {
        # XPath: Text after label
        "phone": {
            "selector": "//div[contains(text(),'Phone:')]/following-sibling::span",
            "method": "xpath",
        },

        # XPath: By position
        "first_email": {
            "selector": "(//a[starts-with(@href, 'mailto:')])[1]",
            "method": "xpath",
        },
    }
}
```

### Post-Processing Data

Modify `crawl_detail_page_async` in DAG file:

```python
async def crawl_detail_page_async(url: str, config: Dict[str, Any]):
    # ... standard crawl ...

    data = ctx.get("parsed_data", {})

    # Clean phone numbers
    if "phone" in data:
        phone = data["phone"].replace(" ", "").replace("-", "")
        data["phone_cleaned"] = phone

    # Extract district from address
    if "address" in data:
        if "Quận" in data["address"]:
            district = data["address"].split("Quận")[1].split(",")[0].strip()
            data["district"] = f"Quận {district}"

    # Convert price to number
    if "price" in data:
        price_num = int(data["price"].replace(",", "").split()[0])
        data["price_number"] = price_num

    return data
```

### Rate Limiting

Add delays between requests:

```python
def phase2_crawl_detail_pages(**context):
    # ...

    import time
    for idx, url in enumerate(detail_urls, 1):
        time.sleep(1)  # 1 second delay

        # Crawl...
```

### Custom Pagination

Handle complex pagination:

```python
def build_page_url(page_num: int) -> str:
    # Offset-based: ?offset=0, ?offset=20
    offset = (page_num - 1) * 20
    return f"{base_url}?offset={offset}"

# Or token-based, cursor-based, etc.
```

---

## Troubleshooting

### Phase 1 Returns 0 URLs

**Causes:**
- Wrong selector
- JavaScript-rendered content
- Anti-bot protection

**Solutions:**
1. Test selector in browser console:
   ```javascript
   document.querySelectorAll('a.your-selector')
   ```
2. Inspect actual HTML (not React/Vue virtual DOM)
3. Try XPath if CSS fails
4. Add wait time:
   ```python
   "config": {
       "url": url,
       "wait_after": 2000,  # Wait 2s
   }
   ```

### Phase 2 Extracts Wrong Data

**Causes:**
- Selector doesn't match structure
- Field is nested or dynamic

**Solutions:**
1. Test each selector individually
2. Use XPath for complex cases
3. Check for iframe content
4. Add attribute extraction:
   ```python
   "email": {
       "selector": "a[href^='mailto:']",
       "attr": "href",  # Get href, not text
   }
   ```

### DAG Not Appearing in UI

**Causes:**
- Syntax error in Python
- Import error
- Not in dags/ folder

**Solutions:**
```bash
# Check import errors
docker compose exec airflow-webserver \
  airflow dags list-import-errors

# Test syntax
docker compose exec airflow-webserver \
  python /opt/airflow/dags/pcrawler_two_phase_crawl.py
```

### Tasks Fail or Timeout

**Causes:**
- Website slow or down
- Too many requests (rate limiting)
- Memory issues

**Solutions:**
1. Increase retries in `default_args`:
   ```python
   'retries': 5,
   'retry_delay': timedelta(minutes=5),
   ```
2. Add delays (rate limiting)
3. Reduce concurrent crawls
4. Check website's robots.txt

---

## Commands Reference

### Trigger DAG

```bash
# Simple trigger
airflow dags trigger pcrawler_two_phase_crawl

# With config
airflow dags trigger pcrawler_simple_crawl \
  --conf '{"url": "https://example.com"}'
```

### Pause/Unpause

```bash
airflow dags pause pcrawler_batch_crawl
airflow dags unpause pcrawler_batch_crawl
```

### Clear Task State

```bash
airflow tasks clear pcrawler_simple_crawl \
  --start-date 2025-01-01 \
  --end-date 2025-12-31
```

### View Logs

```bash
# Scheduler
docker compose logs airflow-scheduler -f

# Webserver
docker compose logs airflow-webserver -f

# Worker
docker compose logs airflow-worker -f
```

---

## Best Practices

### 1. Test Small First

```python
"pages": range(1, 3),  # Only 2 pages
```

Scale up after confirming everything works.

### 2. Use Auto Strategy

```python
"strategy": "auto",  # Combines lxml + regex + Crawl4AI
```

### 3. Handle Errors Gracefully

Already included in DAG:
- Retries: 2
- Retry delay: 3 minutes
- Continue on error (doesn't stop entire workflow)

### 4. Monitor Logs

Watch for:
- "Found X URLs" in Phase 1
- "Success: X, Errors: Y" in Phase 2
- Any error messages

### 5. Export Results

Results automatically saved to database. Export manually or add export task:

```python
def export_to_csv(**context):
    import csv
    # Query database
    # Write to CSV
    pass
```

---

**🎉 You're ready to crawl! Pick a template, customize, and run!**
