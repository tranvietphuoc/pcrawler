# 📚 PCrawler Reference

**Quick reference, cheatsheet, and troubleshooting**

---

## Commands Cheatsheet

### Docker Commands

```bash
# Start all services
docker compose up -d

# Stop all
docker compose down

# Reset everything (including data)
docker compose down -v

# Check status
docker compose ps

# View logs
docker compose logs -f api
docker compose logs -f airflow-scheduler
docker compose logs -f n8n

# Restart a service
docker compose restart api
```

### Airflow Commands

```bash
# Trigger DAG
docker compose exec airflow-webserver \
  airflow dags trigger pcrawler_two_phase_crawl

# Trigger with config
docker compose exec airflow-webserver \
  airflow dags trigger pcrawler_simple_crawl \
  --conf '{"url": "https://example.com"}'

# List DAGs
docker compose exec airflow-webserver \
  airflow dags list | grep pcrawler

# Pause/Unpause
docker compose exec airflow-webserver \
  airflow dags pause pcrawler_batch_crawl

docker compose exec airflow-webserver \
  airflow dags unpause pcrawler_batch_crawl

# Check import errors
docker compose exec airflow-webserver \
  airflow dags list-import-errors

# Test DAG syntax
docker compose exec airflow-webserver \
  python /opt/airflow/dags/pcrawler_two_phase_crawl.py
```

### Database Commands

```bash
# Access database
docker compose exec api sqlite3 data/crawler_orchestrator.db

# Quick queries
# Count items
SELECT COUNT(*) FROM data_items;

# Recent crawls
SELECT execution_id, COUNT(*) as count, MIN(created_at)
FROM data_items
GROUP BY execution_id
ORDER BY MIN(created_at) DESC
LIMIT 10;

# View data
SELECT
  json_extract(data, '$.company_name') as name,
  json_extract(data, '$.phone') as phone,
  url,
  created_at
FROM data_items
WHERE execution_id LIKE 'detail_%'
ORDER BY created_at DESC
LIMIT 10;

# Export to CSV
.headers on
.mode csv
.output export.csv
SELECT * FROM data_items WHERE execution_id = 'detail_20250115';
.quit
```

---

## Troubleshooting

### Services Not Starting

**Check logs:**
```bash
docker compose logs airflow-init
docker compose logs postgres
```

**Common issues:**
- Port already in use (8080, 5678, etc.)
- Insufficient memory
- Volume permission issues

**Solutions:**
```bash
# Change ports in docker-compose.yml
# Or stop conflicting services
sudo lsof -i :8080  # Find what's using port
kill -9 <PID>

# Fix permissions
chmod -R 777 airflow/logs airflow/plugins
```

### Airflow Webserver Won't Start

**Error:** Database migration failed

**Solution:**
```bash
# Reset Airflow database
docker compose down -v
docker compose up -d

# Wait for init to complete
docker compose logs -f airflow-init
```

### DAG Not Appearing

**Causes:**
- Syntax error
- Import error
- Not in `/opt/airflow/dags/`

**Debug:**
```bash
# Check import errors
docker compose exec airflow-webserver \
  airflow dags list-import-errors

# Test Python syntax
docker compose exec airflow-webserver \
  python /opt/airflow/dags/pcrawler_two_phase_crawl.py

# Check file exists
docker compose exec airflow-webserver \
  ls -la /opt/airflow/dags/
```

### Phase 1 Finds 0 URLs

**Causes:**
- Wrong CSS selector
- JavaScript-rendered content
- Anti-bot protection

**Debug steps:**

1. **Test selector in browser:**
   ```javascript
   // In browser console
   document.querySelectorAll('a.your-selector')
   // Should return elements
   ```

2. **Check actual HTML:**
   - View page source (Ctrl+U)
   - Not browser DevTools (may show JS-rendered)

3. **Try different selectors:**
   ```python
   # CSS
   "selector": "a.company-link"

   # XPath
   "selector": "//a[@class='company-link']"
   "method": "xpath"
   ```

4. **Add wait time:**
   ```python
   "config": {
       "url": url,
       "wait_after": 3000,  # Wait 3 seconds
   }
   ```

### Phase 2 Extracts Wrong Data

**Causes:**
- Selector doesn't match
- Field is nested
- Dynamic content

**Solutions:**

1. **Test each selector:**
   ```javascript
   document.querySelector('h1.company-name').textContent
   ```

2. **Check for nested elements:**
   ```python
   # If field is: <div class="info"><span>Text</span></div>
   "selector": "div.info span"  # Not just "div.info"
   ```

3. **Extract attributes:**
   ```python
   "email": {
       "selector": "a[href^='mailto:']",
       "attr": "href",  # Get href="mailto:..."
   }
   ```

4. **Use XPath for complex cases:**
   ```python
   "phone": {
       "selector": "//div[contains(text(),'Phone')]/following-sibling::span",
       "method": "xpath"
   }
   ```

### Tasks Keep Failing

**Causes:**
- Website timeout
- Rate limiting
- Memory issues

**Solutions:**

1. **Increase retries:**
   ```python
   default_args = {
       'retries': 5,
       'retry_delay': timedelta(minutes=5),
   }
   ```

2. **Add delays:**
   ```python
   import time
   time.sleep(2)  # Between requests
   ```

3. **Reduce batch size:**
   ```python
   "pages": range(1, 11),  # Only 10 pages
   ```

4. **Check website status:**
   ```bash
   curl -I https://target-site.com
   ```

### N8N Can't Connect to API

**Error:** `ECONNREFUSED api:8000`

**Solutions:**
```bash
# Test from N8N container
docker compose exec n8n curl http://api:8000/n8n/health

# Check network
docker network inspect pcrawler-network

# Ensure both in same network (docker-compose.yml)
```

### Database Locked

**Error:** `database is locked`

**Cause:** Multiple writers to SQLite

**Solutions:**
```bash
# Use PostgreSQL for production (already configured for Airflow)
# Or add retry logic
# Or reduce concurrent workers
```

---

## Selector Tips

### CSS Selectors Quick Reference

| Pattern | Selector | Example |
|---------|----------|---------|
| Class | `.classname` | `.company-name` |
| ID | `#id` | `#main-content` |
| Tag | `tagname` | `h1`, `div`, `a` |
| Attribute | `[attr="value"]` | `[data-id="123"]` |
| Starts with | `[attr^="value"]` | `[href^="http"]` |
| Contains | `[attr*="value"]` | `[class*="product"]` |
| Child | `parent > child` | `div > a` |
| Descendant | `parent child` | `div a` |
| Multiple | `.class1.class2` | `.active.highlight` |

### XPath Quick Reference

| Pattern | XPath | Example |
|---------|-------|---------|
| Class | `//*[@class='name']` | `//*[@class='title']` |
| ID | `//*[@id='name']` | `//*[@id='content']` |
| Text contains | `//*[contains(text(),'X')]` | `//*[contains(text(),'Price')]` |
| Attribute | `//*[@attr='value']` | `//*[@data-id='123']` |
| First element | `(//tag)[1]` | `(//div)[1]` |
| Following sibling | `//tag/following-sibling::tag` | `//label/following-sibling::input` |
| Parent | `//tag/parent::tag` | `//span/parent::div` |

### Testing Selectors

**Browser console:**
```javascript
// CSS
document.querySelectorAll('a.link')

// XPath
$x("//a[@class='link']")

// Get text
document.querySelector('h1').textContent

// Get attribute
document.querySelector('a').getAttribute('href')
```

---

## Extraction Strategies

### When to Use Each

| Strategy | Speed | Accuracy | Use Case |
|----------|-------|----------|----------|
| **lxml** | ⚡⚡⚡ | ⭐⭐⭐ | Production, simple HTML |
| **crawl4ai** | ⚡⚡ | ⭐⭐⭐⭐ | Complex structures, JS-heavy |
| **regex** | ⚡⚡⚡ | ⭐⭐ | Patterns only (email, phone) |
| **auto** | ⚡⚡ | ⭐⭐⭐⭐ | Recommended for most cases |

### Configuration Examples

**lxml (Production):**
```python
{
  "strategy": "lxml",
  "selectors": {
    "title": "h1.title",
    "price": "span.price"
  }
}
```

**Crawl4AI (AI-powered):**
```python
{
  "strategy": "crawl4ai",
  "schema": {
    "baseSelector": ".product",
    "fields": [
      {"name": "title", "selector": "h2", "type": "text"},
      {"name": "price", "selector": ".price", "type": "text"}
    ]
  }
}
```

**Regex (Patterns):**
```python
{
  "strategy": "regex",
  "patterns": {
    "emails": "email",      # Predefined
    "phones": "phone_vn",   # Predefined
    "custom": r"YOUR-REGEX" # Custom
  }
}
```

**Auto (Recommended):**
```python
{
  "strategy": "auto",
  "selectors": {...},       # lxml
  "extract_emails": true,   # regex
  "extract_phones": true,   # regex
}
```

---

## Performance Tips

### 1. Start Small, Scale Up

```python
# Test
"pages": range(1, 3)  # 2 pages

# After confirm works
"pages": range(1, 51)  # 50 pages
```

### 2. Add Rate Limiting

```python
import time
for url in urls:
    time.sleep(1)  # 1 second between requests
    # crawl...
```

### 3. Use Efficient Selectors

**Good:**
```python
"selector": "h1.title"  # Specific
"selector": "#main-content"  # ID is fastest
```

**Bad:**
```python
"selector": "div div div a"  # Too many descendants
"selector": "*"  # Wildcard is slow
```

### 4. Batch Processing

For 1000+ URLs:
- Use Airflow batch DAG
- Process in chunks of 100
- Add delays between chunks

### 5. Monitor Resources

```bash
# Check memory
docker stats

# If high memory:
# - Reduce batch size
# - Increase worker memory limit
# - Use lxml instead of crawl4ai
```

---

## Test Report Summary

**Test Date:** 2026-02-04
**Version:** PCrawler v2.0
**Status:** ✅ PASS

### Services Status

| Service | Status | Health |
|---------|--------|--------|
| Airflow Webserver | ✅ Running | ✅ Healthy |
| Airflow Scheduler | ✅ Running | ⚠️ Healthcheck issue (service OK) |
| Airflow Worker | ✅ Running | ✅ Healthy |
| N8N | ✅ Running | N/A |
| PCrawler API | ✅ Running | N/A |
| PostgreSQL | ✅ Running | ✅ Healthy |
| Redis | ✅ Running | N/A |

### Fixed Issues

1. ✅ Airflow image compatibility (2.10.4-python3.12)
2. ✅ Permission issues (run as root)
3. ✅ Database migration (fresh volumes)
4. ✅ psycopg2 missing (use full image, not slim)

### Known Issues

1. ⚠️ Scheduler healthcheck fails (service runs correctly, ignore)
2. ℹ️ Docker Compose version warning (cosmetic, ignore)

### Performance

- Cold start: ~3-4 minutes
- Warm start: ~2 minutes
- Airflow init: ~60 seconds

---

## FAQs

**Q: Do I need API for Airflow?**
**A:** ❌ No! Airflow imports Python directly. API only for N8N.

**Q: Which orchestrator should I use?**
**A:**
- Production/scheduled jobs → Airflow
- Quick tests/prototyping → N8N
- Team collaboration → N8N
- Heavy workflows → Airflow

**Q: Best extraction strategy?**
**A:** `"strategy": "auto"` - combines all extractors

**Q: How to handle pagination?**
**A:** Use `pcrawler_two_phase_crawl` DAG with pagination config

**Q: Can I crawl JavaScript-heavy sites?**
**A:** Yes, use `"strategy": "crawl4ai"` or add wait time

**Q: How to export results?**
**A:** Query database and export to CSV:
```bash
sqlite3 data/crawler_orchestrator.db
.mode csv
.output results.csv
SELECT * FROM data_items;
```

**Q: Scheduler shows unhealthy?**
**A:** Ignore - it's a healthcheck endpoint issue, service runs fine

**Q: How to schedule daily crawls?**
**A:** Edit DAG: `schedule_interval='0 2 * * *'` (daily at 2 AM)

---

## Support & Resources

**Documentation:**
- README.md - Overview & quick start
- AIRFLOW.md - Airflow guide & two-phase tutorial
- N8N.md - N8N setup & workflows
- REFERENCE.md - This file

**Source Code:**
- `airflow/dags/` - DAG files
- `app/engine/` - PCrawler engine
- `app/api/` - FastAPI backend

**Services:**
- Airflow UI: http://localhost:8080 (admin/admin)
- N8N UI: http://localhost:5678
- API Docs: http://localhost:8000/docs

---

**🎉 Happy crawling!**
