# Quick Start - Fresh Database Setup

## Prerequisite

- ✅ Docker containers running: `docker compose -f docker-compose.n8n.yml up -d`
- ✅ File IDs sẵn sàng (1 ID per line): `/path/to/zalo_oa_ids.txt`

---

## Setup trong 5 phút

### 1 Command - Setup Everything

```bash
# Make script executable
chmod +x db/scripts/setup-fresh-crawl.sh

# Run setup
./db/scripts/setup-fresh-crawl.sh /path/to/your/zalo_oa_ids.txt 200

# Example:
./db/scripts/setup-fresh-crawl.sh /tmp/zalo_oa_ids.txt 200
```

**Script sẽ tự động**:
1. ✅ Xóa database cũ
2. ✅ Tạo database mới với schema đầy đủ
3. ✅ Import 20k IDs vào crawl_queue
4. ✅ Initialize batch_progress
5. ✅ Restart services
6. ✅ Verify API endpoint

**Expected output**:
```
=====================================
PCrawler - Fresh Database Setup
=====================================

📋 Configuration:
  IDs file: /tmp/zalo_oa_ids.txt
  Batch size: 200
  Database: data/crawler_orchestrator.db

📊 Stats:
  Total IDs: 20000
  Total batches: 100
  Estimated time: 8 days

Continue with setup? (y/n) y

🗑️  Step 1/5: Removing old database...
✅ Old database removed

🔨 Step 2/5: Creating fresh database...
✅ Database schema created

📤 Step 3/5: Copying IDs file to container...
✅ IDs file copied

📥 Step 4/5: Importing 20000 IDs...
📥 Reading IDs from: /tmp/import_ids.txt
📊 Total IDs: 20000
📦 Batch size: 200
📦 Total batches: 100
💾 Database: data/crawler_orchestrator.db
🗑️  Clearing existing queue...
🔄 Importing IDs...
📊 Initializing progress tracking...

✅ Import completed!
   Total IDs: 20000
   Batches: 1 - 100

✅ Import verified: 20000 IDs

🔄 Step 5/5: Restarting services...
Waiting for services to start...
✅ Services restarted

🔍 Verifying API...
✅ API endpoint available

=====================================
✅ Setup Complete!
=====================================

📊 Queue Status
  Total IDs:        20000
  Batches:          1 - 100
  Status:           pending (20000)

📝 Next Steps:

1. Import N8N workflow:
   File: docs/n8n-workflows/scheduled-batch-auto-sqlite.json
   N8N URL: http://localhost:5678

2. Activate workflow in N8N

3. Monitor progress:
   docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "SELECT * FROM batch_progress;"

4. Check logs:
   docker logs pcrawler-worker --tail 100 -f

🚀 Happy crawling!
```

---

## Import N8N Workflow (5 phút)

### Step 1: Open N8N
```
http://localhost:5678
```

### Step 2: Import Workflow
1. Click **Workflows** → **Add Workflow**
2. Click **⋮** (menu) → **Import from File**
3. Select: `docs/n8n-workflows/scheduled-batch-auto-sqlite.json`
4. Click **Save**

### Step 3: Activate Workflow
1. Toggle **Active** switch (top right)
2. Workflow sẽ chạy ngay lần đầu tiên
3. Sau đó tự động mỗi 2 tiếng

---

## Verify Everything Works (2 phút)

### Check First Batch Started

```bash
# Check if first batch is processing
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
SELECT
  batch_number,
  status,
  COUNT(*) as count
FROM crawl_queue
GROUP BY batch_number, status
ORDER BY batch_number
LIMIT 5;
"

# Expected:
# 1|processing|200
# 2|pending|200
# 3|pending|200
```

### Check Worker Logs

```bash
docker logs pcrawler-worker --tail 50 -f

# Should see:
# [INFO] [execution-id] [1/200] Crawling: https://oa.zalo.me/123...
# [INFO] [execution-id] ✅ Saved to zalo_oa_companies: https://oa.zalo.me/123...
```

### Check Database Growing

```bash
# Wait 5-10 minutes, then check
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
SELECT COUNT(*) as total_crawled FROM zalo_oa_companies;
"

# Should see increasing numbers:
# First check: 10
# After 5 min: 50
# After 10 min: 150-200
```

---

## Monitoring Commands

### Overall Progress

```bash
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
SELECT
  total_ids,
  total_batches,
  completed_batches,
  ROUND(CAST(completed_batches AS FLOAT) / total_batches * 100, 1) as progress_percent,
  datetime(last_updated) as last_updated
FROM batch_progress;
"
```

### Status Breakdown

```bash
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
SELECT
  status,
  COUNT(*) as count,
  ROUND(CAST(COUNT(*) AS FLOAT) / (SELECT COUNT(*) FROM crawl_queue) * 100, 1) as percent
FROM crawl_queue
GROUP BY status
ORDER BY status;
"
```

### Recent Completed Batches

```bash
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
SELECT
  batch_number,
  COUNT(*) as ids_count,
  MIN(status) as status,
  datetime(MAX(completed_at)) as completed_at
FROM crawl_queue
WHERE status = 'completed'
GROUP BY batch_number
ORDER BY batch_number DESC
LIMIT 10;
"
```

### Check Data Quality

```bash
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
SELECT
  COUNT(*) as total_companies,
  COUNT(website) as has_website,
  COUNT(phone_website) as has_phone_website,
  COUNT(email) as has_email,
  COUNT(facebook) as has_facebook,
  ROUND(CAST(COUNT(website) AS FLOAT) / COUNT(*) * 100, 1) as website_percent
FROM zalo_oa_companies;
"
```

---

## Troubleshooting

### Issue: Script fails at import step

```bash
# Check if tables exist
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db ".tables"

# Should see:
# batch_progress   crawl_queue      executions       zalo_oa_companies

# If missing, re-run init:
docker exec -i pcrawler-api sqlite3 data/crawler_orchestrator.db < db/migrations/init_fresh_db.sql
```

### Issue: API endpoint not responding

```bash
# Check API logs
docker logs pcrawler-api --tail 100

# Restart API
docker restart pcrawler-api

# Test endpoint
curl -X POST http://localhost:8000/n8n/crawl/batch-auto \
  -H "Content-Type: application/json" \
  -d '{"batch_size": 10}'
```

### Issue: Worker not processing

```bash
# Check worker logs
docker logs pcrawler-worker --tail 100

# Check Celery status
docker exec pcrawler-worker celery -A app.tasks.celery_app status

# Restart worker
docker restart pcrawler-worker
```

### Issue: Database locked

```bash
# Check WAL mode
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "PRAGMA journal_mode;"
# Should return: wal

# If not, enable it:
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "PRAGMA journal_mode=WAL;"
```

---

## Expected Timeline

```
Day 0 (Now):    Setup (5 min) + First batch starts
Day 1:          12 batches completed (2,400 IDs)
Day 2:          24 batches completed (4,800 IDs)
Day 4:          48 batches completed (9,600 IDs) - Halfway!
Day 6:          72 batches completed (14,400 IDs)
Day 8:          96 batches completed (19,200 IDs)
Day 8-9:        100 batches completed (20,000 IDs) - DONE!
```

**Check progress daily**:
```bash
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "SELECT * FROM batch_progress;"
```

---

## Stopping/Pausing

### Pause Crawl
1. Go to N8N workflow
2. Toggle **Active** → OFF
3. Current batch will complete, then stop

### Resume Crawl
1. Toggle **Active** → ON
2. Will pick up from next pending batch

### Emergency Stop
```bash
# Stop all containers
docker compose -f docker-compose.n8n.yml stop

# Resume later
docker compose -f docker-compose.n8n.yml start
```

---

## Final Export (After 8-9 days)

```bash
# Export to CSV
docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "
.headers on
.mode csv
.output /tmp/zalo_oa_enriched.csv
SELECT
  company_name,
  website,
  phone as phone_zalo,
  phone_website,
  email,
  facebook,
  descriptions,
  business_type
FROM zalo_oa_companies
WHERE website IS NOT NULL
ORDER BY company_name;
.quit
"

# Copy from container
docker cp pcrawler-api:/tmp/zalo_oa_enriched.csv ./zalo_oa_enriched_$(date +%Y%m%d).csv

echo "✅ Exported to: ./zalo_oa_enriched_$(date +%Y%m%d).csv"
```

---

## Support

Nếu gặp vấn đề:
1. Check logs: `docker logs pcrawler-worker --tail 100`
2. Check database: `docker exec pcrawler-api sqlite3 data/crawler_orchestrator.db "SELECT * FROM batch_progress;"`
3. Check N8N executions: http://localhost:5678/workflow/<id>/executions
