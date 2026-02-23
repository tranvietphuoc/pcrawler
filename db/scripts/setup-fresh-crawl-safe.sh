#!/bin/bash
# Docker-compose safe version - auto-detect container names
set -e

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$( cd "$SCRIPT_DIR/../.." && pwd )"

# Parameters
IDS_FILE="${1}"
BATCH_SIZE="${2:-200}"
DB_PATH="data/crawler_orchestrator.db"

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${GREEN}=====================================${NC}"
echo -e "${GREEN}PCrawler - Fresh Database Setup${NC}"
echo -e "${GREEN}=====================================${NC}"
echo ""

# Auto-detect container names
echo -e "${YELLOW}🔍 Detecting containers...${NC}"

API_CONTAINER=$(docker ps --format "{{.Names}}" | grep -w "pcrawler-api" | head -1)
WORKER_CONTAINER=$(docker ps --format "{{.Names}}" | grep -w "pcrawler-worker-batch" | head -1)

if [ -z "$API_CONTAINER" ]; then
    echo -e "${RED}❌ Error: pcrawler-api container not found${NC}"
    echo ""
    echo "Available containers:"
    docker ps --format "table {{.Names}}\t{{.Status}}"
    echo ""
    echo "Please start containers first:"
    echo "  docker compose -f docker-compose.n8n.yml up -d"
    exit 1
fi

echo -e "${GREEN}✅ Found containers:${NC}"
echo "  API: $API_CONTAINER"
echo "  Worker: $WORKER_CONTAINER"
echo ""

# Validate inputs
if [ -z "$IDS_FILE" ] || [ ! -f "$IDS_FILE" ]; then
    echo -e "${RED}❌ Error: IDs file not found: $IDS_FILE${NC}"
    echo ""
    echo "Usage: $0 /path/to/zalo_oa_ids.txt [batch_size]"
    exit 1
fi

echo -e "${YELLOW}📋 Configuration:${NC}"
echo "  IDs file: $IDS_FILE"
echo "  Batch size: $BATCH_SIZE"
echo "  Database: $DB_PATH"
echo ""

# Count IDs
TOTAL_IDS=$(grep -c . "$IDS_FILE" || true)
TOTAL_BATCHES=$(( (TOTAL_IDS + BATCH_SIZE - 1) / BATCH_SIZE ))

echo -e "${YELLOW}📊 Stats:${NC}"
echo "  Total IDs: $TOTAL_IDS"
echo "  Total batches: $TOTAL_BATCHES"
echo "  Estimated time: $(( TOTAL_BATCHES * 2 / 24 )) days"
echo ""

read -p "Continue with setup? (y/n) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    exit 1
fi

# Step 1: Remove old database (including WAL/SHM files)
echo -e "${YELLOW}🗑️  Step 1/5: Removing old database...${NC}"
docker exec $API_CONTAINER sh -c "rm -f ${DB_PATH}*" 2>/dev/null || true
echo -e "${GREEN}✅ Old database and auxiliary files removed${NC}"
echo ""

# Step 2: Create fresh database
echo -e "${YELLOW}🔨 Step 2/5: Creating fresh database...${NC}"
docker exec -i $API_CONTAINER sqlite3 $DB_PATH < "$PROJECT_ROOT/db/migrations/init_fresh_db.sql"

# Verify tables created
TABLE_COUNT=$(docker exec $API_CONTAINER sqlite3 $DB_PATH "SELECT COUNT(*) FROM sqlite_master WHERE type='table';")
if [ "$TABLE_COUNT" -ge 4 ]; then
    echo -e "${GREEN}✅ Database schema created ($TABLE_COUNT tables)${NC}"
else
    echo -e "${RED}❌ Database creation failed${NC}"
    exit 1
fi
echo ""

# Step 3: Copy IDs file
echo -e "${YELLOW}📤 Step 3/5: Copying IDs file to container...${NC}"
docker cp "$IDS_FILE" $API_CONTAINER:/tmp/import_ids.txt
echo -e "${GREEN}✅ IDs file copied${NC}"
echo ""

# Step 4: Import IDs
echo -e "${YELLOW}📥 Step 4/5: Importing $TOTAL_IDS IDs...${NC}"
docker exec $API_CONTAINER python3 db/scripts/import_ids_sqlite.py /tmp/import_ids.txt $BATCH_SIZE $DB_PATH

# Verify import
IMPORTED_COUNT=$(docker exec $API_CONTAINER sqlite3 $DB_PATH "SELECT COUNT(*) FROM crawl_queue;" 2>/dev/null || echo "0")
if [ "$IMPORTED_COUNT" -eq "$TOTAL_IDS" ]; then
    echo -e "${GREEN}✅ Import verified: $IMPORTED_COUNT IDs${NC}"
else
    echo -e "${RED}❌ Import failed: Expected $TOTAL_IDS, got $IMPORTED_COUNT${NC}"
    exit 1
fi
echo ""

# Step 5: Restart services
echo -e "${YELLOW}🔄 Step 5/5: Restarting services...${NC}"
docker restart $API_CONTAINER $WORKER_CONTAINER
echo "Waiting for services to start..."
sleep 5
echo -e "${GREEN}✅ Services restarted${NC}"
echo ""

# Verify API
echo -e "${YELLOW}🔍 Verifying API...${NC}"
sleep 2
if curl -s http://localhost:8000/n8n/health 2>/dev/null | grep -q "crawl/batch-auto"; then
    echo -e "${GREEN}✅ API endpoint available${NC}"
else
    echo -e "${YELLOW}⚠️  API endpoint not responding yet (may need more time)${NC}"
    echo "Check with: curl http://localhost:8000/n8n/health"
fi
echo ""

# Show queue status
echo -e "${GREEN}=====================================${NC}"
echo -e "${GREEN}✅ Setup Complete!${NC}"
echo -e "${GREEN}=====================================${NC}"
echo ""

docker exec $API_CONTAINER sqlite3 $DB_PATH "
SELECT
  '📊 Queue Status' as info,
  '' as value
UNION ALL
SELECT
  '  Total IDs:',
  CAST(COUNT(*) AS TEXT)
FROM crawl_queue
UNION ALL
SELECT
  '  Batches:',
  CAST(MIN(batch_number) AS TEXT) || ' - ' || CAST(MAX(batch_number) AS TEXT)
FROM crawl_queue
UNION ALL
SELECT
  '  Status:',
  status || ' (' || CAST(COUNT(*) AS TEXT) || ')'
FROM crawl_queue
GROUP BY status;
"

echo ""
echo -e "${YELLOW}📝 Next Steps:${NC}"
echo ""
echo "1. Import N8N workflow:"
echo "   File: docs/n8n-workflows/scheduled-batch-auto-sqlite.json"
echo "   N8N URL: http://localhost:5678"
echo ""
echo "2. Activate workflow in N8N"
echo ""
echo "3. Monitor progress:"
echo "   docker exec $API_CONTAINER sqlite3 $DB_PATH \"SELECT * FROM batch_progress;\""
echo ""
echo "4. Check logs:"
echo "   docker logs $WORKER_CONTAINER --tail 100 -f"
echo ""
echo -e "${GREEN}🚀 Happy crawling!${NC}"
