#!/bin/bash
# Fix N8N Permission Errors - Complete Solution

echo "🔧 Fixing N8N Permission Errors..."
echo ""

# Step 1: Check docker-compose.yml
echo "✅ Step 1: Checking docker-compose.yml..."
if grep -q "./n8n/workflows:/home/node/.n8n/workflows" docker-compose.yml 2>/dev/null; then
    echo "❌ FOUND: Old volume mount in docker-compose.yml"
    echo "   Please remove this line:"
    echo "   - ./n8n/workflows:/home/node/.n8n/workflows:z"
    exit 1
else
    echo "✅ docker-compose.yml OK - no workflow volume mount"
fi

# Step 2: Remove workflow files from host
echo ""
echo "✅ Step 2: Cleaning workflow files..."
if [ -d "n8n/workflows" ]; then
    rm -rf n8n/workflows/*.json 2>/dev/null
    echo "✅ Removed workflow files from host"
else
    echo "✅ No workflow files to remove"
fi

# Step 3: Complete N8N reset
echo ""
echo "✅ Step 3: Resetting N8N container and database..."
docker compose down n8n
docker volume rm pcrawler_n8n_data 2>/dev/null || true
docker compose up -d n8n

# Step 4: Wait for N8N to start
echo ""
echo "⏳ Waiting for N8N to start..."
sleep 10

# Step 5: Verify
echo ""
echo "🔍 Verification:"
echo ""

# Check container
if docker compose ps n8n | grep -q "Up"; then
    echo "✅ N8N container is running"
else
    echo "❌ N8N container not running"
    exit 1
fi

# Check logs for permission errors
if docker logs pcrawler-n8n --tail 20 2>&1 | grep -qi "permission"; then
    echo "⚠️  WARNING: Still seeing permission errors in logs"
    echo "   This might be from browser cache"
else
    echo "✅ No permission errors in logs"
fi

# Check workflows directory
WORKFLOW_COUNT=$(docker exec pcrawler-n8n ls -1 /home/node/.n8n/workflows/ 2>/dev/null | wc -l)
if [ "$WORKFLOW_COUNT" -eq 0 ]; then
    echo "✅ Workflows directory is empty"
else
    echo "⚠️  Found $WORKFLOW_COUNT workflow files in container"
fi

echo ""
echo "🎉 N8N Reset Complete!"
echo ""
echo "📋 Next Steps:"
echo ""
echo "1. Open INCOGNITO/PRIVATE browser window:"
echo "   Chrome: Ctrl+Shift+N"
echo "   Firefox: Ctrl+Shift+P"
echo ""
echo "2. Navigate to: http://localhost:5678"
echo ""
echo "3. Setup N8N (first time):"
echo "   - Create owner account"
echo "   - Email: admin@localhost (or any)"
echo "   - Password: (choose a password)"
echo ""
echo "4. Import workflow:"
echo "   - Click '+' → 'Import from file'"
echo "   - Select: docs/n8n-workflows/dynamic-crawl-from-file.json"
echo "   - Click 'Save'"
echo ""
echo "5. Execute workflow:"
echo "   - Click 'Execute Workflow'"
echo "   - Monitor progress"
echo ""
echo "⚠️  IMPORTANT: Use incognito/private window to avoid browser cache!"
echo ""
