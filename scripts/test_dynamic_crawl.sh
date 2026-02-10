#!/bin/bash
# Quick test script để verify Dynamic Crawl Workflow

set -e

API_URL="http://localhost:8000"
TABLE_NAME="test_dynamic_crawl_$(date +%s)"

echo "🧪 Testing Dynamic Crawl Workflow"
echo "=================================="
echo ""
echo "API URL: $API_URL"
echo "Table: $TABLE_NAME"
echo ""

# Check if API is running
echo "1️⃣ Checking if API is running..."
if ! curl -s "$API_URL/health" > /dev/null; then
    echo "❌ API is not running. Start with: docker compose up -d"
    exit 1
fi
echo "✅ API is running"
echo ""

# Create table
echo "2️⃣ Creating test table..."
curl -s -X POST "$API_URL/tables" \
  -H "Content-Type: application/json" \
  -d "{
    \"name\": \"$TABLE_NAME\",
    \"schema_def\": [
      {\"name\": \"title\", \"type\": \"String\"},
      {\"name\": \"description\", \"type\": \"String\"}
    ]
  }" | jq '.'
echo ""

# Start crawl
echo "3️⃣ Starting dynamic crawl..."
RESPONSE=$(curl -s -X POST "$API_URL/n8n/crawl/dynamic" \
  -H "Content-Type: application/json" \
  -d "{
    \"table_name\": \"$TABLE_NAME\",
    \"url_pattern\": \"https://example.com/{id}\",
    \"ids\": [\"test1\", \"test2\"],
    \"selectors\": {
      \"title\": [\"h1\", \"title\"],
      \"description\": [\"meta[name='description']\"]
    },
    \"batch_size\": 2,
    \"max_concurrent\": 2
  }")

EXEC_ID=$(echo "$RESPONSE" | jq -r '.execution_id')
echo "$RESPONSE" | jq '.'
echo ""

if [ "$EXEC_ID" = "null" ] || [ -z "$EXEC_ID" ]; then
    echo "❌ Failed to start crawl"
    exit 1
fi

echo "✅ Crawl started with execution_id: $EXEC_ID"
echo ""

# Wait and check status
echo "4️⃣ Checking status (waiting 5 seconds)..."
sleep 5

STATUS=$(curl -s "$API_URL/n8n/status/$EXEC_ID")
echo "$STATUS" | jq '.'
echo ""

# Check table count
echo "5️⃣ Checking table count..."
COUNT=$(curl -s "$API_URL/tables/$TABLE_NAME/count")
echo "$COUNT" | jq '.'
echo ""

# Get data
echo "6️⃣ Getting data..."
DATA=$(curl -s "$API_URL/tables/$TABLE_NAME/data?limit=10")
echo "$DATA" | jq '.'
echo ""

echo "=================================="
echo "✅ Test completed!"
echo ""
echo "Next steps:"
echo "- View data: curl $API_URL/tables/$TABLE_NAME/data | jq"
echo "- Check status: curl $API_URL/n8n/status/$EXEC_ID | jq"
echo "- Export CSV: curl $API_URL/tables/$TABLE_NAME/export -o test.csv"
echo ""
echo "Clean up:"
echo "- Delete table: (TODO: add delete endpoint)"
