#!/bin/bash
echo "Testing Google search with real company..."

curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_google_simple",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["2515301521536842859"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'

EXEC_ID=$(curl -s -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_google_simple",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["2515301521536842859"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }' | jq -r '.execution_id')

echo -e "\n\nWaiting 15s for crawl..."
sleep 15

echo -e "\nChecking worker logs for Google search..."
docker logs pcrawler-worker --tail 100 | grep -A10 "Google Search"
