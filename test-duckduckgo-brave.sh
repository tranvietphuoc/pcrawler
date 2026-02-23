#!/bin/bash
echo "Testing DuckDuckGo + Brave Search for company website discovery..."

# Test với một vài company names
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_duckduckgo_brave",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3725096146518008018"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'

echo -e "\n\nWaiting 25s for search + enrich..."
sleep 25

echo -e "\n\nChecking logs for search results..."
docker logs pcrawler-worker-batch --tail 120 | grep -E "(DuckDuckGo|Brave Search|Enrich|Found from|candidate URLs)" | tail -30
