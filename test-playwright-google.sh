#!/bin/bash
echo "Testing Google search with Playwright..."

curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_playwright_google",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3725096146518008018"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'

echo -e "\n\nWaiting 20s for Playwright Google search..."
sleep 20

echo -e "\nChecking logs for Google search results..."
docker logs pcrawler-worker-batch --tail 80 | grep -A5 -B2 "Google Search\|candidate URLs"
