#!/bin/bash
echo "Testing Stealth Playwright Google Search..."

# Test với company name thực tế (từ Zalo OA)
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_stealth_google",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["308658433962596839"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'

echo -e "\n\nWaiting 20s for Stealth Playwright..."
sleep 20

echo -e "\nChecking logs for Google search results..."
docker logs pcrawler-worker-batch --tail 100 | grep -E "(Stealth Playwright|candidate URLs|MATCHING domain|recaptcha)" | tail -20
