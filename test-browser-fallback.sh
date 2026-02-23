#!/bin/bash
echo "Testing browser fallback for websites with no contact info in httpx..."

# Test with IntrustCA (failed before - no contact info found)
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_browser_fallback",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["2067851555008260052"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'

echo -e "\n\nWaiting 30s for browser fallback retry..."
sleep 30

echo -e "\n\nChecking logs for Playwright retry..."
docker logs pcrawler-worker-batch --tail 100 | grep -E "(Playwright|Enrich|phone_website|email|facebook|Found from)" | tail -25

echo -e "\n\nChecking database for contact info..."
docker exec pcrawler-postgres psql -U pcrawler -d pcrawler -c "SELECT company_name, website, phone_website, email, facebook FROM test_browser_fallback LIMIT 5;"
