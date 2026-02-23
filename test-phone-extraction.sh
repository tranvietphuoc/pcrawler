#!/bin/bash
echo "Testing improved phone extraction from website..."

# Test với website có phone number
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_phone_extract",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["1967905539750115938"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"],
      "website": [".profile__list-item a[href^=\"http\"]"]
    },
    "enrich_website": true,
    "enrich_google": false,
    "batch_size": 1,
    "timeout": 120
  }'

echo -e "\n\nWaiting 20s for website enrich..."
sleep 20

echo -e "\nChecking logs for phone extraction..."
docker logs pcrawler-worker-batch --tail 80 | grep -E "(Extracted phone|phone_website|Found from)" | tail -15

echo -e "\n\nChecking database for phone_website column..."
docker exec pcrawler-postgres psql -U pcrawler -d pcrawler -c "SELECT company_name, website, phone_website FROM test_phone_extract LIMIT 5;"
