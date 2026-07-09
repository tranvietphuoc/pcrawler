#!/bin/bash
# Test Google enrich feature

echo "Testing Google enrich with 1 URL..."

curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_google_enrich",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3725096146518008018"],
    "selectors": {
      "company_name": [".main__name", "h1.main__name", ".oa-name"],
      "business_type": [".main__profile-type"],
      "phone": [".profile__list-item a[href^=\"tel:\"]"],
      "website": [".profile__list-item a[href^=\"http\"]"],
      "descriptions": ["div.profile__description"]
    },
    "extraction_strategy": "lxml",
    "enrich_google": true,
    "batch_size": 1,
    "max_concurrent": 1,
    "timeout": 120
  }'

echo -e "\n\nWaiting 5 seconds for task to start..."
sleep 5

echo -e "\nChecking worker logs for Google enrich..."
docker logs pcrawler-worker --tail 50 | grep -i "enrich\|google\|crawling"
