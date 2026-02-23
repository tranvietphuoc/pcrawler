#!/bin/bash
echo "Testing Redis Caching + Smart Delay..."

# Test with 3 IDs to verify caching works
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_caching",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["4148211442051417284", "651697441051575993", "2067851555008260052"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 3,
    "timeout": 120
  }'

echo -e "\n\nWaiting 60s for search + caching..."
sleep 60

echo -e "\n\nChecking logs for cache activity..."
docker logs pcrawler-worker-batch --tail 150 | grep -E "(Cache|Delaying|DuckDuckGo Search)" | tail -30

echo -e "\n\nChecking Redis cache keys..."
docker exec pcrawler-redis redis-cli KEYS "search:*" | head -10

echo -e "\n\nTesting cache HIT - running same search again..."
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_caching_2",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["4148211442051417284"],
    "selectors": {
      "company_name": ["h1", ".main__name", "title"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'

sleep 20

echo -e "\n\nChecking for cache HIT..."
docker logs pcrawler-worker-batch --tail 50 | grep -E "(Cache HIT|Cache.*HIT)" | tail -5
