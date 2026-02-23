#!/bin/bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_google_v2",
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["3725096146518008018"],
    "selectors": {
      "company_name": [".main__name", "h1.main__name"]
    },
    "enrich_google": true,
    "batch_size": 1,
    "timeout": 120
  }'
