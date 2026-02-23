#!/bin/bash
# Quick test script for load-ids endpoint

echo "========================================="
echo "TEST: Load IDs Endpoint"
echo "========================================="

# Test 1: Check file exists
echo -e "\n1. Checking file..."
docker exec pcrawler-api ls -la /data/zalo_oa_ids.txt

# Test 2: Show file content
echo -e "\n2. File content:"
docker exec pcrawler-api cat /data/zalo_oa_ids.txt

# Test 3: Test API endpoint (limit=2)
echo -e "\n3. Test API (limit=2):"
docker exec pcrawler-api python3 -c "
import requests
resp = requests.get('http://localhost:8000/n8n/load-ids', params={'file_path': '/data/zalo_oa_ids.txt', 'limit': 2})
print(resp.json())
"

# Test 4: Test API endpoint (all IDs)
echo -e "\n4. Test API (all IDs):"
docker exec pcrawler-api python3 -c "
import requests
resp = requests.get('http://localhost:8000/n8n/load-ids', params={'file_path': '/data/zalo_oa_ids.txt'})
print(resp.json())
"

echo -e "\n========================================="
echo "✅ Tests completed!"
echo "========================================="
