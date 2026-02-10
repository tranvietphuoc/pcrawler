# Scripts - Dynamic Crawl Helper

Scripts hỗ trợ crawl dữ liệu với Dynamic Workflow API.

## 🚀 Quick Usage

### Crawl Zalo OA với danh sách IDs

```bash
python scripts/crawl_from_ids.py \
  --ids-file scripts/examples/zalo_oa_ids.txt \
  --table-name zalo_oa_companies \
  --url-pattern "https://oa.zalo.me/{id}" \
  --config scripts/configs/zalo_oa.json \
  --output data/zalo_oa_output.csv
```

### Crawl 20k IDs

```bash
# Có file ids_20k.txt với 20,000 IDs
python scripts/crawl_from_ids.py \
  --ids-file data/ids_20k.txt \
  --table-name zalo_oa_20k \
  --url-pattern "https://oa.zalo.me/{id}" \
  --config scripts/configs/zalo_oa.json \
  --batch-size 100 \
  --max-concurrent 5 \
  --output data/zalo_oa_20k.csv
```

### Start và không chờ

```bash
python scripts/crawl_from_ids.py \
  --ids-file data/ids.txt \
  --table-name my_table \
  --url-pattern "https://example.com/{id}" \
  --config configs/my_config.json \
  --no-wait
```

Sau đó kiểm tra tiến trình thủ công:
```bash
curl http://localhost:8000/n8n/status/{execution_id}
```

## 📋 Config Format

File config JSON cần có format:

```json
{
  "schema_def": [
    {"name": "field1", "type": "String"},
    {"name": "field2", "type": "String"}
  ],
  "selectors": {
    "field1": ["css-selector-1", "css-selector-2"],
    "field2": [".another-selector"]
  },
  "wait_for_selectors": [".required-selector"]
}
```

### Schema Types

- `String` - Text
- `Integer` - Numbers
- `Float` - Decimals
- `Boolean` - true/false
- `DateTime` - Timestamps
- `JSON` - Objects/Arrays

### Selectors

Mỗi field có thể có nhiều selectors (fallback):
```json
"company_name": [
  "h1.title",           // Try first
  ".company-name",      // Fallback 1
  "meta[property='og:title']"  // Fallback 2
]
```

## 📂 File Structure

```
scripts/
├── crawl_from_ids.py          # Main script
├── configs/
│   ├── zalo_oa.json           # Zalo OA config
│   └── example.json           # Template
└── examples/
    └── zalo_oa_ids.txt        # Sample IDs
```

## 🔧 Parameters

| Parameter | Required | Description | Default |
|-----------|----------|-------------|---------|
| `--ids-file` | ✅ | File chứa IDs | - |
| `--table-name` | ✅ | Tên table | - |
| `--url-pattern` | ✅ | URL pattern với {id} | - |
| `--config` | ✅ | JSON config file | - |
| `--api-url` | ❌ | API URL | http://localhost:8000 |
| `--batch-size` | ❌ | Batch size | 100 |
| `--max-concurrent` | ❌ | Max concurrent | 5 |
| `--output` | ❌ | Output CSV | output.csv |
| `--no-wait` | ❌ | Không chờ completion | False |

## 🎯 Examples

### Example 1: LinkedIn Companies

**ids.txt:**
```
microsoft
google
facebook
```

**config.json:**
```json
{
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "industry", "type": "String"},
    {"name": "followers", "type": "String"}
  ],
  "selectors": {
    "company_name": ["h1.org-top-card-summary__title"],
    "industry": [".org-top-card-summary__industry"],
    "followers": [".org-top-card-summary__followers-count"]
  }
}
```

**Run:**
```bash
python scripts/crawl_from_ids.py \
  --ids-file linkedin_ids.txt \
  --table-name linkedin_companies \
  --url-pattern "https://linkedin.com/company/{id}" \
  --config linkedin_config.json
```

### Example 2: E-commerce Products

**ids.txt:**
```
PROD001
PROD002
PROD003
```

**config.json:**
```json
{
  "schema_def": [
    {"name": "product_name", "type": "String"},
    {"name": "price", "type": "Float"},
    {"name": "stock", "type": "Integer"}
  ],
  "selectors": {
    "product_name": ["h1.product-title"],
    "price": [".price-value"],
    "stock": [".stock-count"]
  }
}
```

**Run:**
```bash
python scripts/crawl_from_ids.py \
  --ids-file product_ids.txt \
  --table-name products \
  --url-pattern "https://shop.example.com/product/{id}" \
  --config product_config.json \
  --batch-size 50
```

## 📊 Monitoring

Script sẽ hiển thị:
- ✅ Loading IDs
- ✅ Starting crawl
- ✅ Progress updates
- ✅ Completion status
- ✅ Final count
- ✅ CSV export

Example output:
```
📂 Loading IDs from data/ids.txt...
   Found 20000 IDs
📂 Loading config from configs/zalo_oa.json...
🚀 Starting crawl for 20000 URLs...
   Table: zalo_oa_companies
   Batch size: 100
   Max concurrent: 5

✅ Crawl started!
   Execution ID: abc-123-def
   Status URL: http://localhost:8000/n8n/status/abc-123-def

⏳ Waiting for completion (checking every 10s)...
   Status: running | Progress: 45% | Processing batch 90 of 200
✅ Crawl completed successfully!

📊 Total records in table: 19850

📥 Exporting to output.csv...
✅ Exported to output.csv

🎉 Done!
```

## 🐛 Troubleshooting

### Script fails with connection error
```bash
# Check if API is running
curl http://localhost:8000/health

# Check docker services
docker compose ps
```

### No data extracted
```bash
# Test with 1 URL first
echo "1967905539750115938" > test.txt
python scripts/crawl_from_ids.py \
  --ids-file test.txt \
  --table-name test_table \
  --url-pattern "https://oa.zalo.me/{id}" \
  --config configs/zalo_oa.json
```

### Too slow
```bash
# Increase concurrent
--max-concurrent 10

# Increase batch size
--batch-size 200
```
