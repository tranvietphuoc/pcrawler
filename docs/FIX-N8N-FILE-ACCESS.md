# FIX: N8N File Access Permission Error

## ❌ Lỗi gặp phải

```
Access to the file is not allowed. Allowed paths: /home/node/.n8n-files
```

## 🔍 Nguyên nhân

N8N có security restriction:
- **Chỉ cho phép** đọc files từ: `/home/node/.n8n-files/`
- **Không cho phép** đọc từ: `/data/`, `/tmp/`, hoặc bất kỳ path nào khác

## ✅ Giải pháp

### 1. Sửa docker-compose.n8n.yml

```yaml
# TRƯỚC (SAI):
n8n:
  volumes:
    - ./scripts/examples:/data:z  # ❌ N8N không đọc được

# SAU (ĐÚNG):
n8n:
  volumes:
    - ./scripts/examples:/home/node/.n8n-files:z  # ✅ Path allowed
```

### 2. Update workflows

**Tất cả workflows phải dùng path:**
```
/home/node/.n8n-files/zalo_oa_ids.txt
```

**KHÔNG dùng:**
```
/data/zalo_oa_ids.txt  ❌
```

### 3. Restart N8N

```bash
docker compose -f docker-compose.n8n.yml down n8n
docker compose -f docker-compose.n8n.yml up -d n8n
```

### 4. Verify

```bash
# Check file mounted vào container
docker exec pcrawler-n8n ls -lah /home/node/.n8n-files/

# Output:
# -rw-r--r-- 1 node node 391K zalo_oa_ids.txt (20,262 IDs)
# -rw-r--r-- 1 node node  58B zalo_oa_ids.test.txt (3 IDs)
```

## 📁 File Structure

### Host (scripts/examples/)

```
scripts/examples/
├── zalo_oa_ids.txt       → 20,262 IDs (PRODUCTION)
└── zalo_oa_ids.test.txt  → 3 IDs (TESTING)
```

### Container (/home/node/.n8n-files/)

```
/home/node/.n8n-files/
├── zalo_oa_ids.txt       → 20,262 IDs (mounted)
└── zalo_oa_ids.test.txt  → 3 IDs (mounted)
```

## 🔧 Workflows đã update

**✅ Đã fix:**
- `docs/n8n-workflows/two-phase-crawl-complete.json`
- `docs/n8n-workflows/dynamic-crawl-from-file.json`

**Path trong workflow:**
```json
{
  "parameters": {
    "filePath": "/home/node/.n8n-files/zalo_oa_ids.txt"
  },
  "name": "Read IDs File",
  "type": "n8n-nodes-base.readBinaryFile"
}
```

## 🚀 Test ngay

**Import workflow:**
```bash
# 1. Truy cập N8N (incognito)
http://localhost:5678

# 2. Import workflow
# Click "+" → "Import from file"
# Chọn: docs/n8n-workflows/two-phase-crawl-complete.json

# 3. Execute
# Click "Execute Workflow"
```

**Node "Read IDs File" sẽ:**
- ✅ Đọc thành công `/home/node/.n8n-files/zalo_oa_ids.txt`
- ✅ Parse 20,262 IDs
- ✅ Limit 100 IDs để test (có thể remove)

## 📝 Files Available

### Production File (20,262 IDs)
```bash
# Host
cat scripts/examples/zalo_oa_ids.txt | wc -l
# 20262

# Container
docker exec pcrawler-n8n wc -l /home/node/.n8n-files/zalo_oa_ids.txt
# 20262
```

### Test File (3 IDs)
```bash
# Host
cat scripts/examples/zalo_oa_ids.test.txt
# 4148211442051417284
# 3928650759765627680
# 651697441051575993

# Để test nhanh, update workflow:
{
  "filePath": "/home/node/.n8n-files/zalo_oa_ids.test.txt"
}
```

## 🐛 Troubleshooting

### Vẫn lỗi "Access not allowed"

**Check path:**
```bash
# Trong workflow node, phải là:
/home/node/.n8n-files/zalo_oa_ids.txt

# KHÔNG phải:
/data/zalo_oa_ids.txt
/home/node/zalo_oa_ids.txt
./zalo_oa_ids.txt
```

### File not found

**Verify mount:**
```bash
docker exec pcrawler-n8n ls -la /home/node/.n8n-files/
```

**Nếu empty:** Restart N8N
```bash
docker compose -f docker-compose.n8n.yml restart n8n
```

### Permission denied

**Check file permissions:**
```bash
ls -la scripts/examples/zalo_oa_ids.txt
# Should be readable: -rw-r--r--
```

**Fix permissions:**
```bash
chmod 644 scripts/examples/zalo_oa_ids.txt
```

## 📚 Related

- [Two-Phase Crawl Guide](./TWO-PHASE-CRAWL-GUIDE.md)
- [Load File IDs Guide](./LOAD-FILE-IDS-GUIDE.md)
- [N8N Workflow Import](./N8N-WORKFLOW-IMPORT.md)

---

**TL;DR:**
- Mount: `./scripts/examples:/home/node/.n8n-files:z`
- Path: `/home/node/.n8n-files/zalo_oa_ids.txt`
- Restart N8N → Import workflow → Execute ✅
