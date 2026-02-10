# Nguyên nhân gốc rễ lỗi "User attempted to access a workflow without permissions"

## 🎯 Tóm tắt nguyên nhân

**Lỗi do volume mount sai cách**: `./n8n/workflows:/home/node/.n8n/workflows:z`

## 📊 Cơ chế N8N lưu workflows

```
N8N lưu workflows ở 2 nơi:
┌─────────────────────────────────────────┐
│ 1. DATABASE (SQLite)                    │
│    /home/node/.n8n/database.sqlite      │
│    ├─ Workflows table                   │
│    │  ├─ id (PK)                        │
│    │  ├─ name                           │
│    │  ├─ active                         │
│    │  ├─ nodes (JSON)                   │
│    │  └─ createdBy (user_id) ← QUAN TRỌNG│
│    └─ Users table                       │
│       └─ id (user_id)                   │
└─────────────────────────────────────────┘

┌─────────────────────────────────────────┐
│ 2. FILES (Optional - cho import/export) │
│    /home/node/.n8n/workflows/           │
│    ├─ workflow1.json                    │
│    └─ workflow2.json                    │
└─────────────────────────────────────────┘
```

## ❌ Vấn đề trong docker-compose.yml

```yaml
n8n:
  volumes:
    - n8n_data:/home/node/.n8n  # Volume cho database
    - ./n8n/workflows:/home/node/.n8n/workflows:z  # ← VẤN ĐỀ Ở ĐÂY!
```

**Conflict:**
- `n8n_data` volume mount `/home/node/.n8n` (bao gồm cả `/workflows` subdirectory)
- Nhưng sau đó `./n8n/workflows` **OVERRIDE** `/home/node/.n8n/workflows`
- → `/workflows` directory bị mount 2 lần, gây conflict!

## 🔄 Quá trình gây lỗi (step-by-step)

### Bước 1: Commit "use n8n" - Tạo workflow files
```bash
git log --oneline | grep "use n8n"
# 9ccf2f9 use n8n
```

Trong commit này, bạn đã tạo các workflow JSON files:
```
n8n/workflows/
├─ 01-simple-crawl.json
├─ 02-batch-crawl-export.json
├─ zalo-oa-batch.json
└─ zalo-oa-full-api.json
```

### Bước 2: N8N khởi động lần đầu

```
N8N Container khởi động
↓
Scan /home/node/.n8n/workflows/ directory
↓
Tìm thấy 4 files JSON
↓
Cố gắng load vào database
↓
❌ VẤN ĐỀ: Files này không có user_id/createdBy
   (vì được copy thẳng vào, không qua N8N API)
↓
N8N tạo workflow records trong database
NHƯNG không set createdBy field (hoặc set NULL)
```

### Bước 3: User truy cập N8N UI

```
Browser request: GET /api/v1/workflows
↓
N8N API check permission:
  SELECT * FROM workflows WHERE createdBy = current_user_id
↓
Found workflows but createdBy = NULL hoặc != current_user_id
↓
❌ LỖII: "User attempted to access a workflow without permissions"
```

### Bước 4: Browser cache làm tồi tệ hơn

```
Browser đã cache danh sách workflows
↓
Khi reload, browser cố fetch workflows từ cache
↓
Gửi requests: GET /api/v1/workflows/1
                GET /api/v1/workflows/2
                GET /api/v1/workflows/3
                GET /api/v1/workflows/4
↓
❌ N8N reject tất cả → 4 dòng lỗi permission
```

## 🔍 Tại sao xóa files vẫn còn lỗi?

### Lần 1: Chỉ xóa files
```bash
rm n8n/workflows/*.json
docker compose restart n8n
```

**Kết quả:**
- ✅ Files đã xóa từ host
- ❌ Database vẫn còn workflow records
- ❌ Browser cache vẫn còn references
- → Vẫn lỗi!

### Lần 2: Reset database
```bash
docker volume rm pcrawler_n8n_data
docker compose up -d n8n
```

**Kết quả:**
- ✅ Database đã xóa sạch
- ✅ Files đã không còn
- ❌ Browser cache VẪN CÒN references
- → Vẫn lỗi (nhưng ít hơn)!

### Lần 3: Clear browser cache
```
Ctrl+Shift+Delete → Clear cache
hoặc Incognito mode
```

**Kết quả:**
- ✅ Tất cả đã sạch
- → Không còn lỗi!

## 📋 So sánh: Cách sai vs Cách đúng

### ❌ Cách SAI (gây lỗi)

```bash
# Tạo workflow files trực tiếp
cat > n8n/workflows/my-workflow.json <<EOF
{
  "name": "My Workflow",
  "nodes": [...]
}
EOF

# Mount directory
volumes:
  - ./n8n/workflows:/home/node/.n8n/workflows:z

# Kết quả:
# → N8N load files nhưng không biết owner
# → Permission error!
```

### ✅ Cách ĐÚNG

**Option 1: Import qua UI**
```
1. Truy cập http://localhost:5678
2. Click "+" → "Import from file"
3. Chọn workflow JSON file
4. N8N sẽ:
   - Parse JSON
   - Set createdBy = current_user_id
   - Lưu vào database
   - ✅ Không lỗi permission!
```

**Option 2: Import qua API**
```bash
curl -X POST http://localhost:5678/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d @workflow.json

# N8N sẽ:
# - Validate user authentication
# - Set createdBy = authenticated user
# - Lưu vào database
# ✅ Không lỗi permission!
```

## 🛠️ Fix đúng cách

### Bước 1: Xóa volume mount workflows (QUAN TRỌNG!)

```yaml
# docker-compose.yml
n8n:
  volumes:
    - n8n_data:/home/node/.n8n  # Chỉ cần cái này
    # - ./n8n/workflows:/home/node/.n8n/workflows:z  # ← XÓA DÒNG NÀY!
    - ./scripts/examples:/data:z  # Mount data files (OK)
```

### Bước 2: Xóa thư mục workflows trên host

```bash
# Không cần thiết nữa
rm -rf n8n/workflows/
```

### Bước 3: Dùng docs/n8n-workflows/ để lưu templates

```bash
# Đây là nơi đúng để lưu workflow templates
docs/n8n-workflows/
├─ dynamic-crawl-from-file.json
├─ dynamic-crawl-simple.json
└─ dynamic-crawl-zalo-oa.json

# Import vào N8N qua UI, KHÔNG copy vào n8n/workflows/
```

## 📝 Best Practices

### ✅ ĐÚNG: Workflow Templates
```
Lưu workflow templates:
  docs/n8n-workflows/*.json

Import vào N8N:
  UI: Import from file
  API: POST /api/v1/workflows
  Script: scripts/import_n8n_workflows.py

N8N lưu vào:
  Database: /home/node/.n8n/database.sqlite
  (KHÔNG cần files!)
```

### ❌ SAI: Copy files vào workflows/
```
# ĐỪNG LÀM THẾ NÀY!
cp workflow.json n8n/workflows/
docker compose restart n8n

# → Lỗi permission!
```

## 🎯 Tóm tắt nguyên nhân

1. **Volume mount conflict**:
   - `n8n_data:/home/node/.n8n`
   - `./n8n/workflows:/home/node/.n8n/workflows`
   - → Override lẫn nhau!

2. **Files copied trực tiếp không có owner**:
   - Workflows từ files → createdBy = NULL
   - User access → permission denied

3. **Browser cache giữ references**:
   - Đã xóa database nhưng browser vẫn cố fetch
   - → Vẫn lỗi cho đến khi clear cache

4. **Root cause**:
   - Không nên mount `./n8n/workflows`
   - Workflows phải import qua N8N UI/API
   - N8N tự quản lý workflows trong database

## ✅ Giải pháp lâu dài

**Xóa volume mount workflows khỏi docker-compose.yml:**

```yaml
n8n:
  volumes:
    - n8n_data:/home/node/.n8n
    - ./scripts/examples:/data:z  # Chỉ mount data files
    # KHÔNG mount ./n8n/workflows !
```

**Workflow templates → Import qua UI:**
- Lưu templates: `docs/n8n-workflows/*.json`
- Import qua UI khi cần
- N8N quản lý ownership tự động
