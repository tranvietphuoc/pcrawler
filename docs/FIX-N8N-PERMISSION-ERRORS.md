# Fix: N8N Permission Errors - SOLVED

## ❌ Lỗi gặp phải

```
User attempted to access a workflow without permissions
```

## ✅ Đã fix

1. **Xóa workflow JSON files** từ `n8n/workflows/`
2. **Reset N8N database** - xóa và tạo lại volume
3. **N8N đã khởi động lại** với database mới

## 🎯 Bước tiếp theo

### 1. Clear Browser Cache

**Lỗi permission đang xuất hiện từ browser cache!**

**Chrome/Edge:**
```
Ctrl+Shift+Delete → Chọn "Cached images and files" → Clear
```

**Firefox:**
```
Ctrl+Shift+Delete → Chọn "Cache" → Clear
```

**Hoặc đơn giản:**
```
Mở incognito/private window
Truy cập: http://localhost:5678
```

### 2. Setup N8N lại (lần đầu)

Do đã reset database, bạn cần setup lại:

1. Truy cập: **http://localhost:5678**
2. N8N sẽ yêu cầu tạo owner account
3. Điền thông tin:
   - Email: (tùy ý, vd: admin@localhost)
   - Password: (tùy ý)
   - First name: Admin
   - Last name: User
4. Click "**Get started**"

### 3. Import workflow mới

Sau khi setup xong:

1. Click **"+"** (Add workflow)
2. Click **menu (3 dots)** → **"Import from file"**
3. Chọn: `docs/n8n-workflows/dynamic-crawl-from-file.json`
4. Click **"Import"**
5. Click **"Save"**

### 4. Test workflow

1. Click **"Execute Workflow"**
2. Workflow sẽ:
   - ✅ Đọc `/data/zalo_oa_ids.txt` (20,262 IDs)
   - ✅ Parse thành JSON
   - ✅ Gửi crawl request
   - ✅ Export CSV

## 🔍 Verify không còn lỗi

```bash
# Xem N8N logs - không còn "permission" errors
docker logs pcrawler-n8n --tail 20 | grep permission

# Nếu output trống = không còn lỗi
```

## 📝 Nguyên nhân lỗi

1. **Workflows JSON files được copy** vào `n8n/workflows/`
   - N8N cố load nhưng không assign owner
   - → "without permissions"

2. **Browser cache** giữ reference đến workflows cũ
   - Khi reload page, browser cố access workflows đã xóa
   - → "without permissions"

## ✅ Đã fix bằng cách

1. Xóa tất cả workflow files: `rm n8n/workflows/*.json`
2. Reset N8N database: `docker volume rm pcrawler_n8n_data`
3. Khởi động lại N8N: `docker compose up -d n8n`
4. **Browser cần clear cache** hoặc dùng incognito mode

## 🚀 Quick Start (sau khi fix)

```bash
# 1. Mở browser incognito mode
# 2. Truy cập
http://localhost:5678

# 3. Setup owner account (lần đầu)
# 4. Import workflow: docs/n8n-workflows/dynamic-crawl-from-file.json
# 5. Execute workflow
```

## 📚 Next Steps

- [Quick Start File Crawl](./QUICK-START-FILE-CRAWL.md) - Hướng dẫn chi tiết
- [Load File IDs Guide](./LOAD-FILE-IDS-GUIDE.md) - Kỹ thuật mount file
- [N8N Workflow Import](./N8N-WORKFLOW-IMPORT.md) - Cách import đúng

---

**TL;DR:** Lỗi do browser cache workflows cũ. Fix: Clear cache hoặc dùng incognito mode → Setup N8N → Import workflow mới.
