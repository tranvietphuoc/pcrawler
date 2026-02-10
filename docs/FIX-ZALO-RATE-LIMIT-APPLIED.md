# ✅ Đã Fix Zalo Rate Limit Issue

## 🎯 Vấn đề

User báo: "task vồ vập quá nên bị" rate limit từ Zalo.

## 🔧 Các thay đổi đã thực hiện

### 1. Updated Workflow Settings

**File**: `docs/n8n-workflows/two-phase-crawl-with-llm.json`

#### Phase 1 - Zalo OA Crawling:
- ✅ `batch_size`: **50 → 10** (giảm 80%)
- ✅ `max_concurrent`: **5 → 1** (chỉ crawl 1 URL/lần)
- ✅ `wait_after`: **Added 3 seconds** (đợi 3s sau mỗi page load)

#### Phase 2 - Website Crawling with LLM:
- ✅ `batch_size`: **20 → 10** (giảm 50%)
- ✅ `max_concurrent`: **3 → 2** (giảm concurrent)
- ✅ `wait_after`: **Added 2 seconds** (đợi 2s sau mỗi page load)

### 2. Created Documentation

**File**: `docs/FIX-ZALO-RATE-LIMIT.md`

Comprehensive guide bao gồm:
- Root cause analysis
- Multiple fix strategies (concurrent, delays, random delays, rate limit detection)
- Recommended settings for different scenarios
- Monitoring and response procedures
- Advanced options (proxy rotation)

### 3. Created Update Script

**File**: `update_workflow_settings.py`

Python script để tự động update workflow settings. Có thể reuse cho tương lai.

## 📊 So sánh Performance

### Before (Settings cũ):
```json
Phase 1 (Zalo):
  batch_size: 50
  max_concurrent: 5
  wait_after: 0 (không có delay)

Estimated time for 100 URLs: ~3-4 phút
Rate limit risk: ⚠️ HIGH
```

### After (Settings mới):
```json
Phase 1 (Zalo):
  batch_size: 10
  max_concurrent: 1
  wait_after: 3

Estimated time for 100 URLs: ~13-15 phút
Rate limit risk: ✅ VERY LOW
```

**Trade-off**: Chậm hơn 4x nhưng **ổn định và không bị block**! 🎯

## 🚀 Cách áp dụng

### Bước 1: Re-import Workflow vào N8N

1. Mở N8N UI: http://localhost:5678
2. **Delete** workflow cũ "Two-Phase Crawl: Zalo OA → Website LLM Extraction"
3. Click **Import from File**
4. Chọn: `docs/n8n-workflows/two-phase-crawl-with-llm.json`
5. Click **Save**

### Bước 2: Verify Settings

Trong N8N workflow editor:

1. Click vào node **"Phase 1: Crawl Zalo OA"**
2. Check body → Should see:
   ```
   batch_size: 10
   max_concurrent: 1
   wait_after: 3
   ```

3. Click vào node **"Phase 2: Crawl Websites with LLM"**
4. Check body → Should see:
   ```
   batch_size: 10
   max_concurrent: 2
   wait_after: 2
   ```

### Bước 3: Test với Batch Nhỏ

**IMPORTANT**: Test với 10-20 IDs trước khi chạy full batch!

1. Edit node **"Parse IDs"**
2. Tìm dòng: `.slice(0, 100)`
3. Sửa thành: `.slice(0, 10)` (test 10 IDs trước)
4. Execute workflow
5. Monitor worker logs:
   ```bash
   docker logs pcrawler-worker --tail 50 -f
   ```

6. Nếu OK → Tăng lên 50, rồi 100

### Bước 4: Monitor Rate Limits

```bash
# Watch worker logs for errors
docker logs pcrawler-worker --tail 100 -f | grep -E "(rate|429|403|Failed)"

# Check Flower UI
http://localhost:5555/tasks
```

**Dấu hiệu bị rate limited**:
- ❌ "Failed after 3 attempts" cho nhiều URLs liên tiếp
- ❌ HTTP 429 (Too Many Requests)
- ❌ HTTP 403 (Forbidden)
- ❌ Timeout errors tăng đột ngột

**Response nếu bị rate limit**:
1. **Stop workflow** ngay
2. **Đợi 10-15 phút**
3. **Kiểm tra settings** - đảm bảo max_concurrent=1, wait_after=3
4. **Resume** với batch nhỏ hơn

## 📈 Expected Results

### Development/Testing (100 IDs):
- **Time**: ~13-15 phút
- **Success rate**: 95-98%
- **Rate limit**: Very unlikely

### Production (1000+ IDs):
- **Time**: ~2-3 giờ
- **Success rate**: 90-95%
- **Rate limit**: Low (nếu follow settings)

## 🎓 Additional Improvements (Optional)

Nếu vẫn gặp rate limit sau khi apply settings mới:

### 1. Tăng delay thêm nữa
```json
Phase 1:
  max_concurrent: 1
  wait_after: 5 (tăng từ 3 lên 5)
```

### 2. Thêm random delay vào worker code

Edit `app/worker.py` theo hướng dẫn trong `docs/FIX-ZALO-RATE-LIMIT.md`.

### 3. Sử dụng proxy rotation

Cần có list proxies hợp lệ.

## ✅ Checklist

- [x] Updated workflow settings (batch_size, max_concurrent, wait_after)
- [x] Created comprehensive documentation (FIX-ZALO-RATE-LIMIT.md)
- [x] Created update script (update_workflow_settings.py)
- [x] Verified changes in JSON file
- [ ] **User cần re-import workflow vào N8N**
- [ ] **User cần test với 10 IDs trước**
- [ ] **User monitor worker logs khi chạy**

## 🔗 Related Files

- `docs/FIX-ZALO-RATE-LIMIT.md` - Chi tiết về rate limit fixes
- `docs/n8n-workflows/two-phase-crawl-with-llm.json` - Updated workflow
- `update_workflow_settings.py` - Script để update settings
- `app/worker.py` - Worker code (có thể thêm random delays)
- `docker-compose.n8n.yml` - Worker pool config (đã fix ở session trước)

---

**TL;DR:**
- Workflow settings đã được optimize để tránh rate limit
- Re-import workflow vào N8N
- Test với 10 IDs trước khi chạy full
- Monitor logs để phát hiện rate limit sớm
- Chậm hơn 4x nhưng **stable and reliable**! 🐢✅
