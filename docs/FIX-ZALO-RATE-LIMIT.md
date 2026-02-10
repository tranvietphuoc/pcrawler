# Fix Zalo Rate Limit Issues

## ❌ Vấn đề

Khi crawl nhiều URLs cùng lúc, Zalo phát hiện và block/rate limit vì:
- **Quá nhiều requests cùng lúc** từ cùng IP
- **Crawl quá nhanh** không giống người dùng thật
- **Không có delay** giữa các requests
- **Pattern giống bot** (User-Agent, headers, timing)

## ✅ Giải pháp

### 1. **Giảm Concurrent Requests** (Quan trọng nhất!)

Trong N8N workflow, giảm `max_concurrent` từ **5 xuống 1-2**:

**File: `docs/n8n-workflows/two-phase-crawl-with-llm.json`**

**Phase 1 - Zalo Crawl** (Node "HTTP Request - Phase 1"):
```json
{
  "name": "HTTP Request - Phase 1",
  "type": "n8n-nodes-base.httpRequest",
  "parameters": {
    "url": "http://api:8000/n8n/crawl/dynamic",
    "method": "POST",
    "body": {
      "table_name": "zalo_oa_companies",
      "schema_def": [...],
      "url_pattern": "https://oa.zalo.me/{id}",
      "ids": "={{ $json.ids }}",
      "selectors": {...},
      "batch_size": 10,           // ⚠️ Giảm từ 50 xuống 10
      "max_concurrent": 1,        // ⭐ QUAN TRỌNG: Chỉ crawl 1 URL/lần
      "wait_after": 3,            // ⭐ Đợi 3 giây sau mỗi page load
      "timeout": 90
    }
  }
}
```

**Phase 2 - Website Crawl** (có thể để max_concurrent = 2-3 vì không phải Zalo):
```json
{
  "max_concurrent": 2,
  "wait_after": 2,
  "timeout": 90
}
```

### 2. **Thêm Random Delay**

Thêm random delay giữa các requests để giống người dùng thật hơn.

**File: `app/worker.py` - Function `run_dynamic_batch_crawl_task`**

Trong async function `crawl_and_save`, thêm random delay:

```python
async def crawl_and_save(url, url_id, idx_in_batch):
    async with semaphore:
        # Random delay TRƯỚC khi crawl (1-3 giây)
        import random
        pre_delay = random.uniform(1.0, 3.0)
        await asyncio.sleep(pre_delay)

        overall_idx = batch_idx * batch_size + idx_in_batch + 1
        log(f"[{overall_idx}/{len(urls)}] Crawling: {url}")

        # ... existing crawl code ...
```

### 3. **Tăng Delay Giữa Batches**

Trong code hiện tại:
```python
# Small delay between batches
if batch_idx < len(batches) - 1:
    await asyncio.sleep(1)  # ❌ Quá ngắn
```

Nên tăng lên:
```python
# Delay between batches để tránh rate limit
if batch_idx < len(batches) - 1:
    batch_delay = random.uniform(3.0, 5.0)  # 3-5 giây
    log(f"Waiting {batch_delay:.1f}s before next batch...")
    await asyncio.sleep(batch_delay)
```

### 4. **Handle Rate Limit Response**

Khi gặp rate limit (429, 403), tăng delay và retry:

```python
for attempt in range(max_retries):
    try:
        # Crawl URL
        data = await crawl_url(...)
        # ... success ...

    except Exception as e:
        error_msg = str(e)

        # Check if rate limited
        is_rate_limited = (
            "429" in error_msg or
            "rate limit" in error_msg.lower() or
            "too many requests" in error_msg.lower()
        )

        if is_rate_limited:
            # Đợi lâu hơn khi bị rate limit
            wait_time = retry_delay * (3 ** attempt)  # 6s, 18s, 54s
            log(f"⚠️ Rate limited! Waiting {wait_time}s before retry...")
            await asyncio.sleep(wait_time)
        else:
            wait_time = retry_delay * (2 ** attempt)  # Normal backoff
            await asyncio.sleep(wait_time)
```

### 5. **Cấu hình trong Crawl4AI** (app/engine/crawl.py)

Thêm random User-Agent và headers để giống browser thật:

```python
# Browser config with anti-detection
browser_config = BrowserConfig(
    headless=True,
    verbose=False,
    user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    extra_headers={
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
        "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
        "Accept-Encoding": "gzip, deflate, br",
        "DNT": "1",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
    }
)

# Add random delays trong page interactions
crawl_config = CrawlerRunConfig(
    wait_until="networkidle",
    page_timeout=60000,
    delay_before_return_html=2000,  # Đợi 2s trước khi lấy HTML
)
```

## 🎯 Recommended Settings cho Zalo

### Development/Testing (100 IDs):
```json
{
  "batch_size": 10,
  "max_concurrent": 1,
  "wait_after": 3,
  "timeout": 90
}
```

**Thời gian**: ~100 URLs × (3s wait + 5s crawl) = ~13 phút

### Production (1000+ IDs):
```json
{
  "batch_size": 20,
  "max_concurrent": 2,
  "wait_after": 2,
  "timeout": 90
}
```

**Thời gian**: ~1000 URLs ÷ 2 concurrent × (2s wait + 5s crawl) = ~58 phút

### Aggressive (Risk of rate limit):
```json
{
  "batch_size": 50,
  "max_concurrent": 3,
  "wait_after": 1,
  "timeout": 60
}
```

⚠️ **Không recommend cho Zalo!** Dễ bị rate limit.

## 📊 So sánh

| Config | Speed | Rate Limit Risk | Recommended For |
|--------|-------|-----------------|-----------------|
| max_concurrent=1, wait=3s | Slow | Very Low ✅ | **Zalo OA** |
| max_concurrent=2, wait=2s | Medium | Low ✅ | **Zalo + Websites** |
| max_concurrent=5, wait=1s | Fast | Medium ⚠️ | Generic websites |
| max_concurrent=10, wait=0s | Very Fast | High ❌ | Never use for Zalo |

## 🛠️ Quick Fix - Update Workflow

**Bước 1**: Mở N8N workflow `two-phase-crawl-with-llm.json`

**Bước 2**: Tìm node "HTTP Request - Phase 1", sửa body:

```json
{
  "batch_size": 10,
  "max_concurrent": 1,
  "wait_after": 3
}
```

**Bước 3**: Save & Re-import vào N8N

**Bước 4**: Test với 10-20 IDs trước khi chạy full 100 IDs

## 🔍 Monitor Rate Limits

### Check worker logs:
```bash
docker logs pcrawler-worker --tail 100 -f | grep -E "(rate|429|403|Failed)"
```

### Dấu hiệu bị rate limited:
- ❌ HTTP 429 (Too Many Requests)
- ❌ HTTP 403 (Forbidden)
- ❌ Timeout errors tăng đột ngột
- ❌ "Failed after 3 attempts" cho nhiều URLs liên tiếp

### Response khi thấy rate limit:
1. **Stop workflow** ngay lập tức
2. **Đợi 5-10 phút** để Zalo "quên" IP của bạn
3. **Giảm max_concurrent** xuống 1
4. **Tăng wait_after** lên 4-5 giây
5. **Retry** với batch nhỏ hơn

## 🚀 Advanced: Proxy Rotation (Optional)

Nếu vẫn bị rate limit dù đã giảm speed, có thể dùng proxy rotation:

```python
# app/engine/crawl.py
proxies = [
    "http://proxy1.example.com:8080",
    "http://proxy2.example.com:8080",
    # ...
]

import random
proxy = random.choice(proxies)

browser_config = BrowserConfig(
    headless=True,
    proxy=proxy,
    # ...
)
```

**⚠️ Lưu ý**: Cần có danh sách proxies hợp lệ.

## 📝 Summary

**TL;DR - Settings cho Zalo OA crawling:**

```json
{
  "batch_size": 10,           // ⭐ Giảm từ 50
  "max_concurrent": 1,        // ⭐ Giảm từ 5
  "wait_after": 3,            // ⭐ Tăng từ 0
  "timeout": 90
}
```

**Trade-off**:
- ✅ **Pros**: Ít bị rate limit, crawl ổn định
- ⚠️ **Cons**: Chậm hơn (nhưng vẫn finish được task!)

**Motto**: "Slow and steady wins the race" 🐢✅
