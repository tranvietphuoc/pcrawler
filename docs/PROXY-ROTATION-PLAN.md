# 📋 PLAN: Proxy Rotation để tránh Rate Limit

## 🔍 Current State Analysis

### ✅ Code đã có sẵn hỗ trợ proxy:

1. **BrowserService** (`app/engine/browser_service.py:57-90`):
   - Method `create_context(proxy)` nhận proxy config
   - Format: `{"server": "http://...", "username": "...", "password": "..."}`
   - Playwright native proxy support

2. **fetch_page** (`app/engine/crawl.py:37-126`):
   - Parameter `proxy: Optional[Dict[str, str]]`
   - Pass proxy vào browser context

3. **crawl_url** (`app/engine/crawl.py:271-327`):
   - Nhận proxy từ `config.get("proxy")`
   - Pass down to `fetch_page()`

### ❌ Còn thiếu:

1. **API không nhận proxy từ request**:
   - `DynamicCrawlRequest` (app/api/routers/n8n.py) không có field `proxy`
   - Không pass proxy vào `crawl_config`

2. **Worker không có proxy rotation logic**:
   - Không có proxy pool management
   - Không có rotation strategy
   - Không có proxy health check

3. **Không có proxy failure handling**:
   - Proxy chết → retry với proxy khác?
   - Proxy bị block → remove khỏi pool?
   - Fallback to direct connection?

## 🎯 Use Cases

### Use Case 1: Single Proxy (Simple)
**Scenario**: Bạn có 1 proxy muốn dùng cho tất cả requests

**Ví dụ**:
- Proxy từ provider: `http://proxy.example.com:8080`
- Username/password authentication

**Use for**:
- Testing proxy setup
- Small-scale crawling với 1 proxy tốt

### Use Case 2: Proxy Pool with Round-Robin (Medium)
**Scenario**: Bạn có list 5-10 proxies, muốn rotate để phân tán requests

**Ví dụ**:
- 5 proxies từ provider
- Mỗi proxy crawl 20 URLs rồi switch

**Use for**:
- Medium-scale crawling (100-1000 URLs)
- Tránh rate limit bằng IP rotation

### Use Case 3: Smart Proxy Rotation with Health Check (Advanced)
**Scenario**: Bạn có nhiều proxies, một số có thể chết/slow/blocked

**Features**:
- Health check trước khi dùng
- Remove dead proxies khỏi pool
- Retry với proxy khác nếu fail
- Fallback to direct connection

**Use for**:
- Large-scale production crawling (1000+ URLs)
- Resilient crawling với proxy unreliable

### Use Case 4: Per-Domain Proxy Strategy (Expert)
**Scenario**: Dùng proxy khác nhau cho domains khác nhau

**Ví dụ**:
- Zalo OA: Dùng Vietnam proxies only
- Websites: Dùng any proxy hoặc direct

**Use for**:
- Geo-restricted crawling
- Optimize cost (chỉ dùng proxy khi cần)

## 📐 Proposed Architecture

### Level 1: Simple Single Proxy Support

**Thay đổi**:
1. Add `proxy` field vào `DynamicCrawlRequest`
2. Pass proxy vào `crawl_config`
3. Worker sử dụng proxy từ config

**Effort**: 🟢 LOW (1-2 hours)
**Risk**: 🟢 LOW
**Best for**: Use Case 1

---

### Level 2: Proxy Pool with Round-Robin

**Thay đổi**:
1. Add `proxy_list` field vào `DynamicCrawlRequest`
2. Worker rotate proxies theo index (batch_idx % len(proxy_list))
3. Mỗi batch dùng proxy khác nhau

**Effort**: 🟡 MEDIUM (3-4 hours)
**Risk**: 🟡 MEDIUM (need testing)
**Best for**: Use Case 2

---

### Level 3: Smart Proxy Rotation with Health Check

**Components**:

#### A. Proxy Pool Manager (`app/engine/proxy_pool.py` - NEW)
```python
class ProxyPool:
    - load_proxies(proxy_list)
    - get_next_proxy() -> proxy
    - mark_proxy_failed(proxy)
    - mark_proxy_success(proxy)
    - health_check_all() -> healthy_proxies
    - get_stats() -> {total, healthy, dead}
```

**Features**:
- Rotate proxies round-robin
- Track success/failure rate per proxy
- Remove dead proxies (>80% failure rate)
- Health check endpoint (ping proxy)

#### B. Retry Logic with Proxy Rotation
```python
# In worker.py
for attempt in range(max_retries):
    try:
        proxy = proxy_pool.get_next_proxy()
        crawl_config["proxy"] = proxy
        data = await crawl_url(url, config=crawl_config)

        proxy_pool.mark_proxy_success(proxy)
        break  # Success

    except Exception as e:
        if is_proxy_error(e):
            proxy_pool.mark_proxy_failed(proxy)
            # Retry với proxy khác
        else:
            # Non-proxy error, throw
            raise
```

#### C. Fallback Strategy
- Nếu tất cả proxies fail → fallback to direct connection
- Hoặc pause & wait 5 minutes → retry

**Effort**: 🔴 HIGH (1-2 days)
**Risk**: 🔴 HIGH (complex logic, nhiều edge cases)
**Best for**: Use Case 3

---

### Level 4: Per-Domain Proxy Strategy

**Components**:
- Proxy routing rules: `{"zalo.me": vietnam_proxies, "default": any_proxies}`
- Domain detection từ URL
- Smart routing logic

**Effort**: 🔴 VERY HIGH (2-3 days)
**Risk**: 🔴 HIGH
**Best for**: Use Case 4 (advanced users)

## 🚀 Recommended Implementation Plan

### 🎯 Recommendation: Start with **Level 2** (Proxy Pool Round-Robin)

**Why**:
- ✅ Simple enough to implement quickly (3-4 hours)
- ✅ Covers 80% of use cases (Zalo rate limiting)
- ✅ Low risk, easy to test
- ✅ Can upgrade to Level 3 later if needed

**Implementation Steps**:

### Step 1: Update API Request Model (30 mins)

**File**: `app/api/routers/n8n.py`

```python
class DynamicCrawlRequest(BaseModel):
    # ... existing fields ...

    # Optional proxy configuration
    proxy: Optional[Dict[str, str]] = None  # Single proxy
    proxy_list: Optional[List[Dict[str, str]]] = None  # Multiple proxies for rotation
```

**Changes**:
- Add `proxy` field (dict với server/username/password)
- Add `proxy_list` field (list of proxy dicts)
- Validate: Chỉ được có 1 trong 2 (proxy hoặc proxy_list)

---

### Step 2: Pass Proxy to crawl_config (15 mins)

**File**: `app/api/routers/n8n.py` (trong function `start_dynamic_crawl`)

```python
# Build crawl config
crawl_config = {
    "table_name": request.table_name,
    "strategy": "auto",
    "selectors": request.selectors or {},
    # ... existing fields ...
}

# Add proxy config if provided
if request.proxy:
    crawl_config["proxy"] = request.proxy
elif request.proxy_list:
    crawl_config["proxy_list"] = request.proxy_list
```

---

### Step 3: Implement Proxy Rotation in Worker (2 hours)

**File**: `app/worker.py` (trong `run_dynamic_batch_crawl_task`)

```python
async def _run():
    # ... existing code ...

    # Setup proxy rotation
    proxy_list = crawl_config.get("proxy_list")
    single_proxy = crawl_config.get("proxy")

    if proxy_list:
        log(f"Using {len(proxy_list)} proxies for rotation")
    elif single_proxy:
        log(f"Using single proxy: {single_proxy.get('server')}")
    else:
        log("Using direct connection (no proxy)")

    # Process batches
    for batch_idx, (batch_urls, batch_ids) in enumerate(batches):
        # Select proxy for this batch
        current_proxy = None
        if proxy_list:
            proxy_idx = batch_idx % len(proxy_list)
            current_proxy = proxy_list[proxy_idx]
            log(f"Batch {batch_idx+1} using proxy #{proxy_idx+1}: {current_proxy.get('server')}")
        elif single_proxy:
            current_proxy = single_proxy

        # Add proxy to config for this batch
        batch_config = crawl_config.copy()
        if current_proxy:
            batch_config["proxy"] = current_proxy

        async def crawl_and_save(url, url_id, idx_in_batch):
            # ... existing retry logic ...

            # Pass batch_config (with proxy) instead of crawl_config
            data = await crawl_url(
                url=url,
                config=batch_config,  # <-- Uses proxy
                execution_id=f"{exec_id}_{overall_idx}"
            )

            # ... rest of code ...
```

**Key Points**:
- Mỗi batch dùng 1 proxy cố định
- Round-robin: `proxy_idx = batch_idx % len(proxy_list)`
- Batch 0 → Proxy 0, Batch 1 → Proxy 1, ..., Batch 5 → Proxy 0 (wrap around)

---

### Step 4: Update N8N Workflow (30 mins)

**File**: `docs/n8n-workflows/two-phase-crawl-with-llm.json`

**Option A: Single Proxy**
```json
{
  "table_name": "zalo_oa_companies",
  "proxy": {
    "server": "http://proxy.example.com:8080",
    "username": "user",
    "password": "pass"
  },
  ...
}
```

**Option B: Proxy List (Rotation)**
```json
{
  "table_name": "zalo_oa_companies",
  "proxy_list": [
    {
      "server": "http://proxy1.example.com:8080",
      "username": "user1",
      "password": "pass1"
    },
    {
      "server": "http://proxy2.example.com:8080",
      "username": "user2",
      "password": "pass2"
    },
    {
      "server": "http://proxy3.example.com:8080"
    }
  ],
  ...
}
```

---

### Step 5: Testing Plan (1 hour)

#### Test 1: No Proxy (Baseline)
```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_no_proxy",
    "schema_def": [...],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["test123"],
    "batch_size": 1,
    "max_concurrent": 1
  }'
```

**Expected**: Direct connection, crawl works

---

#### Test 2: Single Proxy
```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_single_proxy",
    "proxy": {
      "server": "http://your-proxy.com:8080",
      "username": "user",
      "password": "pass"
    },
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["test123"],
    ...
  }'
```

**Expected**:
- Worker logs: "Using single proxy: http://your-proxy.com:8080"
- Browser uses proxy
- Crawl succeeds

---

#### Test 3: Proxy List (3 proxies, 6 batches)
```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_proxy_rotation",
    "proxy_list": [
      {"server": "http://proxy1.com:8080"},
      {"server": "http://proxy2.com:8080"},
      {"server": "http://proxy3.com:8080"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"],
    "batch_size": 2,  # 6 batches total
    ...
  }'
```

**Expected rotation**:
- Batch 0 (URLs 1-2): Proxy #1
- Batch 1 (URLs 3-4): Proxy #2
- Batch 2 (URLs 5-6): Proxy #3
- Batch 3 (URLs 7-8): Proxy #1 (wrap around)
- Batch 4 (URLs 9-10): Proxy #2
- Batch 5 (URLs 11-12): Proxy #3

**Verify**: Check worker logs for proxy rotation messages

---

#### Test 4: Bad Proxy (Failure Handling)
```bash
# Use intentionally wrong proxy to test error handling
{
  "proxy": {
    "server": "http://invalid-proxy.com:9999"
  },
  ...
}
```

**Expected**:
- Worker logs error: "Failed to fetch ... proxy error"
- Retry logic kicks in (3 attempts)
- Eventually fails with clear error message

---

## 📊 Proxy Sources & Recommendations

### Free Proxies (Testing Only)
- ⚠️ **Không recommend cho production**
- Unreliable, slow, often blocked
- Sources:
  - https://www.proxy-list.download/
  - https://free-proxy-list.net/

### Paid Proxy Services (Recommended)

#### 1. **Bright Data** (Former Luminati)
- ✅ Best quality, residential IPs
- ✅ Vietnam proxies available
- 💰 Expensive ($500+/month)
- Use for: Large-scale production

#### 2. **Oxylabs**
- ✅ Good quality, datacenter + residential
- ✅ Vietnam support
- 💰 Mid-range ($300+/month)
- Use for: Medium-scale production

#### 3. **Smartproxy**
- ✅ Budget-friendly residential
- ✅ Vietnam IPs available
- 💰 Affordable ($75+/month)
- Use for: Small-scale production

#### 4. **ProxyMesh**
- ✅ Simple, datacenter proxies
- ⚠️ Limited Vietnam support
- 💰 Cheap ($10+/month)
- Use for: Testing & development

### Vietnam-Specific Proxies (For Zalo)
**Why Vietnam proxies**:
- Zalo có thể block foreign IPs
- Vietnam IPs ít suspicious hơn
- Faster latency

**Providers with Vietnam IPs**:
- Bright Data ✅
- Oxylabs ✅
- Smartproxy ✅
- Local Vietnam providers (search "Vietnam proxy")

## 🎓 Proxy Format Reference

### Format 1: HTTP Proxy (No Auth)
```json
{
  "server": "http://proxy.example.com:8080"
}
```

### Format 2: HTTP Proxy (With Auth)
```json
{
  "server": "http://proxy.example.com:8080",
  "username": "user123",
  "password": "pass456"
}
```

### Format 3: HTTPS Proxy
```json
{
  "server": "https://proxy.example.com:8443",
  "username": "user",
  "password": "pass"
}
```

### Format 4: SOCKS5 Proxy
```json
{
  "server": "socks5://proxy.example.com:1080",
  "username": "user",
  "password": "pass"
}
```

**Note**: Playwright hỗ trợ HTTP, HTTPS, SOCKS5 proxies.

## 📝 Implementation Checklist (Level 2)

### API Changes
- [ ] Add `proxy` field to `DynamicCrawlRequest`
- [ ] Add `proxy_list` field to `DynamicCrawlRequest`
- [ ] Validate: chỉ 1 trong 2 (proxy hoặc proxy_list)
- [ ] Pass proxy/proxy_list vào `crawl_config`

### Worker Changes
- [ ] Detect proxy config (single vs list)
- [ ] Implement round-robin rotation logic
- [ ] Log which proxy is being used
- [ ] Pass proxy to `crawl_url()` correctly

### N8N Workflow
- [ ] Update workflow JSON với proxy example (commented out)
- [ ] Document proxy format trong workflow
- [ ] Provide examples for single & list

### Testing
- [ ] Test no proxy (baseline)
- [ ] Test single proxy
- [ ] Test proxy list rotation (verify rotation logic)
- [ ] Test bad proxy (verify error handling)

### Documentation
- [ ] Update API docs với proxy fields
- [ ] Create guide: "How to use proxies"
- [ ] List recommended proxy providers
- [ ] Troubleshooting guide

## 🔮 Future Enhancements (Level 3)

### If Level 2 works well, consider adding:

1. **Proxy Health Check**:
   - Periodic ping to check proxy alive
   - Remove dead proxies from pool

2. **Smart Retry Logic**:
   - If proxy fails → try different proxy
   - Track failure rate per proxy

3. **Proxy Performance Metrics**:
   - Success rate per proxy
   - Average latency per proxy
   - Export to Prometheus/Grafana

4. **Dynamic Proxy Pool**:
   - Load proxies from external API
   - Auto-refresh proxy list

5. **Geo-Routing**:
   - Different proxies for different domains
   - Vietnam proxies for Zalo, any for websites

## 💡 Best Practices

### For Zalo Crawling with Proxies:

1. **Use Vietnam Residential Proxies**:
   - More natural traffic
   - Less likely to be blocked

2. **Combine with Rate Limiting**:
   - Proxies ≠ unlimited speed
   - Still use `max_concurrent=1`, `wait_after=3`

3. **Monitor Proxy Health**:
   - Check success rate
   - Replace bad proxies quickly

4. **Rotate Proxies Frequently**:
   - Don't use same proxy for >50 requests
   - Switch every batch

5. **Have Backup Proxies**:
   - Always have 2x proxies needed
   - If 1 fails, have fallback

## 🚨 Common Issues & Solutions

### Issue 1: All Proxies Blocked
**Symptom**: All proxies fail with 403/429
**Solution**:
- Wait 10-15 minutes
- Use fresher proxies
- Reduce crawl speed further

### Issue 2: Proxy Authentication Failed
**Symptom**: 407 Proxy Authentication Required
**Solution**:
- Check username/password correct
- Check proxy format (HTTP vs SOCKS5)

### Issue 3: Slow Crawling with Proxies
**Symptom**: Crawl speed 10x slower with proxies
**Solution**:
- Use datacenter proxies (faster than residential)
- Check proxy latency
- Reduce timeout if needed

### Issue 4: Proxy Dies Mid-Crawl
**Symptom**: Some batches fail, others succeed
**Solution**:
- Implement retry with different proxy (Level 3)
- Have backup proxies
- Monitor proxy health before crawl

---

## 🎯 Final Recommendation

**For your Zalo crawling use case**:

1. **Implement Level 2** (Proxy Pool Round-Robin) - **3-4 hours**
2. **Buy 3-5 Vietnam proxies** from Smartproxy/Oxylabs (~$75-150/month)
3. **Test with 10 IDs** first to verify proxies work
4. **Scale up to 100 IDs** with rotation
5. **Monitor success rate**
6. **If needed, upgrade to Level 3** for auto-retry & health check

**Expected results**:
- ✅ Rate limit risk: HIGH → LOW
- ✅ Crawl success rate: 60-70% → 90-95%
- ✅ IP diversity: 1 IP → 3-5 IPs rotating
- ⏱️ Time investment: 3-4 hours coding + 1 hour testing
- 💰 Cost: $75-150/month for proxies

---

**Ready to start coding? Let me know and I'll implement Level 2! 🚀**
