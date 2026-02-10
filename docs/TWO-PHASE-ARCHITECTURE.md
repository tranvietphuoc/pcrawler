# Two-Phase Crawl Workflow Architecture

## 🎯 Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    TWO-PHASE CRAWL WORKFLOW                     │
│                                                                 │
│  Phase 1: Zalo OA Basic Info  →  Phase 2: Website Deep Dive   │
└─────────────────────────────────────────────────────────────────┘
```

## 📊 Detailed Flow

```
┌──────────────┐
│Manual Trigger│
└──────┬───────┘
       │
       ▼
┌──────────────────┐
│ Read File        │
│ /data/           │
│ zalo_oa_ids.txt  │
└──────┬───────────┘
       │
       ▼
┌──────────────────┐
│ Parse IDs        │
│ • Split by \n    │
│ • Filter empty   │
│ • Limit 100      │
└──────┬───────────┘
       │
       ▼
╔══════════════════════════════════════════════════════╗
║           PHASE 1: CRAWL ZALO OA PAGES               ║
╚══════════════════════════════════════════════════════╝
       │
       ▼
┌──────────────────────────────────────────────────────┐
│ POST /n8n/crawl/dynamic                              │
├──────────────────────────────────────────────────────┤
│ Table: zalo_oa_companies                             │
│ Fields:                                              │
│   • company_name                                     │
│   • phone                                            │
│   • website                                          │
│   • address                                          │
│   • description                                      │
│                                                      │
│ Config:                                              │
│   • Selectors: CSS (fast)                           │
│   • Extract phones: true                            │
│   • Use LLM: false                                  │
│   • Batch: 50 URLs                                  │
│   • Concurrent: 5                                   │
│   • Timeout: 90s                                    │
└──────┬───────────────────────────────────────────────┘
       │
       ▼
┌──────────────────┐
│ Wait 10s         │
└──────┬───────────┘
       │
       ▼
┌──────────────────────┐        ┌──────────────────┐
│ GET /n8n/status/     │───NO──▶│ Wait 30s         │
│ {execution_id}       │        └──────┬───────────┘
└──────┬───────────────┘               │
       │ YES                            │
       │ (completed)                    │
       │◀───────────────────────────────┘
       ▼
┌──────────────────────────────────────────────────────┐
│ GET /tables/zalo_oa_companies/data                   │
│                                                      │
│ Returns:                                             │
│ {                                                    │
│   data: [                                            │
│     {                                                │
│       company_name: "TRẺ TRÂU",                     │
│       phone: "0932913326",                          │
│       website: "https://tretrau.com",               │
│       address: "123 ABC St",                        │
│       ...                                            │
│     },                                               │
│     ...                                              │
│   ]                                                  │
│ }                                                    │
└──────┬───────────────────────────────────────────────┘
       │
       ▼
┌──────────────────────────────────────────────────────┐
│ Extract Websites (Function Node)                    │
├──────────────────────────────────────────────────────┤
│ Filter logic:                                        │
│   • website exists                                   │
│   • website.startsWith('http')                      │
│   • NOT zalo.me                                     │
│   • NOT facebook.com                                │
│                                                      │
│ Output:                                              │
│ {                                                    │
│   websites: [                                        │
│     {                                                │
│       id: "...",                                     │
│       company_name: "TRẺ TRÂU",                     │
│       website: "https://tretrau.com",               │
│       zalo_phone: "0932913326",                     │
│       zalo_address: "123 ABC St"                    │
│     },                                               │
│     ...                                              │
│   ],                                                 │
│   total_websites: 42                                │
│ }                                                    │
└──────┬───────────────────────────────────────────────┘
       │
       ▼
╔══════════════════════════════════════════════════════╗
║      PHASE 2: CRAWL WEBSITES WITH LLM EXTRACTION     ║
╚══════════════════════════════════════════════════════╝
       │
       ▼
┌──────────────────────────────────────────────────────┐
│ POST /n8n/crawl/dynamic                              │
├──────────────────────────────────────────────────────┤
│ Table: zalo_oa_companies_website                     │
│ Fields:                                              │
│   • company_name                                     │
│   • website                                          │
│   • email         ← LLM extract from contact/footer │
│   • phone         ← LLM extract                     │
│   • address       ← LLM extract                     │
│   • description   ← LLM extract                     │
│   • zalo_phone    (from Phase 1)                    │
│   • zalo_address  (from Phase 1)                    │
│                                                      │
│ Config:                                              │
│   • url_pattern: "{id}" (IDs = full URLs)           │
│   • ids: [websites]                                 │
│   • Extract emails: true                            │
│   • Extract phones: true                            │
│   • Use LLM: TRUE 🤖                                │
│   • Batch: 20 URLs                                  │
│   • Concurrent: 3 (slower vì LLM)                   │
│   • Timeout: 120s                                   │
│                                                      │
│ LLM Server:                                          │
│   • URL: http://192.168.1.101:4321/v1               │
│   • Model: meta-llama-3.1-8b-instruct               │
│   • Prompt: Vietnamese extraction                   │
└──────┬───────────────────────────────────────────────┘
       │
       ▼
┌──────────────────┐
│ Wait 15s         │
└──────┬───────────┘
       │
       ▼
┌──────────────────────┐        ┌──────────────────┐
│ GET /n8n/status/     │───NO──▶│ Wait 30s         │
│ {execution_id}       │        └──────┬───────────┘
└──────┬───────────────┘               │
       │ YES                            │
       │ (completed)                    │
       │◀───────────────────────────────┘
       ▼
┌──────────────────────────────────────────────────────┐
│ GET /tables/zalo_oa_companies_website/data           │
│                                                      │
│ Returns:                                             │
│ {                                                    │
│   data: [                                            │
│     {                                                │
│       company_name: "TRẺ TRÂU",                     │
│       website: "https://tretrau.com",               │
│       email: "contact@tretrau.com",  ← LLM extracted│
│       phone: "028-1234-5678",        ← LLM extracted│
│       address: "456 Main St",        ← LLM extracted│
│       zalo_phone: "0932913326",      ← From Phase 1 │
│       ...                                            │
│     },                                               │
│     ...                                              │
│   ]                                                  │
│ }                                                    │
└──────┬───────────────────────────────────────────────┘
       │
       ▼
┌──────────────────┐    ┌──────────────────────┐
│ Count Zalo OA    │───▶│ Count Website Data   │
│ Records          │    │ Records              │
└──────────────────┘    └──────┬───────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────┐
│              EXPORT RESULTS                         │
├─────────────────────────────────────────────────────┤
│                                                     │
│  ┌─────────────────────┐  ┌────────────────────┐  │
│  │ Export Zalo OA CSV  │  │ Export Website CSV │  │
│  ├─────────────────────┤  ├────────────────────┤  │
│  │ • company_name      │  │ • company_name     │  │
│  │ • phone             │  │ • email (LLM)      │  │
│  │ • website           │  │ • phone (LLM)      │  │
│  │ • address           │  │ • address (LLM)    │  │
│  │ • description       │  │ • website          │  │
│  └─────────────────────┘  │ • zalo_phone       │  │
│                           │ • zalo_address     │  │
│                           └────────────────────┘  │
└─────────────────────────────────────────────────────┘
```

## 🔄 Data Flow

```
┌──────────────────┐
│  zalo_oa_ids.txt │
│  (20,262 IDs)    │
└────────┬─────────┘
         │
         ▼
    ┌────────┐
    │ IDs    │
    └────┬───┘
         │
    ┌────▼────────────────────────────┐
    │  Phase 1: Zalo OA Crawl         │
    │  • URL: oa.zalo.me/{id}         │
    │  • Method: CSS Selectors        │
    │  • Speed: Fast (~3-5s/URL)      │
    └────┬────────────────────────────┘
         │
         ▼
┌────────────────────┐
│ zalo_oa_companies  │  ← DATABASE TABLE 1
│ • 100 records      │
│ • 30-50 có website │
└────────┬───────────┘
         │
         │ Filter: has valid website
         ▼
    ┌─────────┐
    │Websites │
    └────┬────┘
         │
    ┌────▼──────────────────────────────┐
    │  Phase 2: Website Crawl + LLM     │
    │  • URL: company websites          │
    │  • Method: LLM Extraction         │
    │  • Speed: Slow (~10-15s/URL)      │
    │  • Extraction: email, phone       │
    └────┬──────────────────────────────┘
         │
         ▼
┌─────────────────────────────┐
│ zalo_oa_companies_website   │  ← DATABASE TABLE 2
│ • 30-50 records             │
│ • Enriched với LLM data     │
└─────────────┬───────────────┘
              │
              ▼
         ┌─────────┐
         │CSV Files│
         └─────────┘
```

## 📊 Statistics

### Phase 1: Zalo OA
- **Input**: 100 IDs
- **Output**: ~100 companies
- **With Website**: ~30-50 (30-50%)
- **Duration**: 3-5 phút
- **Method**: CSS Selectors (fast)

### Phase 2: Websites
- **Input**: ~30-50 websites
- **Output**: ~30-50 enriched records
- **LLM Success Rate**: ~70-80%
- **Duration**: 5-10 phút
- **Method**: Llama 8B LLM (slow but accurate)

### Total
- **Duration**: 10-15 phút (100 IDs)
- **Tables**: 2
- **Records**: ~130-150 total
- **CSV Exports**: 2 files

## 🎯 Key Features

### Automatic Table Creation
```python
# API tự động tạo bảng nếu chưa tồn tại
POST /n8n/crawl/dynamic
{
  "table_name": "zalo_oa_companies",
  "schema_def": [...]
}

# → DataService.ensure_table_exists()
# → CREATE TABLE IF NOT EXISTS
```

### LLM Extraction
```python
# Phase 2: use_llm: true
{
  "use_llm": true,
  "schema_def": [
    {"name": "email"},
    {"name": "phone"}
  ]
}

# → Llama 8B analyzes HTML
# → Prompt: "Extract email and phone from contact section"
# → Returns: { email: "...", phone: "..." }
```

### Retry Logic
```python
# Worker có retry với exponential backoff
for attempt in range(3):
    try:
        crawl()
    except:
        wait = 2 * (2 ** attempt)  # 2s, 4s, 8s
        await asyncio.sleep(wait)
```

## 📝 Notes

- **LLM Server**: Phải running LM Studio tại http://192.168.1.101:4321
- **Browser Cache**: Dùng incognito để tránh N8N permission errors
- **Database**: PostgreSQL, auto-create tables
- **CSV Export**: Download trực tiếp từ N8N UI
