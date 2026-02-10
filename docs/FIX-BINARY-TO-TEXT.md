# FIX: Binary to Text Conversion in N8N

## ❌ Vấn đề

Parse IDs node chỉ output `ids: [], total_count: 0` hoặc garbled text như `"-)-◆-zo◆"`.

**Root Cause**: `readBinaryFile` node chỉ load file metadata, không tự động parse text content.

## ✅ Giải pháp

### Thêm "Move Binary Data" node

Workflow flow đúng:
```
Read IDs File → Binary to Text → Parse IDs → Start Crawl
```

### Node Configuration

**Node 1: Read IDs File**
- Type: `readBinaryFile`
- File Path: `/home/node/.n8n-files/zalo_oa_ids.txt`

**Node 2: Binary to Text** ⬅️ NODE MỚI
- Type: `moveBinaryData`
- Mode: `Binary → JSON`
- Convert binary file data thành text trong `json.data` field

**Node 3: Parse IDs**
- Type: `function`
- Code đơn giản hơn:

```javascript
// File content is now in json.data as text
const fileContent = items[0].json.data || '';

// Parse IDs from file content
const ids = fileContent
  .split('\n')
  .map(id => id.trim())
  .filter(id => id.length > 0);

// Limit to 100 for testing (remove .slice() for all IDs)
const limitedIds = ids.slice(0, 100);

return [{
  json: {
    ids: limitedIds,
    total_count: limitedIds.length
  }
}];
```

## 🔄 Cách update workflow hiện tại

### Option 1: Re-import workflow (Recommended)

1. **Delete workflow cũ** trong N8N
2. **Import file mới**:
   - `docs/n8n-workflows/two-phase-crawl-complete.json`
   - `docs/n8n-workflows/dynamic-crawl-from-file.json`

### Option 2: Manual update

1. **Thêm node "Move Binary Data"**:
   - Click "+" button giữa "Read IDs File" và "Parse IDs"
   - Search: "Move Binary Data"
   - Mode: `Binary → JSON`

2. **Wire connections**:
   ```
   Read IDs File → Move Binary Data → Parse IDs
   ```

3. **Update Parse IDs code**:
   - Replace function code với code đơn giản ở trên
   - Key change: `items[0].json.data` thay vì access binary data

## 🧪 Test

### Execute và verify

**Binary to Text node OUTPUT**:
```json
{
  "data": "4148211442051417284\n3928650759765627680\n..."
}
```

**Parse IDs node OUTPUT**:
```json
{
  "ids": [
    "4148211442051417284",
    "3928650759765627680",
    ...
  ],
  "total_count": 100
}
```

## 📊 Updated Workflows

✅ **two-phase-crawl-complete.json**
- Có 21 nodes (thêm Binary to Text node)
- Flow: Manual → Read → Binary to Text → Parse → Phase 1 → ...

✅ **dynamic-crawl-from-file.json**
- Có 11 nodes (thêm Binary to Text node)
- Flow: Read → Binary to Text → Parse → Start Crawl → ...

## 💡 Tại sao cần Move Binary Data?

N8N có 2 data types:
- **Binary Data**: Raw file content (images, PDFs, text files)
- **JSON Data**: Structured data for processing

`readBinaryFile` returns **Binary Data** → Cần convert sang **JSON Data** trước khi xử lý với Function node.

**Move Binary Data** node làm việc này:
- Input: `binary.data` (file content as buffer)
- Output: `json.data` (file content as text string)

---

**TL;DR:**
- Thêm "Move Binary Data" node (mode: Binary → JSON)
- Wire: Read → Binary to Text → Parse
- Update Parse IDs code để access `items[0].json.data`
- Re-import workflow hoặc manual update ✅
