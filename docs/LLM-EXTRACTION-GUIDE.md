# LLM Extraction với Local Llama 8B

## 🎯 Tổng quan

PCrawler giờ hỗ trợ extraction bằng LLM (Llama 3.1 8B) qua LM Studio server.

## 🔧 Cấu hình Server

**LM Studio Server:**
- URL: `http://192.168.1.101:4321/v1`
- API Key: `lm-studio` (fake key)
- Model: `meta-llama-3.1-8b-instruct`

## 📝 Cách sử dụng

### 1. API Request với LLM

Thêm `use_llm: true` vào request:

```json
{
  "table_name": "companies_llm",
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "tax_code", "type": "String"},
    {"name": "address", "type": "String"},
    {"name": "phone", "type": "String"},
    {"name": "email", "type": "String"}
  ],
  "url_pattern": "https://oa.zalo.me/{id}",
  "ids": ["1967905539750115938"],
  "use_llm": true,
  "timeout": 90
}
```

### 2. Test với curl

```bash
curl -X POST http://localhost:8000/n8n/crawl/dynamic \
  -H "Content-Type: application/json" \
  -d '{
    "table_name": "test_llm_extraction",
    "schema_def": [
      {"name": "company_name", "type": "String"},
      {"name": "tax_code", "type": "String"},
      {"name": "address", "type": "String"}
    ],
    "url_pattern": "https://oa.zalo.me/{id}",
    "ids": ["1967905539750115938"],
    "use_llm": true
  }'
```

### 3. Kết hợp Selector + LLM

LLM extraction sẽ chạy song song với selector-based extraction:

```json
{
  "table_name": "hybrid_extraction",
  "schema_def": [
    {"name": "company_name", "type": "String"},
    {"name": "phone", "type": "String"}
  ],
  "url_pattern": "https://oa.zalo.me/{id}",
  "ids": ["1967905539750115938"],
  "selectors": {
    "company_name": ["h1", ".name"],
    "phone": ["a[href^='tel:']"]
  },
  "use_llm": true,
  "extract_phones": true
}
```

**Ưu điểm:**
- Selector extract nhanh, chính xác cho fields đơn giản
- LLM extract thông minh cho fields phức tạp hoặc không có selector rõ ràng
- Kết quả merge: selector có priority, LLM fill missing fields

## 🔍 Hoạt động như thế nào?

1. **Extract text từ HTML** (4000 chars đầu)
2. **Build prompt tiếng Việt:**
   ```
   Trích xuất thông tin công ty từ nội dung web sau.

   Các trường cần trích xuất: company_name, tax_code, address

   Nội dung web:
   [text content...]

   Trả về JSON với các trường đã yêu cầu. Nếu không tìm thấy, để null.
   ```
3. **Call Llama via OpenAI-compatible API:**
   ```python
   client = AsyncOpenAI(
       base_url="http://192.168.1.101:4321/v1",
       api_key="lm-studio"
   )

   response = await client.chat.completions.create(
       model="meta-llama-3.1-8b-instruct",
       messages=[
           {"role": "system", "content": "Bạn là chuyên gia trích xuất dữ liệu. Trả về JSON."},
           {"role": "user", "content": prompt}
       ],
       response_format={"type": "json_object"},
       temperature=0.1,
       max_tokens=500
   )
   ```
4. **Parse JSON response** và merge với selector results

## 📊 Ví dụ Response

**Input:** `https://oa.zalo.me/1967905539750115938`

**Selector extraction:**
```json
{
  "company_name": "TRẺ TRÂU",
  "phone": "0932913326"
}
```

**LLM extraction:**
```json
{
  "company_name": "TRẺ TRÂU",
  "tax_code": null,
  "address": "123 Đường ABC, TP.HCM",
  "phone": "0932913326",
  "email": null
}
```

**Final (merged):**
```json
{
  "company_name": "TRẺ TRÂU",
  "tax_code": null,
  "address": "123 Đường ABC, TP.HCM",
  "phone": "0932913326",
  "email": null,
  "phones": ["0932913326"]
}
```

## ⚙️ Tùy chỉnh

### Thay đổi LLM Server

Edit `app/engine/extractors.py`:

```python
client = AsyncOpenAI(
    base_url="http://YOUR_SERVER_IP:PORT/v1",
    api_key="your-api-key"
)
```

### Thay đổi Model

```python
response = await client.chat.completions.create(
    model="your-model-name",
    ...
)
```

### Điều chỉnh Context Length

```python
text_content = text_content[:8000]  # Tăng từ 4000 → 8000
```

### Điều chỉnh Temperature

```python
temperature=0.0,  # Deterministic
temperature=0.3,  # More creative
```

## 🚀 Performance Tips

1. **Chỉ dùng LLM khi cần:**
   - Selector-based nhanh hơn nhiều
   - LLM cho fields phức tạp hoặc không có selector

2. **Optimize prompt:**
   - Prompt tiếng Việt cho Llama tiếng Việt
   - Ngắn gọn, rõ ràng
   - Liệt kê đúng fields cần extract

3. **Batch processing:**
   - LLM extraction chạy song song với crawler
   - Max concurrent = 5 recommended

## 🐛 Troubleshooting

### Lỗi kết nối LM Studio

```python
# Logs sẽ show:
Llama extraction failed: Connection refused
```

**Fix:** Check LM Studio server running và accessible từ worker container.

### JSON parse error

```python
# Logs:
Llama extraction failed: JSONDecodeError
```

**Fix:** `response_format={"type": "json_object"}` bắt buộc Llama trả về valid JSON.

### Empty extraction

```python
# Logs:
Llama extraction completed: []
```

**Check:**
1. HTML content có đủ thông tin?
2. Prompt có rõ ràng?
3. Model có load đúng?

## 📚 Related

- [Dynamic Crawl Workflow](./DYNAMIC-CRAWL-WORKFLOW.md)
- [API Reference](../REFERENCE.md)
