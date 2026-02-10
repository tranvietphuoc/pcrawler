#!/usr/bin/env python3
"""Update Phase 2 LLM prompt and schema with improved contact extraction strategy"""
import json

def update_phase2_prompt(input_file, output_file=None):
    """
    Update Phase 2:
    1. Add 'facebook' field to schema_def
    2. Update llm_prompt with detailed contact extraction strategy
    """
    with open(input_file, 'r', encoding='utf-8') as f:
        workflow = json.load(f)

    changes_made = []

    # Update Phase 2 node
    for node in workflow.get('nodes', []):
        if node.get('name') == "Phase 2: Crawl Websites with LLM":
            json_body = node['parameters'].get('jsonBody', '')

            # 1. Add facebook field to schema_def (after description, before zalo_phone)
            old_schema = '"description", "type": "String"},\\n    {"name": "zalo_phone"'
            new_schema = '"description", "type": "String"},\\n    {"name": "facebook", "type": "String"},\\n    {"name": "zalo_phone"'

            if old_schema in json_body and '"facebook"' not in json_body:
                json_body = json_body.replace(old_schema, new_schema)
                changes_made.append("Added 'facebook' field to schema_def")

            # 2. Update llm_prompt with new strategy
            # Find and replace the entire llm_prompt
            import re

            # New improved prompt
            new_prompt = '''Bạn là chuyên gia trích xuất thông tin liên hệ từ website Việt Nam.

**CHIẾN LƯỢC TÌM KIẾM (theo thứ tự ưu tiên):**

1. **PHẦN CONTACT/LIÊN HỆ** (ưu tiên cao nhất):
   - Tìm sections: "Liên hệ", "Contact", "Contact Us", "Liên lạc"
   - Thường có class/id: contact, lien-he, contact-us, contact-info

2. **FOOTER/CUỐI TRANG** (nếu không có phần Contact):
   - Tìm ở cuối HTML
   - Tag: <footer>, hoặc class/id: footer, site-footer, page-footer
   - Thường chứa thông tin liên hệ đầy đủ

3. **HEADER/TOP** (bổ sung):
   - Số hotline thường ở header
   - Class: header, top-bar, hotline

**THÔNG TIN CẦN TRÍCH XUẤT:**

1. **phone** (Số điện thoại):
   - Ưu tiên: Số điện thoại từ website (nếu có)
   - Format: 0123456789 hoặc +84123456789
   - Tìm trong: Contact, Footer, Header
   - Patterns: tel:, hotline, điện thoại, phone

2. **email** (Email):
   - Format: example@company.com
   - Tìm trong: Contact, Footer
   - Patterns: mailto:, @, email

3. **facebook** (Facebook Fanpage) - MỚI:
   - URL fanpage: facebook.com/page-name hoặc fb.com/page-name
   - Tìm trong: Contact, Footer, Social links
   - Patterns: href chứa "facebook.com", "fb.com"
   - LƯU Ý: Chỉ lấy fanpage, KHÔNG lấy facebook.com/sharer

4. **address** (Địa chỉ):
   - Địa chỉ văn phòng đầy đủ
   - Format: Số nhà, Đường, Quận/Huyện, Thành phố
   - Tìm trong: Contact, Footer, About

5. **description** (Mô tả):
   - Mô tả ngắn gọn về công ty (1-2 câu)
   - Tìm trong: About, Giới thiệu, Home

**OUTPUT FORMAT:**

Trả về JSON với format chính xác:
{
  "email": "example@company.com",
  "phone": "0123456789",
  "facebook": "https://facebook.com/company-page",
  "address": "123 Đường ABC, Quận XYZ, TP. HCM",
  "description": "Mô tả ngắn về công ty"
}

**QUY TẮC:**
- Nếu không tìm thấy field nào, để giá trị rỗng: ""
- Phone: Loại bỏ dấu cách, dấu chấm, chỉ giữ số và dấu +
- Facebook: Lấy URL đầy đủ, normalize về dạng facebook.com/...
- Email: Lowercase, loại bỏ khoảng trắng
- Ưu tiên thông tin từ phần Contact/Liên hệ trước, sau đó mới Footer'''

            # Replace the llm_prompt value
            # Pattern: "llm_prompt": "...existing prompt..."
            pattern = r'"llm_prompt":\s*"[^"]*(?:\\.[^"]*)*"'

            # Escape the new prompt for JSON
            escaped_prompt = new_prompt.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')
            replacement = f'"llm_prompt": "{escaped_prompt}"'

            new_json_body = re.sub(pattern, replacement, json_body)

            if new_json_body != json_body:
                json_body = new_json_body
                changes_made.append("Updated llm_prompt with improved contact extraction strategy")

            node['parameters']['jsonBody'] = json_body

    # Write output
    output_file = output_file or input_file
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(workflow, f, indent=2, ensure_ascii=False)

    return changes_made

if __name__ == "__main__":
    input_file = "docs/n8n-workflows/two-phase-crawl-with-llm.json"

    print("Updating Phase 2 with improved LLM prompt...")
    changes = update_phase2_prompt(input_file)

    if changes:
        print("\n✅ Changes made:")
        for change in changes:
            print(f"  - {change}")
        print(f"\n✅ Updated: {input_file}")
        print("\nNew capabilities:")
        print("  1. ✅ Facebook fanpage extraction (new field)")
        print("  2. ✅ Priority-based search: Contact → Footer → Header")
        print("  3. ✅ Better phone extraction from website")
        print("  4. ✅ Email validation and normalization")
        print("  5. ✅ Detailed extraction instructions for LLM")
        print("\nNew schema fields:")
        print("  - company_name")
        print("  - website")
        print("  - email")
        print("  - phone")
        print("  - address")
        print("  - description")
        print("  - facebook (⭐ NEW)")
        print("  - zalo_phone")
        print("  - zalo_address")
        print("  - id")
        print("  - url")
        print("\nRe-import workflow to N8N to apply changes!")
    else:
        print("❌ No changes made")
