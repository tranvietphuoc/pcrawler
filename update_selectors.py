#!/usr/bin/env python3
"""Update website selector in N8N workflow to use .profile__list-item structure"""
import json

def update_selectors(input_file, output_file=None):
    """
    Update selectors in Phase 1 node:
    - website: Add .profile__list-item a[href^='http'] selectors
    - phone: Add .profile__list-item a[href^='tel:'] selector
    - address: Add .profile__list-item selector
    """
    with open(input_file, 'r', encoding='utf-8') as f:
        workflow = json.load(f)

    changes_made = []

    # Update Phase 1 node
    for node in workflow.get('nodes', []):
        if node.get('name') == "Phase 1: Crawl Zalo OA":
            json_body = node['parameters'].get('jsonBody', '')

            # Update website selector
            old_website = '"website": ["a.za-profile-link[href^=\'http\']", "a[href^=\'http\']", ".website-link", ".za-profile-website a"]'
            new_website = '"website": [".profile__list-item a[href^=\'http\']:not([href^=\'tel:\'])", ".profile__list-item a[href^=\'https\']", "a.za-profile-link[href^=\'http\']", "a[href^=\'http\']:not([href^=\'tel:\'])"]'

            if old_website in json_body:
                json_body = json_body.replace(old_website, new_website)
                changes_made.append("Updated website selector to use .profile__list-item")

            # Update phone selector (add profile__list-item as first option)
            old_phone = '"phone": ["a[href^=\'tel:\']", ".za-profile-phone a", ".contact-phone", ".profile-info-phone"]'
            new_phone = '"phone": [".profile__list-item a[href^=\'tel:\']", "a[href^=\'tel:\']", ".za-profile-phone a", ".contact-phone"]'

            if old_phone in json_body:
                json_body = json_body.replace(old_phone, new_phone)
                changes_made.append("Updated phone selector to prioritize .profile__list-item")

            # Update address selector (add profile__list-item)
            old_address = '"address": [".za-profile-address", ".contact-address", ".location", ".profile-info-address"]'
            new_address = '"address": [".profile__list-item:has(i.icon-address) span", ".za-profile-address", ".contact-address", ".location"]'

            if old_address in json_body:
                json_body = json_body.replace(old_address, new_address)
                changes_made.append("Updated address selector to use .profile__list-item structure")

            node['parameters']['jsonBody'] = json_body

    # Write output
    output_file = output_file or input_file
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(workflow, f, indent=2, ensure_ascii=False)

    return changes_made

if __name__ == "__main__":
    input_file = "docs/n8n-workflows/two-phase-crawl-with-llm.json"

    print("Updating selectors to use .profile__list-item structure...")
    changes = update_selectors(input_file)

    if changes:
        print("\n✅ Changes made:")
        for change in changes:
            print(f"  - {change}")
        print(f"\n✅ Updated: {input_file}")
        print("\nNew selectors:")
        print("  website:")
        print("    - .profile__list-item a[href^='http']:not([href^='tel:'])")
        print("    - .profile__list-item a[href^='https']")
        print("    - Fallbacks: a.za-profile-link, a[href^='http']")
        print("\n  phone:")
        print("    - .profile__list-item a[href^='tel:']")
        print("    - Fallbacks: a[href^='tel:'], .za-profile-phone a")
        print("\n  address:")
        print("    - .profile__list-item:has(i.icon-address) span")
        print("    - Fallbacks: .za-profile-address, .contact-address")
        print("\nRe-import workflow to N8N to apply changes!")
    else:
        print("❌ No changes made (selectors already updated or pattern not found)")
