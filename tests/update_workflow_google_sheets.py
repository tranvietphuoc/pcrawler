#!/usr/bin/env python3
"""Update N8N workflow: Replace CSV export with Google Sheets append"""
import json

def update_workflow_for_google_sheets(input_file, output_file=None):
    """
    Replace CSV export nodes with Google Sheets workflow:
    1. Remove: Export Zalo OA CSV, Export Website CSV
    2. Add: Format Data node (map fields)
    3. Add: Google Sheets Create/Append node

    Columns to include:
    - business_type
    - company_name
    - website_url (website từ Phase 1)
    - phone (zalo) - phone từ Phase 1
    - phone (website) - phone từ Phase 2 LLM
    - email - email từ Phase 2 LLM
    - facebook - facebook từ Phase 2 LLM
    - description

    NOT included (security): source_url, oa_id
    """
    with open(input_file, 'r', encoding='utf-8') as f:
        workflow = json.load(f)

    changes_made = []

    # Remove old CSV export nodes
    nodes = workflow.get('nodes', [])
    nodes_to_remove = ["Export Zalo OA CSV", "Export Website CSV"]

    original_count = len(nodes)
    workflow['nodes'] = [n for n in nodes if n.get('name') not in nodes_to_remove]
    removed_count = original_count - len(workflow['nodes'])

    if removed_count > 0:
        changes_made.append(f"Removed {removed_count} CSV export nodes")

    # Find the "Get Website Data" node to connect after it
    get_website_data_node = None
    for node in workflow['nodes']:
        if node.get('name') == "Get Website Data":
            get_website_data_node = node
            break

    # Add new nodes
    new_nodes = []

    # 1. Format Data Node - Map fields to required columns
    format_data_node = {
        "parameters": {
            "jsCode": """// Format data for Google Sheets
// Input: Website data from Phase 2 (with LLM extraction)
// Output: Clean data with required columns only

const items = $input.all();
const formattedData = items.map(item => {
  const data = item.json.data || item.json;

  return {
    business_type: data.business_type || '',
    company_name: data.company_name || '',
    website_url: data.website || data.zalo_website || '',
    phone_zalo: data.zalo_phone || data.phone || '',
    phone_website: data.phone || '',
    email: data.email || '',
    facebook: data.facebook || '',
    description: data.description || ''
  };
});

return formattedData;"""
        },
        "id": "format_data",
        "name": "Format Data for Sheets",
        "type": "n8n-nodes-base.code",
        "typeVersion": 2,
        "position": [
            3050,
            100
        ]
    }
    new_nodes.append(format_data_node)

    # 2. Google Sheets - Create or Use Existing Spreadsheet
    google_sheets_node = {
        "parameters": {
            "operation": "appendOrUpdate",
            "documentId": {
                "__rl": True,
                "value": "",
                "mode": "list",
                "cachedResultName": "Zalo OA Crawl Results"
            },
            "sheetName": {
                "__rl": True,
                "value": "gid=0",
                "mode": "list",
                "cachedResultName": "Sheet1"
            },
            "columns": {
                "mappingMode": "defineBelow",
                "value": {
                    "business_type": "={{ $json.business_type }}",
                    "company_name": "={{ $json.company_name }}",
                    "website_url": "={{ $json.website_url }}",
                    "phone_zalo": "={{ $json.phone_zalo }}",
                    "phone_website": "={{ $json.phone_website }}",
                    "email": "={{ $json.email }}",
                    "facebook": "={{ $json.facebook }}",
                    "description": "={{ $json.description }}"
                },
                "matchingColumns": [],
                "schema": [
                    {"id": "business_type", "displayName": "Business Type", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "company_name", "displayName": "Company Name", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "website_url", "displayName": "Website URL", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "phone_zalo", "displayName": "Phone (Zalo)", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "phone_website", "displayName": "Phone (Website)", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "email", "displayName": "Email", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "facebook", "displayName": "Facebook", "required": False, "defaultMatch": False, "canBeUsedToMatch": True},
                    {"id": "description", "displayName": "Description", "required": False, "defaultMatch": False, "canBeUsedToMatch": True}
                ]
            },
            "options": {
                "useAppend": True
            }
        },
        "id": "google_sheets_append",
        "name": "Append to Google Sheets",
        "type": "n8n-nodes-base.googleSheets",
        "typeVersion": 4.4,
        "position": [
            3250,
            100
        ],
        "credentials": {
            "googleSheetsOAuth2Api": {
                "id": "your_google_sheets_credential_id",
                "name": "Google Sheets Account"
            }
        }
    }
    new_nodes.append(google_sheets_node)

    # Add new nodes to workflow
    workflow['nodes'].extend(new_nodes)
    changes_made.append(f"Added {len(new_nodes)} new nodes (Format Data, Google Sheets)")

    # Update connections
    connections = workflow.get('connections', {})

    # Remove old connections to CSV export nodes
    for node_name in list(connections.keys()):
        if node_name in nodes_to_remove:
            del connections[node_name]
            continue

        # Remove connections pointing to removed nodes
        main_connections = connections.get(node_name, {}).get('main', [[]])
        for connection_list in main_connections:
            connections[node_name]['main'] = [
                [c for c in clist if c.get('node') not in nodes_to_remove]
                for clist in main_connections
            ]

    # Add new connection: Get Website Data → Format Data for Sheets
    if "Get Website Data" not in connections:
        connections["Get Website Data"] = {"main": [[]]}

    connections["Get Website Data"]["main"][0].append({
        "node": "Format Data for Sheets",
        "type": "main",
        "index": 0
    })

    # Add connection: Format Data for Sheets → Append to Google Sheets
    connections["Format Data for Sheets"] = {
        "main": [[{
            "node": "Append to Google Sheets",
            "type": "main",
            "index": 0
        }]]
    }

    changes_made.append("Updated connections: Get Website Data → Format → Google Sheets")

    workflow['connections'] = connections

    # Write output
    output_file = output_file or input_file
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(workflow, f, indent=2, ensure_ascii=False)

    return changes_made

if __name__ == "__main__":
    input_file = "docs/n8n-workflows/two-phase-crawl-with-llm.json"

    print("Updating workflow: Replace CSV with Google Sheets...")
    changes = update_workflow_for_google_sheets(input_file)

    if changes:
        print("\n✅ Changes made:")
        for change in changes:
            print(f"  - {change}")
        print(f"\n✅ Updated: {input_file}")

        print("\n📋 New Workflow Flow:")
        print("  1. Manual Trigger")
        print("  2. Read IDs File")
        print("  3. Parse IDs")
        print("  4. Phase 1: Crawl Zalo OA (CSS selectors)")
        print("  5. Wait & Check Status")
        print("  6. Get Zalo Results")
        print("  7. Phase 2: Crawl Websites (LLM extraction)")
        print("  8. Wait & Check Status")
        print("  9. Get Website Data")
        print(" 10. Format Data for Sheets ⭐ NEW")
        print(" 11. Append to Google Sheets ⭐ NEW")

        print("\n📊 Google Sheets Columns:")
        print("  1. business_type      - Loại hình doanh nghiệp")
        print("  2. company_name       - Tên công ty")
        print("  3. website_url        - Website (từ Zalo)")
        print("  4. phone_zalo         - SĐT từ Zalo OA")
        print("  5. phone_website      - SĐT từ website (LLM)")
        print("  6. email              - Email (LLM)")
        print("  7. facebook           - Facebook Fanpage (LLM)")
        print("  8. description        - Mô tả")

        print("\n🔒 Security (NOT included):")
        print("  ❌ source_url - Hidden for security")
        print("  ❌ oa_id      - Hidden for security")

        print("\n🚀 Next Steps:")
        print("  1. Setup Google Sheets OAuth2 credentials in N8N:")
        print("     - Settings → Credentials → Add Credential")
        print("     - Type: Google Sheets OAuth2 API")
        print("     - Follow OAuth flow")

        print("\n  2. Create new Google Spreadsheet:")
        print("     - Name: 'Zalo OA Crawl Results'")
        print("     - Add header row with 8 columns above")

        print("\n  3. Re-import workflow:")
        print("     - N8N: http://localhost:5678")
        print("     - Delete old workflow")
        print("     - Import: docs/n8n-workflows/two-phase-crawl-with-llm.json")

        print("\n  4. Configure Google Sheets node:")
        print("     - Select your Google Sheets credential")
        print("     - Select 'Zalo OA Crawl Results' spreadsheet")
        print("     - Select 'Sheet1'")
        print("     - Verify column mappings")

        print("\n  5. Test workflow:")
        print("     - Run with 1-5 URLs first")
        print("     - Check Google Sheets for appended data")
        print("     - Verify all 8 columns populated correctly")
    else:
        print("❌ No changes made")
