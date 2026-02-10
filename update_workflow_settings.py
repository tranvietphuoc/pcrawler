#!/usr/bin/env python3
"""Update N8N workflow settings to avoid Zalo rate limiting"""
import json
import sys

def update_workflow_rate_limit_settings(input_file, output_file=None):
    """
    Update workflow settings to reduce rate limiting risk:
    - Phase 1 (Zalo): batch_size 50→10, max_concurrent 5→1, add wait_after=3
    - Phase 2 (Websites): batch_size 20→10, max_concurrent 3→2, add wait_after=2
    """
    with open(input_file, 'r', encoding='utf-8') as f:
        workflow = json.load(f)

    changes_made = []

    # Update each node
    for node in workflow.get('nodes', []):
        node_name = node.get('name', '')

        # Phase 1: Crawl Zalo OA
        if node_name == "Phase 1: Crawl Zalo OA":
            json_body = node['parameters'].get('jsonBody', '')

            # Replace batch_size
            if '"batch_size": 50' in json_body:
                json_body = json_body.replace('"batch_size": 50', '"batch_size": 10')
                changes_made.append(f"{node_name}: batch_size 50 → 10")

            # Replace max_concurrent
            if '"max_concurrent": 5' in json_body:
                json_body = json_body.replace('"max_concurrent": 5', '"max_concurrent": 1')
                changes_made.append(f"{node_name}: max_concurrent 5 → 1")

            # Add wait_after before extract_emails
            if '"wait_after"' not in json_body and '"extract_emails": false' in json_body:
                json_body = json_body.replace(
                    '"extract_emails": false',
                    '"wait_after": 3,\n  "extract_emails": false'
                )
                changes_made.append(f"{node_name}: Added wait_after = 3")

            node['parameters']['jsonBody'] = json_body

        # Phase 2: Crawl Websites with LLM
        elif node_name == "Phase 2: Crawl Websites with LLM":
            json_body = node['parameters'].get('jsonBody', '')

            # Replace batch_size
            if '"batch_size": 20' in json_body:
                json_body = json_body.replace('"batch_size": 20', '"batch_size": 10')
                changes_made.append(f"{node_name}: batch_size 20 → 10")

            # Replace max_concurrent
            if '"max_concurrent": 3' in json_body:
                json_body = json_body.replace('"max_concurrent": 3', '"max_concurrent": 2')
                changes_made.append(f"{node_name}: max_concurrent 3 → 2")

            # Add wait_after before extract_emails
            if '"wait_after"' not in json_body and '"extract_emails": true' in json_body:
                json_body = json_body.replace(
                    '"extract_emails": true',
                    '"wait_after": 2,\n  "extract_emails": true'
                )
                changes_made.append(f"{node_name}: Added wait_after = 2")

            node['parameters']['jsonBody'] = json_body

    # Write output
    output_file = output_file or input_file
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(workflow, f, indent=2, ensure_ascii=False)

    return changes_made

if __name__ == "__main__":
    input_file = "docs/n8n-workflows/two-phase-crawl-with-llm.json"

    print("Updating workflow settings to reduce Zalo rate limiting...")
    changes = update_workflow_rate_limit_settings(input_file)

    if changes:
        print("\n✅ Changes made:")
        for change in changes:
            print(f"  - {change}")
        print(f"\n✅ Updated: {input_file}")
        print("\nNew settings:")
        print("  Phase 1 (Zalo): batch_size=10, max_concurrent=1, wait_after=3")
        print("  Phase 2 (Websites): batch_size=10, max_concurrent=2, wait_after=2")
        print("\nRe-import workflow to N8N to apply changes!")
    else:
        print("❌ No changes made (settings already optimal or pattern not found)")
