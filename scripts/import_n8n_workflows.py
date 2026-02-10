#!/usr/bin/env python3
"""
Import N8N workflows từ JSON files vào N8N instance

Usage:
    python scripts/import_n8n_workflows.py
    python scripts/import_n8n_workflows.py --api-key YOUR_KEY
"""
import argparse
import json
import requests
from pathlib import Path


def import_workflow(n8n_url: str, workflow_file: Path, api_key: str = None):
    """Import một workflow vào N8N"""

    # Read workflow JSON
    with open(workflow_file, 'r', encoding='utf-8') as f:
        workflow_data = json.load(f)

    # Prepare headers
    headers = {'Content-Type': 'application/json'}
    if api_key:
        headers['X-N8N-API-KEY'] = api_key

    # Import via API
    api_url = f"{n8n_url}/api/v1/workflows"

    try:
        response = requests.post(api_url, json=workflow_data, headers=headers)

        if response.status_code in [200, 201]:
            result = response.json()
            workflow_name = workflow_data.get('name', 'Unknown')
            workflow_id = result.get('id', 'Unknown')
            print(f"✅ Imported: {workflow_name} (ID: {workflow_id})")
            return True
        else:
            print(f"❌ Failed to import {workflow_file.name}: {response.status_code}")
            print(f"   Response: {response.text}")
            return False

    except requests.exceptions.RequestException as e:
        print(f"❌ Error importing {workflow_file.name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description='Import N8N workflows from JSON files')
    parser.add_argument(
        '--n8n-url',
        default='http://localhost:5678',
        help='N8N instance URL (default: http://localhost:5678)'
    )
    parser.add_argument(
        '--api-key',
        help='N8N API key (if authentication enabled)'
    )
    parser.add_argument(
        '--workflow-dir',
        type=Path,
        default=Path('docs/n8n-workflows'),
        help='Directory containing workflow JSON files'
    )

    args = parser.parse_args()

    # Find all workflow JSON files
    workflow_files = list(args.workflow_dir.glob('*.json'))

    if not workflow_files:
        print(f"❌ No workflow files found in {args.workflow_dir}")
        return

    print(f"🔍 Found {len(workflow_files)} workflow(s) to import")
    print(f"📍 N8N URL: {args.n8n_url}")
    print()

    # Import each workflow
    success_count = 0
    for workflow_file in workflow_files:
        if import_workflow(args.n8n_url, workflow_file, args.api_key):
            success_count += 1

    print()
    print(f"✅ Successfully imported {success_count}/{len(workflow_files)} workflows")

    if success_count < len(workflow_files):
        print("\n💡 Tips:")
        print("   - Check N8N is running: docker compose ps n8n")
        print("   - Check N8N URL is accessible")
        print("   - If authentication enabled, provide --api-key")


if __name__ == '__main__':
    main()
