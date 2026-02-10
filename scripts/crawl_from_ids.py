#!/usr/bin/env python3
"""
Helper script để crawl với danh sách IDs từ file
Sử dụng Dynamic Crawl Workflow API
"""

import json
import sys
import time
import argparse
from pathlib import Path
from typing import List, Dict, Any
import requests


def load_ids_from_file(file_path: str) -> List[str]:
    """Load danh sách IDs từ file (mỗi dòng 1 ID)"""
    with open(file_path, "r") as f:
        ids = [line.strip() for line in f if line.strip()]
    return ids


def start_crawl(
    api_url: str,
    table_name: str,
    url_pattern: str,
    ids: List[str],
    selectors: Dict[str, Any],
    schema_def: List[Dict[str, str]] = None,
    batch_size: int = 100,
    max_concurrent: int = 5,
    extract_emails: bool = True,
    extract_phones: bool = True,
    wait_for_selectors: List[str] = None,
    timeout: int = 30,
) -> Dict[str, Any]:
    """
    Bắt đầu crawl với Dynamic Workflow

    Returns:
        Response từ API chứa execution_id và URLs để theo dõi
    """
    endpoint = f"{api_url}/n8n/crawl/dynamic"

    payload = {
        "table_name": table_name,
        "url_pattern": url_pattern,
        "ids": ids,
        "selectors": selectors,
        "batch_size": batch_size,
        "max_concurrent": max_concurrent,
        "extract_emails": extract_emails,
        "extract_phones": extract_phones,
        "timeout": timeout,
    }

    if schema_def:
        payload["schema_def"] = schema_def

    if wait_for_selectors:
        payload["wait_for_selectors"] = wait_for_selectors

    print(f"🚀 Starting crawl for {len(ids)} URLs...")
    print(f"   Table: {table_name}")
    print(f"   Batch size: {batch_size}")
    print(f"   Max concurrent: {max_concurrent}")

    response = requests.post(endpoint, json=payload)
    response.raise_for_status()

    return response.json()


def check_status(api_url: str, execution_id: str) -> Dict[str, Any]:
    """Kiểm tra status của execution"""
    endpoint = f"{api_url}/n8n/status/{execution_id}"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()


def wait_for_completion(
    api_url: str, execution_id: str, poll_interval: int = 10, max_wait: int = 7200
) -> bool:
    """
    Chờ cho đến khi crawl hoàn thành

    Args:
        poll_interval: Số giây giữa mỗi lần check (default: 10s)
        max_wait: Thời gian chờ tối đa (default: 7200s = 2 hours)

    Returns:
        True nếu completed, False nếu failed hoặc timeout
    """
    print(f"\n⏳ Waiting for completion (checking every {poll_interval}s)...")

    start_time = time.time()

    while True:
        elapsed = time.time() - start_time

        if elapsed > max_wait:
            print(f"\n⏰ Timeout after {max_wait}s")
            return False

        status_data = check_status(api_url, execution_id)
        status = status_data["status"]
        progress = status_data.get("progress", 0)
        message = status_data.get("message", "")

        # Print progress
        print(
            f"\r   Status: {status} | Progress: {progress}% | {message}",
            end="",
            flush=True,
        )

        if status == "completed":
            print("\n✅ Crawl completed successfully!")
            return True

        elif status == "failed":
            error = status_data.get("error", "Unknown error")
            print(f"\n❌ Crawl failed: {error}")
            return False

        time.sleep(poll_interval)


def get_data_count(api_url: str, table_name: str) -> int:
    """Lấy số lượng records trong table"""
    endpoint = f"{api_url}/tables/{table_name}/count"
    response = requests.get(endpoint)
    response.raise_for_status()
    return response.json()["count"]


def export_csv(api_url: str, table_name: str, output_file: str):
    """Export dữ liệu ra CSV"""
    endpoint = f"{api_url}/tables/{table_name}/export"

    print(f"\n📥 Exporting to {output_file}...")

    response = requests.get(endpoint, stream=True)
    response.raise_for_status()

    with open(output_file, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    print(f"✅ Exported to {output_file}")


def main():
    parser = argparse.ArgumentParser(
        description="Crawl dữ liệu từ danh sách IDs với Dynamic Workflow"
    )

    parser.add_argument(
        "--ids-file", required=True, help="File chứa danh sách IDs (mỗi dòng 1 ID)"
    )
    parser.add_argument(
        "--table-name", required=True, help="Tên bảng để lưu dữ liệu"
    )
    parser.add_argument(
        "--url-pattern",
        required=True,
        help="Pattern URL với {id} placeholder. VD: https://oa.zalo.me/{id}",
    )
    parser.add_argument(
        "--config", required=True, help="File JSON chứa selectors và schema"
    )
    parser.add_argument(
        "--api-url", default="http://localhost:8000", help="API URL (default: http://localhost:8000)"
    )
    parser.add_argument(
        "--batch-size", type=int, default=100, help="Batch size (default: 100)"
    )
    parser.add_argument(
        "--max-concurrent", type=int, default=5, help="Max concurrent (default: 5)"
    )
    parser.add_argument(
        "--output", default="output.csv", help="Output CSV file (default: output.csv)"
    )
    parser.add_argument(
        "--no-wait", action="store_true", help="Không chờ completion, chỉ start và exit"
    )

    args = parser.parse_args()

    # Load IDs
    print(f"📂 Loading IDs from {args.ids_file}...")
    ids = load_ids_from_file(args.ids_file)
    print(f"   Found {len(ids)} IDs")

    # Load config
    print(f"📂 Loading config from {args.config}...")
    with open(args.config, "r") as f:
        config = json.load(f)

    selectors = config.get("selectors", {})
    schema_def = config.get("schema_def")
    wait_for_selectors = config.get("wait_for_selectors")

    # Start crawl
    result = start_crawl(
        api_url=args.api_url,
        table_name=args.table_name,
        url_pattern=args.url_pattern,
        ids=ids,
        selectors=selectors,
        schema_def=schema_def,
        batch_size=args.batch_size,
        max_concurrent=args.max_concurrent,
        wait_for_selectors=wait_for_selectors,
    )

    execution_id = result["execution_id"]
    status_url = result["status_url"]

    print(f"\n✅ Crawl started!")
    print(f"   Execution ID: {execution_id}")
    print(f"   Status URL: {args.api_url}{status_url}")

    if args.no_wait:
        print("\n👋 Exiting without waiting. Check status URL for progress.")
        return

    # Wait for completion
    success = wait_for_completion(args.api_url, execution_id)

    if not success:
        sys.exit(1)

    # Get final count
    count = get_data_count(args.api_url, args.table_name)
    print(f"\n📊 Total records in table: {count}")

    # Export CSV
    export_csv(args.api_url, args.table_name, args.output)

    print("\n🎉 Done!")


if __name__ == "__main__":
    main()
