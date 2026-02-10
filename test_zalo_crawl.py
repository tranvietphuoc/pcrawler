#!/usr/bin/env python3
"""Test crawl Zalo OA pages với API endpoint"""
import requests
import json
import time

def test_zalo_crawl():
    """Test dynamic crawl với Zalo OA IDs thật"""

    # API endpoint
    api_url = "http://localhost:8000"

    # Payload cho crawl
    payload = {
        "table_name": "zalo_oa_test",
        "schema_def": [
            {"name": "company_name", "type": "String"},
            {"name": "phone", "type": "String"},
            {"name": "email", "type": "String"},
            {"name": "website", "type": "String"},
            {"name": "address", "type": "String"}
        ],
        "url_pattern": "https://oa.zalo.me/{id}",
        "ids": [
            "4148211442051417284",
            "3928650759765627680",
            "651697441051575993"
        ],
        "selectors": {
            "company_name": ["h1.profile-name", ".oa-name", "meta[property='og:title']"],
            "phone": ["a[href^='tel:']", ".contact-phone", ".phone-number"],
            "email": ["a[href^='mailto:']", ".contact-email"],
            "website": ["a.website-link", ".official-website", "a[href^='http']:not([href*='zalo.me'])"],
            "address": [".contact-address", ".location", ".address-info"]
        },
        "batch_size": 3,
        "max_concurrent": 2,
        "extract_emails": True,
        "extract_phones": True,
        "wait_for_selectors": [".profile-name", ".oa-name"],
        "timeout": 30
    }

    print("🚀 Bắt đầu crawl Zalo OA pages...")
    print(f"📝 Table name: {payload['table_name']}")
    print(f"🔗 URLs: {len(payload['ids'])} URLs")
    print()

    # Start crawl
    try:
        response = requests.post(f"{api_url}/n8n/crawl/dynamic", json=payload)
        response.raise_for_status()
        result = response.json()

        print("✅ Crawl đã được khởi động!")
        print(f"📊 Execution ID: {result['execution_id']}")
        print(f"📌 Status URL: {result['status_url']}")
        print()

        # Poll status
        execution_id = result['execution_id']
        status_url = f"{api_url}/n8n/status/{execution_id}"

        print("⏳ Đang theo dõi tiến trình...")
        while True:
            time.sleep(3)

            status_resp = requests.get(status_url)
            status_resp.raise_for_status()
            status = status_resp.json()

            print(f"📈 Status: {status['status']} | Progress: {status.get('progress', 0)}% | {status.get('message', '')}")

            if status['status'] in ['completed', 'failed']:
                break

        print()
        if status['status'] == 'completed':
            print("✅ Crawl hoàn thành!")

            # Get data
            print("\n📊 Lấy dữ liệu từ table...")
            data_resp = requests.get(f"{api_url}/tables/{payload['table_name']}/data?limit=10")
            data_resp.raise_for_status()
            data = data_resp.json()

            print(f"📦 Tổng số records: {data['total_count']}")
            print("\n🎯 Sample data:")
            for i, record in enumerate(data['data'][:3], 1):
                print(f"\n--- Record {i} ---")
                for key, value in record.items():
                    if key not in ['crawled_at']:
                        print(f"  {key}: {value}")
        else:
            print(f"❌ Crawl thất bại: {status.get('error')}")

    except requests.exceptions.RequestException as e:
        print(f"❌ Lỗi khi gọi API: {e}")
        return False

    return True

if __name__ == "__main__":
    test_zalo_crawl()
