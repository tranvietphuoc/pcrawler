"""
PCrawler - Two-Phase Crawl DAG
Author: PCrawler Team
Description: Crawl list pages first, then crawl each detail page

Use case:
- Phase 1: Crawl listing pages (với pagination) để lấy list URLs
- Phase 2: Crawl từng detail page để lấy thông tin chi tiết

Example: 1900.com.vn
- List page: https://1900.com.vn/danh-sach-cong-ty?page=1,2,3...
- Detail page: https://1900.com.vn/cong-ty/example-company.html
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from typing import List, Dict, Any
import asyncio
import json

# Import PCrawler engine directly (no API needed!)
import sys
sys.path.insert(0, '/app')  # Add app to path

# Use new simple functions (refactored from node-based architecture)
from app.engine.crawl import crawl_list_page, crawl_url, parse_page
from app.database.data_service import DataService
import os

default_args = {
    'owner': 'pcrawler',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}


# ============================================================================
# Configuration Section
# ============================================================================

# Phase 1: List crawl config
LIST_CRAWL_CONFIG = {
    "base_url": "https://1900.com.vn/danh-sach-cong-ty",
    "pages": list(range(1, 11)),  # Crawl pages 1-10
    "selectors": {
        # Extract company URLs from listing page
        "company_links": {
            "selector": "a.company-link",
            "attr": "href",
            "multiple": True,
        },
        # Extract other info if needed
        "company_names": {
            "selector": "h3.company-name",
            "multiple": True,
        },
    },
    # Pagination pattern
    "pagination": {
        "param": "page",  # URL param: ?page=1
        "type": "query_param",  # or "path" for /page/1/
    }
}

# Phase 2: Detail crawl config
DETAIL_CRAWL_CONFIG = {
    "selectors": {
        "company_name": "h1.company-name",
        "address": ".company-address",
        "phone": ".company-phone",
        "website": "a.company-website",
        "email": "a[href^='mailto:']",
        "description": ".company-description",
        "employees": ".company-employees",
        "industry": ".company-industry",
    },
    # Enable auto extraction
    "extract_emails": True,
    "extract_phones": True,
    "strategy": "auto",  # Use SmartExtractor
}


# ============================================================================
# Helper Functions
# ============================================================================

def run_async(coro):
    """Helper to run async functions in Airflow tasks"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


async def crawl_list_page_async(page_num: int, config: Dict[str, Any]) -> List[str]:
    """Crawl a single list page and extract URLs"""

    # Build URL with pagination
    base_url = config["base_url"]
    pagination = config["pagination"]

    if pagination["type"] == "query_param":
        url = f"{base_url}?{pagination['param']}={page_num}"
    else:  # path
        url = f"{base_url}/page/{page_num}/"

    # Use crawl_list_page function
    urls = await crawl_list_page(
        url=url,
        link_selector_config=config["selectors"]["company_links"],
        wait_after=0
    )

    # Make URLs absolute if needed
    from urllib.parse import urljoin
    absolute_urls = [urljoin(base_url, link) for link in urls]

    return absolute_urls


async def crawl_detail_page_async(url: str, config: Dict[str, Any]) -> Dict[str, Any]:
    """Crawl a single detail page"""

    # This function fetches, parses, and saves to DB automatically
    execution_id = f"detail_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    data = await crawl_url(
        url=url,
        config=config,
        execution_id=execution_id
    )

    return data


# ============================================================================
# Airflow Tasks
# ============================================================================

def phase1_crawl_all_list_pages(**context):
    """
    Phase 1: Crawl all listing pages to collect detail URLs
    """
    print("=" * 80)
    print("PHASE 1: Crawling List Pages")
    print("=" * 80)

    config = LIST_CRAWL_CONFIG
    all_urls = []

    for page_num in config["pages"]:
        print(f"\n📄 Crawling list page {page_num}...")

        try:
            urls = run_async(crawl_list_page_async(page_num, config))
            all_urls.extend(urls)
            print(f"  ✅ Found {len(urls)} URLs on page {page_num}")
        except Exception as e:
            print(f"  ❌ Error on page {page_num}: {e}")
            continue

    # Deduplicate
    unique_urls = list(set(all_urls))

    print(f"\n" + "=" * 80)
    print(f"✅ Phase 1 Complete!")
    print(f"   Total URLs found: {len(all_urls)}")
    print(f"   Unique URLs: {len(unique_urls)}")
    print("=" * 80)

    # Push to XCom for next phase
    context['ti'].xcom_push(key='detail_urls', value=unique_urls)

    return {
        "total_urls": len(all_urls),
        "unique_urls": len(unique_urls),
        "urls": unique_urls[:10]  # Sample
    }


def phase2_crawl_detail_pages(**context):
    """
    Phase 2: Crawl each detail page
    """
    print("=" * 80)
    print("PHASE 2: Crawling Detail Pages")
    print("=" * 80)

    # Get URLs from Phase 1
    ti = context['ti']
    detail_urls = ti.xcom_pull(key='detail_urls', task_ids='phase1_list_crawl')

    if not detail_urls:
        print("❌ No URLs found from Phase 1!")
        return {"status": "error", "message": "No URLs to crawl"}

    print(f"\n📦 Total URLs to crawl: {len(detail_urls)}")

    config = DETAIL_CRAWL_CONFIG
    results = []
    success_count = 0
    error_count = 0

    for idx, url in enumerate(detail_urls, 1):
        print(f"\n[{idx}/{len(detail_urls)}] Crawling: {url}")

        try:
            data = run_async(crawl_detail_page_async(url, config))
            results.append({
                "url": url,
                "status": "success",
                "data": data
            })
            success_count += 1
            print(f"  ✅ Success! Extracted {len(data)} fields")

        except Exception as e:
            print(f"  ❌ Error: {e}")
            results.append({
                "url": url,
                "status": "error",
                "error": str(e)
            })
            error_count += 1

    print(f"\n" + "=" * 80)
    print(f"✅ Phase 2 Complete!")
    print(f"   Success: {success_count}")
    print(f"   Errors: {error_count}")
    print("=" * 80)

    return {
        "total": len(detail_urls),
        "success": success_count,
        "errors": error_count,
        "results": results[:5]  # Sample results
    }


def export_results(**context):
    """
    Phase 3: Export all results to CSV/JSON
    """
    print("=" * 80)
    print("PHASE 3: Exporting Results")
    print("=" * 80)

    # Get data from database
    db_url = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")
    data_service = DataService(db_url)

    # Get recent execution
    execution_id = f"detail_{datetime.now().strftime('%Y%m%d')}"

    # Export to CSV
    import csv
    output_file = f"/app/data/export_{execution_id}.csv"

    # For now, just get execution summary
    ti = context['ti']
    phase2_result = ti.xcom_pull(task_ids='phase2_detail_crawl')

    print(f"\n📊 Results Summary:")
    print(f"   Total crawled: {phase2_result.get('total', 0)}")
    print(f"   Success: {phase2_result.get('success', 0)}")
    print(f"   Errors: {phase2_result.get('errors', 0)}")
    print(f"\n📁 Results saved to database")
    print(f"   Query database with execution_id pattern: 'detail_%'")

    return {
        "status": "success",
        "summary": phase2_result
    }


# ============================================================================
# DAG Definition
# ============================================================================

with DAG(
    'pcrawler_two_phase_crawl',
    default_args=default_args,
    description='Two-phase crawl: List pages → Detail pages',
    schedule_interval=None,  # Manual trigger or set to daily: '0 2 * * *'
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['pcrawler', 'two-phase', 'list-detail'],
) as dag:

    # Phase 1: Crawl all listing pages
    phase1_task = PythonOperator(
        task_id='phase1_list_crawl',
        python_callable=phase1_crawl_all_list_pages,
        provide_context=True,
    )

    # Phase 2: Crawl all detail pages
    phase2_task = PythonOperator(
        task_id='phase2_detail_crawl',
        python_callable=phase2_crawl_detail_pages,
        provide_context=True,
    )

    # Phase 3: Export results
    export_task = PythonOperator(
        task_id='export_results',
        python_callable=export_results,
        provide_context=True,
    )

    # Define dependencies
    phase1_task >> phase2_task >> export_task


# ============================================================================
# Usage Instructions
# ============================================================================

"""
📖 HOW TO USE THIS DAG:

1. **Customize Configuration**:

   Sửa LIST_CRAWL_CONFIG cho listing pages:
   ```python
   LIST_CRAWL_CONFIG = {
       "base_url": "https://your-site.com/list",
       "pages": range(1, 21),  # Crawl 20 pages
       "selectors": {
           "company_links": {
               "selector": "a.company-item",  # CSS selector cho links
               "attr": "href",
               "multiple": True,
           }
       }
   }
   ```

   Sửa DETAIL_CRAWL_CONFIG cho detail pages:
   ```python
   DETAIL_CRAWL_CONFIG = {
       "selectors": {
           "company_name": "h1.title",
           "address": ".address",
           # ... more fields
       },
       "extract_emails": True,
       "extract_phones": True,
   }
   ```

2. **Trigger DAG**:

   From Airflow UI:
   - Go to DAGs page
   - Find "pcrawler_two_phase_crawl"
   - Click "Trigger DAG" (play button)

   From CLI:
   ```bash
   docker compose exec airflow-webserver \
     airflow dags trigger pcrawler_two_phase_crawl
   ```

3. **Monitor Progress**:

   - Watch in Airflow UI Graph View
   - Check logs for each task
   - See extracted URLs from Phase 1 in XCom

4. **View Results**:

   Results saved to database:
   ```python
   # Query database
   SELECT * FROM data_items
   WHERE execution_id LIKE 'detail_%'
   ORDER BY created_at DESC;
   ```

5. **Schedule for Daily Run**:

   Change schedule_interval:
   ```python
   schedule_interval='0 2 * * *',  # Daily at 2 AM
   ```

📌 NOTES:

- Adjust `retries` and `retry_delay` in default_args for your needs
- Add rate limiting if website has restrictions
- Customize selectors based on actual HTML structure
- Use browser DevTools to inspect and find correct selectors
- Test with small page range first (pages 1-3)
- Scale up after confirming selectors work correctly

🔍 DEBUGGING:

If Phase 1 returns empty URLs:
1. Check LIST_CRAWL_CONFIG selectors
2. Inspect HTML structure of listing page
3. Verify pagination URL pattern
4. Test with single page first

If Phase 2 fails:
1. Check DETAIL_CRAWL_CONFIG selectors
2. Verify detail page structure
3. Check for anti-bot measures (may need delays)
4. Look at error logs in Airflow UI
"""
