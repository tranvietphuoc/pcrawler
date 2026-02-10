"""
PCrawler - Batch Crawl DAG
Author: PCrawler Team
Description: Batch crawl multiple URLs in parallel
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime, timedelta
import json
import time
import requests

default_args = {
    'owner': 'pcrawler',
    'depends_on_past': False,
    'email_on_failure': True,
    'email': ['alerts@yourcompany.com'],
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pcrawler_batch_crawl',
    default_args=default_args,
    description='Batch crawl multiple URLs with PCrawler',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['pcrawler', 'crawl', 'batch', 'production'],
) as dag:

    # Task 1: Prepare URLs
    def prepare_urls(**context):
        """
        Prepare list of URLs to crawl.
        Can load from:
        - Database
        - CSV file
        - External API
        - DAG config
        """
        # Example: Load from DAG config or use default
        urls = context['dag_run'].conf.get('urls', [
            'https://example.com/company-1',
            'https://example.com/company-2',
            'https://example.com/company-3',
        ])

        print(f"Prepared {len(urls)} URLs for crawling")
        return urls

    prepare = PythonOperator(
        task_id='prepare_urls',
        python_callable=prepare_urls,
        provide_context=True,
    )

    # Task 2: Start Batch Crawl
    def start_batch_crawl(**context):
        ti = context['task_instance']
        urls = ti.xcom_pull(task_ids='prepare_urls')

        # Call PCrawler batch API
        response = requests.post(
            'http://api:8000/n8n/crawl/batch',
            json={
                'urls': urls,
                'steps': ['fetch', 'parse', 'extract'],
                'config': {
                    'selectors': {
                        'company_name': 'h1.company-name',
                        'address': '.company-address',
                        'phone': '.company-phone',
                        'email': 'a[href^="mailto:"]',
                    }
                }
            },
            headers={'Content-Type': 'application/json'}
        )

        response.raise_for_status()
        batch_result = response.json()

        print(f"Started batch crawl: {len(batch_result)} executions")
        return batch_result

    start_batch = PythonOperator(
        task_id='start_batch_crawl',
        python_callable=start_batch_crawl,
        provide_context=True,
    )

    # Task 3: Wait for All Crawls to Complete
    def wait_for_completion(**context):
        ti = context['task_instance']
        batch_executions = ti.xcom_pull(task_ids='start_batch_crawl')

        completed = []
        failed = []

        # Poll until all complete (max 30 minutes)
        max_attempts = 180  # 30 minutes with 10s interval
        for attempt in range(max_attempts):
            all_done = True

            for exec_data in batch_executions:
                exec_id = exec_data['execution_id']

                # Skip if already completed or failed
                if exec_id in completed or exec_id in failed:
                    continue

                # Check status
                response = requests.get(f'http://api:8000/n8n/status/{exec_id}')
                status_data = response.json()
                status = status_data['status']

                if status == 'completed':
                    completed.append(exec_id)
                    print(f"✅ Completed: {exec_id}")
                elif status == 'failed':
                    failed.append(exec_id)
                    print(f"❌ Failed: {exec_id}")
                else:
                    all_done = False

            print(f"Progress: {len(completed)}/{len(batch_executions)} completed, {len(failed)} failed")

            if all_done:
                break

            time.sleep(10)

        if len(failed) > 0:
            print(f"⚠️  Warning: {len(failed)} executions failed")

        return {
            'completed': completed,
            'failed': failed,
            'total': len(batch_executions)
        }

    wait_completion = PythonOperator(
        task_id='wait_for_completion',
        python_callable=wait_for_completion,
        provide_context=True,
        execution_timeout=timedelta(minutes=30),
    )

    # Task 4: Collect All Results
    def collect_results(**context):
        ti = context['task_instance']
        completion_data = ti.xcom_pull(task_ids='wait_for_completion')
        completed_ids = completion_data['completed']

        all_items = []

        for exec_id in completed_ids:
            response = requests.get(f'http://api:8000/n8n/results/{exec_id}')
            result_data = response.json()
            items = result_data.get('items', [])
            all_items.extend(items)

        print(f"Collected {len(all_items)} total items from {len(completed_ids)} executions")

        return {
            'items': all_items,
            'count': len(all_items),
            'executions_completed': len(completed_ids),
            'executions_failed': len(completion_data['failed'])
        }

    collect = PythonOperator(
        task_id='collect_results',
        python_callable=collect_results,
        provide_context=True,
    )

    # Task 5: Export Results
    def export_results(**context):
        """
        Export results to:
        - Database
        - CSV/Excel
        - Google Sheets
        - External API
        """
        ti = context['task_instance']
        results = ti.xcom_pull(task_ids='collect_results')

        items = results['items']
        count = results['count']

        # Example: Save to CSV
        import csv
        import os
        from datetime import datetime

        output_dir = '/opt/airflow/data'
        os.makedirs(output_dir, exist_ok=True)

        filename = f'crawl_results_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv'
        filepath = os.path.join(output_dir, filename)

        if items:
            keys = items[0].keys()
            with open(filepath, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=keys)
                writer.writeheader()
                writer.writerows(items)

            print(f"✅ Exported {count} items to {filepath}")
        else:
            print("⚠️  No items to export")

        return {
            'status': 'success',
            'filepath': filepath,
            'items_count': count,
            'executions_completed': results['executions_completed'],
            'executions_failed': results['executions_failed']
        }

    export = PythonOperator(
        task_id='export_results',
        python_callable=export_results,
        provide_context=True,
    )

    # Task 6: Send Notification
    def send_notification(**context):
        """Send completion notification via Slack/Email"""
        ti = context['task_instance']
        export_data = ti.xcom_pull(task_ids='export_results')

        message = f"""
        🎉 PCrawler Batch Job Completed

        📊 Stats:
        - Items collected: {export_data['items_count']}
        - Executions completed: {export_data['executions_completed']}
        - Executions failed: {export_data['executions_failed']}
        - Output file: {export_data.get('filepath', 'N/A')}

        🕐 Completed at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        """

        print(message)

        # TODO: Send to Slack/Email
        # slack_webhook = Variable.get('SLACK_WEBHOOK_URL')
        # requests.post(slack_webhook, json={'text': message})

        return {'status': 'notified'}

    notify = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        provide_context=True,
    )

    # Define task dependencies
    prepare >> start_batch >> wait_completion >> collect >> export >> notify
