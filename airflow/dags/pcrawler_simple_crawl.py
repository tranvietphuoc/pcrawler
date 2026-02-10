"""
PCrawler - Simple Crawl DAG
Author: PCrawler Team
Description: Basic crawl using PCrawler API
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from datetime import datetime, timedelta
import json
import time

default_args = {
    'owner': 'pcrawler',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pcrawler_simple_crawl',
    default_args=default_args,
    description='Simple crawl with PCrawler',
    schedule_interval=None,  # Manual trigger
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['pcrawler', 'crawl', 'simple'],
) as dag:

    # Task 1: Health Check
    health_check = HttpSensor(
        task_id='health_check',
        http_conn_id='pcrawler_api',
        endpoint='/n8n/health',
        request_params={},
        response_check=lambda response: response.json().get('status') == 'healthy',
        poke_interval=30,
        timeout=120,
    )

    # Task 2: Start Crawl
    start_crawl = SimpleHttpOperator(
        task_id='start_crawl',
        http_conn_id='pcrawler_api',
        endpoint='/n8n/crawl',
        method='POST',
        headers={'Content-Type': 'application/json'},
        data=json.dumps({
            'url': '{{ dag_run.conf.get("url", "https://example.com") }}',
            'steps': ['fetch', 'parse'],
            'config': {
                'selectors': {
                    'title': 'h1',
                    'description': 'p',
                }
            }
        }),
        response_filter=lambda response: response.json(),
        log_response=True,
    )

    # Task 3: Wait and Check Status
    def check_crawl_status(**context):
        import requests

        # Get execution_id from previous task
        ti = context['task_instance']
        crawl_response = ti.xcom_pull(task_ids='start_crawl')
        exec_id = crawl_response['execution_id']

        print(f"Checking status for execution: {exec_id}")

        # Poll for completion (max 10 minutes)
        max_attempts = 60
        for attempt in range(max_attempts):
            response = requests.get(f'http://api:8000/n8n/status/{exec_id}')
            status_data = response.json()
            status = status_data['status']
            progress = status_data.get('progress', 0)

            print(f"Attempt {attempt + 1}/{max_attempts}: Status={status}, Progress={progress}%")

            if status == 'completed':
                print(f"Crawl completed successfully!")
                return exec_id
            elif status == 'failed':
                error = status_data.get('error', 'Unknown error')
                raise Exception(f"Crawl failed: {error}")

            time.sleep(10)  # Wait 10 seconds before next check

        raise Exception(f"Timeout waiting for crawl completion after {max_attempts * 10} seconds")

    check_status = PythonOperator(
        task_id='check_status',
        python_callable=check_crawl_status,
        provide_context=True,
    )

    # Task 4: Get Results
    get_results = SimpleHttpOperator(
        task_id='get_results',
        http_conn_id='pcrawler_api',
        endpoint='/n8n/results/{{ task_instance.xcom_pull(task_ids="check_status") }}',
        method='GET',
        response_filter=lambda response: response.json(),
        log_response=True,
    )

    # Task 5: Process Results
    def process_results(**context):
        ti = context['task_instance']
        results = ti.xcom_pull(task_ids='get_results')

        items = results.get('items', [])
        count = results.get('count', 0)

        print(f"Processed {count} items")
        print(f"Results: {json.dumps(results, indent=2)}")

        # Here you can add custom processing logic:
        # - Save to database
        # - Send to external API
        # - Generate reports
        # - etc.

        return {
            'status': 'success',
            'items_count': count,
            'execution_id': results.get('execution_id')
        }

    process = PythonOperator(
        task_id='process_results',
        python_callable=process_results,
        provide_context=True,
    )

    # Define task dependencies
    health_check >> start_crawl >> check_status >> get_results >> process
