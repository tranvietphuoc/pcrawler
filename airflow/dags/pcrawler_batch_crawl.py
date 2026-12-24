"""
PCrawler - dynamic batch crawl (URL pattern + IDs) and export the results.

Trigger config (all optional except table_name/url_pattern/ids):
  {"table_name": "companies", "url_pattern": "https://site/{id}", "ids": ["1", "2"],
   "selectors": {"name": ["h1"]}, "export_format": "csv"}
Exports land in /opt/airflow/data/<table>_<execution>.<fmt>.
"""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from pcrawler_client import PCrawlerClient, PCrawlerError

EXPORT_DIR = os.getenv("PCRAWLER_EXPORT_DIR", "/opt/airflow/data")
REQUEST_KEYS = (
    "table_name", "url_pattern", "ids", "selectors", "schema_def", "extract_emails",
    "extract_phones", "batch_size", "max_concurrent", "timeout", "use_proxy_rotation",
)

default_args = {
    "owner": "pcrawler",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def start_crawl(**context):
    conf = context["dag_run"].conf or {}
    missing = [k for k in ("table_name", "url_pattern", "ids") if not conf.get(k)]
    if missing:
        raise PCrawlerError(f"missing trigger config: {missing}")
    request = {k: conf[k] for k in REQUEST_KEYS if k in conf}
    return PCrawlerClient().start_dynamic_crawl(**request)


def wait_for_completion(**context):
    execution_id = context["ti"].xcom_pull(task_ids="start_crawl")
    status = PCrawlerClient().wait(execution_id, timeout_s=int((context["dag_run"].conf or {}).get("timeout_s", 6 * 3600)))
    if status["status"] == "failed":
        raise PCrawlerError(f"crawl failed: {status.get('error')}")
    return status["status"]


def export_results(**context):
    conf = context["dag_run"].conf or {}
    execution_id = context["ti"].xcom_pull(task_ids="start_crawl")
    fmt = conf.get("export_format", "csv")
    client = PCrawlerClient()
    path = client.export(
        conf["table_name"], os.path.join(EXPORT_DIR, f"{conf['table_name']}_{execution_id[:8]}.{fmt}"), fmt
    )
    print(f"exported {client.count_rows(conf['table_name'])} rows to {path}")
    return path


with DAG(
    "pcrawler_batch_crawl",
    default_args=default_args,
    description="Dynamic batch crawl via PCrawler API, then export",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["pcrawler", "batch"],
) as dag:
    start = PythonOperator(task_id="start_crawl", python_callable=start_crawl)
    wait = PythonOperator(task_id="wait_for_completion", python_callable=wait_for_completion)
    export = PythonOperator(task_id="export_results", python_callable=export_results)
    start >> wait >> export
