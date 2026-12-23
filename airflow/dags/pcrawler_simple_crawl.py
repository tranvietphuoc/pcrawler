"""
PCrawler - run a saved flow and wait for it.

Trigger with config: {"flow_id": 1, "timeout_s": 3600}
Flows are built in the PCrawler UI; scheduling can also be done there (cron on
the flow). Use this DAG when the crawl must be part of a larger Airflow pipeline.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from pcrawler_client import PCrawlerClient, PCrawlerError

default_args = {
    "owner": "pcrawler",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def run_flow(**context):
    conf = context["dag_run"].conf or {}
    if "flow_id" not in conf:
        raise PCrawlerError('trigger with config {"flow_id": <id>}')
    client = PCrawlerClient()
    execution_id = client.run_flow(int(conf["flow_id"]))
    status = client.wait(execution_id, timeout_s=int(conf.get("timeout_s", 3600)))
    print(f"execution {execution_id}: {status['status']}")
    for line in status.get("logs", [])[-20:]:
        print(line)
    if status["status"] == "failed":
        raise PCrawlerError(f"flow run failed: {status.get('error')}")
    return {"execution_id": execution_id, "status": status["status"]}


with DAG(
    "pcrawler_simple_crawl",
    default_args=default_args,
    description="Run a PCrawler flow and wait for completion",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["pcrawler"],
) as dag:
    PythonOperator(task_id="run_flow", python_callable=run_flow)
