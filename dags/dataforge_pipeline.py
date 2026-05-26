"""
DataForge ETL — main DAG
Runs three parallel source pipelines (CSV, JSON, API) then summarises results.
Schedule: daily at 02:00 UTC.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

# default task config — applied to every task unless overridden
DEFAULT_ARGS = {
    "owner":            "dataforge",
    "depends_on_past":  False,
    "start_date":       days_ago(1),
    "retries":          3,
    "retry_delay":      timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
    "email_on_retry":   False,
}


# ── Task functions ─────────────────────────────────────────────────────────────

def _run_csv(**ctx):
    from pipelines.runner import run_pipeline
    metrics = run_pipeline(
        source_type="csv",
        dag_id=ctx["dag"].dag_id,
        run_date=ctx["ds"],
    )
    ctx["ti"].xcom_push(key="csv_metrics", value=metrics)


def _run_json(**ctx):
    from pipelines.runner import run_pipeline
    metrics = run_pipeline(
        source_type="json",
        dag_id=ctx["dag"].dag_id,
        run_date=ctx["ds"],
    )
    ctx["ti"].xcom_push(key="json_metrics", value=metrics)


def _run_api(**ctx):
    from pipelines.runner import run_pipeline
    metrics = run_pipeline(
        source_type="api",
        dag_id=ctx["dag"].dag_id,
        run_date=ctx["ds"],
    )
    ctx["ti"].xcom_push(key="api_metrics", value=metrics)


def _summarise(**ctx):
    """Pull XCom metrics from upstream tasks and log a consolidated summary."""
    ti   = ctx["ti"]
    keys = [("csv_metrics", "etl_csv"), ("json_metrics", "etl_json"), ("api_metrics", "etl_api")]

    print("\n" + "=" * 60)
    print(f"  DataForge ETL  |  run_date={ctx['ds']}")
    print("=" * 60)

    total_loaded = 0
    for xcom_key, task_id in keys:
        m = ti.xcom_pull(task_ids=task_id, key=xcom_key) or {}
        if m:
            print(
                f"  [{m.get('source_type', '?').upper():4s}]  "
                f"read={m.get('records_read', 0):4d}  "
                f"valid={m.get('records_valid', 0):4d}  "
                f"loaded={m.get('records_loaded', 0):4d}  "
                f"status={m.get('status', '?')}"
            )
            total_loaded += m.get("records_loaded", 0)

    print(f"\n  Total records loaded: {total_loaded}")
    print("=" * 60 + "\n")


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="dataforge_etl_pipeline",
    description="Multi-source ETL: CSV + JSON + API → PostgreSQL + S3",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",     # daily at 02:00 UTC
    catchup=False,
    max_active_runs=1,
    tags=["dataforge", "etl", "production"],
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

    csv_task = PythonOperator(
        task_id="etl_csv",
        python_callable=_run_csv,
        doc_md="Ingest, validate, transform, and load CSV sales data.",
    )

    json_task = PythonOperator(
        task_id="etl_json",
        python_callable=_run_json,
        doc_md="Ingest, validate, transform, and load JSON user events.",
    )

    api_task = PythonOperator(
        task_id="etl_api",
        python_callable=_run_api,
        doc_md="Fetch mock API data, validate, transform, and load weather records.",
    )

    summary_task = PythonOperator(
        task_id="summarise",
        python_callable=_summarise,
        trigger_rule="all_done",    # run even if a source fails
        doc_md="Consolidate metrics from all source pipelines.",
    )

    # Parallel source tasks → single summary
    start >> [csv_task, json_task, api_task] >> summary_task >> end
