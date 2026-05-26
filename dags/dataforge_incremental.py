"""
DataForge ETL — incremental batch DAG
Processes only records newer than the last successful run.
Useful when CSV/JSON sources grow over time (append-only pattern).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

DEFAULT_ARGS = {
    "owner":            "dataforge",
    "depends_on_past":  True,          # wait for yesterday's run to succeed
    "start_date":       days_ago(1),
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}


def _get_last_run_date(source_type: str) -> str | None:
    """Query pipeline_runs for the latest successful batch date."""
    from pipelines.db import fetchall
    rows = fetchall(
        """
        SELECT run_date FROM dataforge.pipeline_runs
        WHERE source_type = %s AND status = 'success'
        ORDER BY run_date DESC LIMIT 1
        """,
        (source_type,),
    )
    return rows[0]["run_date"].isoformat() if rows else None


def _incremental_csv(**ctx):
    """
    Filter CSV rows to only those with order_date > last successful run.
    Falls back to full load if no prior run exists.
    """
    import pandas as pd
    from pipelines.config import CSV_SOURCE_PATH
    from pipelines.runner import run_pipeline

    last_date = _get_last_run_date("csv")
    if last_date:
        df = pd.read_csv(CSV_SOURCE_PATH, dtype=str).fillna("")
        df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")
        new_df = df[df["order_date"] > last_date]

        if new_df.empty:
            print(f"No new CSV records since {last_date} — skipping.")
            return

        # write a temp slice for the runner to pick up
        import tempfile, os, json
        tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
        new_df.to_csv(tmp.name, index=False)

        from pipelines import ingestors
        _orig = ingestors.ingest_csv
        ingestors.ingest_csv = lambda: pd.read_csv(tmp.name, dtype=str).fillna("").to_dict("records")

        try:
            run_pipeline("csv", dag_id=ctx["dag"].dag_id, run_date=ctx["ds"])
        finally:
            ingestors.ingest_csv = _orig
            os.unlink(tmp.name)
    else:
        run_pipeline("csv", dag_id=ctx["dag"].dag_id, run_date=ctx["ds"])


with DAG(
    dag_id="dataforge_incremental",
    description="Incremental batch ETL — processes only new records",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["dataforge", "incremental"],
) as dag:

    PythonOperator(
        task_id="incremental_csv",
        python_callable=_incremental_csv,
        doc_md="Load only CSV rows newer than last successful run date.",
    )
