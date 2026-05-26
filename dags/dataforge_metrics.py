"""
DataForge ETL — metrics DAG
Runs after the main pipeline to compute and log summary analytics.
Useful as a lightweight observability layer without a full BI tool.
"""
from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

DEFAULT_ARGS = {
    "owner":           "dataforge",
    "start_date":      days_ago(1),
    "retries":         1,
    "retry_delay":     timedelta(minutes=1),
    "email_on_failure": False,
}


def _compute_daily_metrics(**ctx):
    """
    Query pipeline_runs and quality_violations for yesterday's summary.
    Logs a formatted report — extend this to push to Slack, email, etc.
    """
    from pipelines.db import fetchall
    run_date = ctx["ds"]

    # ── Run summary ────────────────────────────────────────────────────────────
    runs = fetchall(
        """
        SELECT source_type,
               SUM(records_read)   AS total_read,
               SUM(records_loaded) AS total_loaded,
               SUM(records_failed) AS total_failed,
               COUNT(*)            AS run_count,
               SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) AS successes
        FROM dataforge.pipeline_runs
        WHERE run_date = %s
        GROUP BY source_type
        """,
        (run_date,),
    )

    # ── Top violations ─────────────────────────────────────────────────────────
    violations = fetchall(
        """
        SELECT v.source_type, v.field_name, v.violation_type, COUNT(*) AS n
        FROM dataforge.quality_violations v
        JOIN dataforge.pipeline_runs r ON r.batch_id = v.batch_id
        WHERE r.run_date = %s
        GROUP BY 1, 2, 3
        ORDER BY 4 DESC
        LIMIT 10
        """,
        (run_date,),
    )

    # ── Report ─────────────────────────────────────────────────────────────────
    print("\n" + "═" * 65)
    print(f"  DataForge Metrics Report  |  {run_date}")
    print("═" * 65)

    if not runs:
        print("  No pipeline runs found for this date.")
    else:
        print(f"  {'SOURCE':<8} {'READ':>6} {'LOADED':>8} {'FAILED':>8} {'RUNS':>6} {'OK':>5}")
        print("  " + "─" * 50)
        for r in runs:
            print(
                f"  {r['source_type']:<8} "
                f"{r['total_read']:>6} "
                f"{r['total_loaded']:>8} "
                f"{r['total_failed']:>8} "
                f"{r['run_count']:>6} "
                f"{r['successes']:>5}"
            )

    if violations:
        print("\n  Top Quality Violations:")
        print(f"  {'SOURCE':<8} {'FIELD':<20} {'TYPE':<20} {'N':>5}")
        print("  " + "─" * 56)
        for v in violations:
            print(
                f"  {v['source_type']:<8} "
                f"{v['field_name']:<20} "
                f"{v['violation_type']:<20} "
                f"{v['n']:>5}"
            )

    print("═" * 65 + "\n")


with DAG(
    dag_id="dataforge_metrics",
    description="Daily metrics report for all pipeline runs",
    default_args=DEFAULT_ARGS,
    schedule_interval="30 2 * * *",    # 30 min after main pipeline
    catchup=False,
    max_active_runs=1,
    tags=["dataforge", "metrics"],
) as dag:

    PythonOperator(
        task_id="compute_daily_metrics",
        python_callable=_compute_daily_metrics,
        doc_md="Compute and log daily pipeline health metrics.",
    )
