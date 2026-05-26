"""
ETL runner — called by Airflow tasks.
Runs ingest → validate → transform → load → archive for one source type.
Returns a metrics dict for the caller to store in pipeline_runs.
"""
from __future__ import annotations

import time
import uuid
from datetime import date
from typing import Callable

from pipelines import db, ingestors, validators, transformers, archiver
from pipelines.config import (
    API_OUTPUT_PATH, CSV_SOURCE_PATH, JSON_SOURCE_PATH, SourceType, BATCH_SIZE
)
from pipelines.logger import get_logger

log = get_logger(__name__)


# ── Source registry ───────────────────────────────────────────────────────────

_SOURCE_MAP = {
    SourceType.CSV: {
        "ingest":    lambda: ingestors.ingest_csv(),
        "validate":  validators.validate_sales,
        "transform": transformers.transform_sales,
        "table":     "sales_orders",
        "columns":   transformers.SALES_COLS,
        "raw_path":  CSV_SOURCE_PATH,
    },
    SourceType.JSON: {
        "ingest":    lambda: ingestors.ingest_json(),
        "validate":  validators.validate_events,
        "transform": transformers.transform_events,
        "table":     "user_events",
        "columns":   transformers.EVENTS_COLS,
        "raw_path":  JSON_SOURCE_PATH,
    },
    SourceType.API: {
        "ingest":    lambda: ingestors.ingest_api(),
        "validate":  validators.validate_weather,
        "transform": transformers.transform_weather,
        "table":     "weather_records",
        "columns":   transformers.WEATHER_COLS,
        "raw_path":  API_OUTPUT_PATH,
    },
}


def run_pipeline(source_type: str, dag_id: str = "manual", run_date: str = None) -> dict:
    """
    Full ETL pipeline for a given source type.
    Returns metrics dict — Airflow tasks can push this to XCom.
    """
    if source_type not in _SOURCE_MAP:
        raise ValueError(f"Unknown source_type: {source_type}")

    batch_id = f"{source_type}-{uuid.uuid4().hex[:8]}"
    run_date = run_date or date.today().isoformat()
    src      = _SOURCE_MAP[source_type]
    metrics  = {
        "batch_id": batch_id, "dag_id": dag_id,
        "source_type": source_type, "run_date": run_date,
        "records_read": 0, "records_valid": 0,
        "records_failed": 0, "records_loaded": 0,
        "status": "running",
    }

    # persist initial run row
    db.upsert_pipeline_run(batch_id, dag_id=dag_id, source_type=source_type, run_date=run_date)
    t0 = time.time()

    try:
        # ── 1. Ingest ──────────────────────────────────────────────────────────
        log.info(f"[{batch_id}] INGEST start — source={source_type}")
        raw_records = src["ingest"]()
        metrics["records_read"] = len(raw_records)
        log.info(f"[{batch_id}] INGEST done — {len(raw_records)} records")

        # ── 2. Validate ────────────────────────────────────────────────────────
        log.info(f"[{batch_id}] VALIDATE start")
        vr = src["validate"](raw_records)
        metrics["records_valid"]  = len(vr.clean)
        metrics["records_failed"] = len(vr.violations)

        # persist violations
        for v in vr.violations:
            db.log_violation(batch_id, source_type, **v)

        log.info(
            f"[{batch_id}] VALIDATE done — "
            f"pass_rate={vr.pass_rate:.1%}, "
            f"clean={len(vr.clean)}, failed={len(vr.violations)}"
        )

        if not vr.clean:
            raise RuntimeError("No valid records after validation — aborting load.")

        # ── 3. Transform ───────────────────────────────────────────────────────
        log.info(f"[{batch_id}] TRANSFORM start")
        rows = src["transform"](vr.clean, batch_id)
        log.info(f"[{batch_id}] TRANSFORM done — {len(rows)} rows ready")

        # ── 4. Load (batched) ──────────────────────────────────────────────────
        log.info(f"[{batch_id}] LOAD start → {src['table']}")
        loaded = 0
        for i in range(0, len(rows), BATCH_SIZE):
            chunk = rows[i: i + BATCH_SIZE]
            n = db.bulk_insert(src["table"], src["columns"], chunk)
            loaded += n
            log.info(f"[{batch_id}] Loaded batch {i // BATCH_SIZE + 1} — {n} rows inserted")

        metrics["records_loaded"] = loaded
        log.info(f"[{batch_id}] LOAD done — {loaded} rows")

        # ── 5. Archive to S3 ───────────────────────────────────────────────────
        log.info(f"[{batch_id}] ARCHIVE start")
        s3_key = archiver.archive_file(src["raw_path"], source_type, batch_id)
        metrics["s3_archive_key"] = s3_key or ""
        log.info(f"[{batch_id}] ARCHIVE done — key={s3_key}")

        metrics["status"] = "success"

    except Exception as exc:
        metrics["status"] = "failed"
        metrics["error_message"] = str(exc)
        log.error(f"[{batch_id}] Pipeline FAILED: {exc}", exc_info=True)
        raise

    finally:
        elapsed = round(time.time() - t0, 2)
        db.upsert_pipeline_run(batch_id, **{k: v for k, v in metrics.items() if k != "batch_id"},
                               finished_at="NOW()")
        log.info(f"[{batch_id}] Pipeline finished in {elapsed}s — status={metrics['status']}")

    return metrics
