"""
Thin DB layer — connection pooling via psycopg2.
Everything uses explicit transactions; no magic ORM.
"""
import time
from contextlib import contextmanager
from typing import Any

import psycopg2
import psycopg2.extras
from psycopg2 import pool

from pipelines.config import DB_HOST, DB_NAME, DB_PASSWORD, DB_PORT, DB_USER, DB_SCHEMA, MAX_RETRIES, RETRY_DELAY_SEC
from pipelines.logger import get_logger

log = get_logger(__name__)

_pool: pool.ThreadedConnectionPool | None = None


def _get_pool() -> pool.ThreadedConnectionPool:
    global _pool
    if _pool is None:
        _pool = pool.ThreadedConnectionPool(
            minconn=1,
            maxconn=5,
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
        )
    return _pool


@contextmanager
def get_conn():
    """Yield a connection from the pool; auto-return on exit."""
    p = _get_pool()
    conn = p.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        p.putconn(conn)


def execute(sql: str, params: tuple = (), retries: int = MAX_RETRIES) -> None:
    """Run a single non-SELECT statement with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(sql, params)
            return
        except psycopg2.OperationalError as e:
            log.warning(f"DB execute attempt {attempt}/{retries} failed: {e}")
            if attempt == retries:
                raise
            time.sleep(RETRY_DELAY_SEC)


def bulk_insert(table: str, columns: list[str], rows: list[tuple]) -> int:
    """Insert many rows using execute_values — much faster than row-by-row."""
    if not rows:
        return 0

    col_str  = ", ".join(columns)
    sql      = f"INSERT INTO {DB_SCHEMA}.{table} ({col_str}) VALUES %s ON CONFLICT DO NOTHING"

    with get_conn() as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, sql, rows, page_size=200)
            return cur.rowcount


def fetchall(sql: str, params: tuple = ()) -> list[dict]:
    """Run a SELECT and return list of dicts (column → value)."""
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]


def upsert_pipeline_run(batch_id: str, **kwargs) -> None:
    """Insert or update a pipeline_runs row by batch_id."""
    fields = {**kwargs}
    if not fields:
        return

    set_clause = ", ".join(f"{k} = %({k})s" for k in fields)
    sql = f"""
        INSERT INTO {DB_SCHEMA}.pipeline_runs (batch_id, {', '.join(fields)})
        VALUES (%(batch_id)s, {', '.join(f'%({k})s' for k in fields)})
        ON CONFLICT (batch_id) DO UPDATE SET {set_clause}
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, {"batch_id": batch_id, **fields})


def log_violation(batch_id: str, source_type: str, record_ref: str,
                  field: str, vtype: str, raw_value: Any) -> None:
    execute(
        f"""INSERT INTO {DB_SCHEMA}.quality_violations
            (batch_id, source_type, record_ref, field_name, violation_type, raw_value)
            VALUES (%s, %s, %s, %s, %s, %s)""",
        (batch_id, source_type, record_ref, field, vtype, str(raw_value)),
    )
