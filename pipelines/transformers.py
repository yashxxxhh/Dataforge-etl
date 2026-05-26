"""
Transformation layer — pure functions, no side effects.
Each transformer takes raw dicts and returns DB-ready tuples.
"""
from __future__ import annotations

from datetime import datetime, timezone


# ── Helpers ───────────────────────────────────────────────────────────────────

def _parse_date(val: str) -> str | None:
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%m-%d-%Y"):
        try:
            return datetime.strptime(val, fmt).date().isoformat()
        except (ValueError, TypeError):
            continue
    return None


def _parse_ts(val: str) -> str | None:
    try:
        return datetime.fromisoformat(val.replace("Z", "+00:00")).isoformat()
    except (ValueError, AttributeError):
        return None


def _clean_str(val) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


# ── Sales (CSV → sales_orders) ────────────────────────────────────────────────

SALES_COLS = [
    "order_id", "customer_id", "product_name", "category",
    "quantity", "unit_price", "order_date", "region", "status", "batch_id",
]


def transform_sales(records: list[dict], batch_id: str) -> list[tuple]:
    """Return list of tuples aligned to SALES_COLS."""
    rows = []
    for r in records:
        rows.append((
            _clean_str(r["order_id"]),
            _clean_str(r.get("customer_id")),
            _clean_str(r["product_name"]),
            _clean_str(r.get("category", "Uncategorised")),
            int(r["quantity"]),
            float(r["unit_price"]),
            _parse_date(str(r["order_date"])),
            _clean_str(r.get("region", "Unknown")).title() if r.get("region") else "Unknown",
            _clean_str(r.get("status", "completed")).lower(),
            batch_id,
        ))
    return rows


# ── User events (JSON → user_events) ─────────────────────────────────────────

EVENTS_COLS = [
    "event_id", "user_id", "event_type", "page",
    "session_id", "device", "country", "duration_seconds",
    "recorded_at", "batch_id",
]


def transform_events(records: list[dict], batch_id: str) -> list[tuple]:
    rows = []
    for r in records:
        ts = _parse_ts(r.get("timestamp", ""))
        if not ts:
            continue
        rows.append((
            _clean_str(r["event_id"]),
            _clean_str(r.get("user_id")),
            _clean_str(r["event_type"]).lower(),
            _clean_str(r.get("page")),
            _clean_str(r.get("session_id")),
            _clean_str(r.get("device", "unknown")).lower(),
            _clean_str(r.get("country", "XX")).upper(),
            max(0, int(r.get("duration_seconds", 0))),
            ts,
            batch_id,
        ))
    return rows


# ── Weather (API → weather_records) ──────────────────────────────────────────

WEATHER_COLS = [
    "record_id", "city", "country_code", "temperature_c",
    "humidity_pct", "wind_speed_kmh", "condition", "recorded_at", "batch_id",
]


def transform_weather(records: list[dict], batch_id: str) -> list[tuple]:
    rows = []
    for r in records:
        ts = _parse_ts(r.get("recorded_at", ""))
        if not ts:
            continue
        rows.append((
            _clean_str(r["record_id"]),
            _clean_str(r["city"]),
            _clean_str(r.get("country_code", "XX")).upper(),
            float(r["temperature_c"]),
            int(r["humidity_pct"]),
            float(r["wind_speed_kmh"]),
            _clean_str(r.get("condition", "unknown")).lower(),
            ts,
            batch_id,
        ))
    return rows
