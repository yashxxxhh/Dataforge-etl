"""
Data quality validation layer.
Each source has a dedicated validator; all return (clean_rows, violations).
Violations are structured dicts — logged to DB and pipeline metrics.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd

from pipelines.logger import get_logger

log = get_logger(__name__)


@dataclass
class ValidationResult:
    clean: list[dict]     = field(default_factory=list)
    violations: list[dict] = field(default_factory=list)

    @property
    def pass_rate(self) -> float:
        total = len(self.clean) + len(self.violations)
        return round(len(self.clean) / total, 4) if total else 0.0


def _violation(record_ref: str, field_name: str, vtype: str, raw_value: Any) -> dict:
    return {"record_ref": record_ref, "field_name": field_name,
            "violation_type": vtype, "raw_value": raw_value}


# ── Sales (CSV) ───────────────────────────────────────────────────────────────

def validate_sales(records: list[dict]) -> ValidationResult:
    result = ValidationResult()

    for r in records:
        oid   = r.get("order_id", "UNKNOWN")
        fails = []

        if not r.get("customer_id"):
            fails.append(_violation(oid, "customer_id", "null_value", r.get("customer_id")))

        try:
            qty = int(r.get("quantity", 0))
            if qty <= 0:
                fails.append(_violation(oid, "quantity", "out_of_range", qty))
        except (ValueError, TypeError):
            fails.append(_violation(oid, "quantity", "invalid_format", r.get("quantity")))

        try:
            price = float(r.get("unit_price", -1))
            if price < 0:
                fails.append(_violation(oid, "unit_price", "out_of_range", price))
        except (ValueError, TypeError):
            fails.append(_violation(oid, "unit_price", "invalid_format", r.get("unit_price")))

        if not r.get("order_date"):
            fails.append(_violation(oid, "order_date", "null_value", None))

        if fails:
            result.violations.extend(fails)
            log.debug(f"Sales record {oid} has {len(fails)} violation(s) — skipped")
        else:
            result.clean.append(r)

    log.info(f"Sales validation: {len(result.clean)} clean, {len(result.violations)} violations")
    return result


# ── User events (JSON) ────────────────────────────────────────────────────────

VALID_EVENT_TYPES = {"page_view", "click", "purchase", "signup", "logout", "scroll"}
VALID_DEVICES     = {"desktop", "mobile", "tablet"}


def validate_events(records: list[dict]) -> ValidationResult:
    result = ValidationResult()

    for r in records:
        eid   = r.get("event_id", "UNKNOWN")
        fails = []

        if not r.get("user_id"):
            fails.append(_violation(eid, "user_id", "null_value", None))

        etype = r.get("event_type", "")
        if etype not in VALID_EVENT_TYPES:
            fails.append(_violation(eid, "event_type", "invalid_format", etype))

        device = r.get("device", "")
        if device not in VALID_DEVICES:
            fails.append(_violation(eid, "device", "invalid_format", device))

        try:
            datetime.fromisoformat(r.get("timestamp", "").replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            fails.append(_violation(eid, "timestamp", "invalid_format", r.get("timestamp")))

        if fails:
            result.violations.extend(fails)
        else:
            result.clean.append(r)

    log.info(f"Events validation: {len(result.clean)} clean, {len(result.violations)} violations")
    return result


# ── Weather (API) ─────────────────────────────────────────────────────────────

def validate_weather(records: list[dict]) -> ValidationResult:
    result = ValidationResult()

    for r in records:
        rid   = r.get("record_id", "UNKNOWN")
        fails = []

        if not r.get("city"):
            fails.append(_violation(rid, "city", "null_value", None))

        try:
            temp = float(r.get("temperature_c", 0))
            if not (-90 <= temp <= 60):
                fails.append(_violation(rid, "temperature_c", "out_of_range", temp))
        except (ValueError, TypeError):
            fails.append(_violation(rid, "temperature_c", "invalid_format", r.get("temperature_c")))

        try:
            hum = int(r.get("humidity_pct", -1))
            if not (0 <= hum <= 100):
                fails.append(_violation(rid, "humidity_pct", "out_of_range", hum))
        except (ValueError, TypeError):
            fails.append(_violation(rid, "humidity_pct", "invalid_format", r.get("humidity_pct")))

        if fails:
            result.violations.extend(fails)
        else:
            result.clean.append(r)

    log.info(f"Weather validation: {len(result.clean)} clean, {len(result.violations)} violations")
    return result
