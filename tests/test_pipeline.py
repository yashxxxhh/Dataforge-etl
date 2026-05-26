"""
Unit tests for validators and transformers.
Run with: pytest tests/ -v
No DB or Docker needed — pure function tests.
"""
import pytest
from pipelines.validators import validate_sales, validate_events, validate_weather
from pipelines.transformers import transform_sales, transform_events, transform_weather, SALES_COLS


# ── Fixtures ───────────────────────────────────────────────────────────────────

VALID_SALE = {
    "order_id": "ORD-TEST", "customer_id": "CUST-01",
    "product_name": "Widget", "category": "Misc",
    "quantity": "2", "unit_price": "19.99",
    "order_date": "2024-01-15", "region": "North", "status": "completed",
}

VALID_EVENT = {
    "event_id": "EVT-TEST", "user_id": "USR-01",
    "event_type": "page_view", "page": "/home",
    "session_id": "SES-01", "device": "desktop",
    "country": "US", "duration_seconds": 30,
    "timestamp": "2024-01-15T09:00:00Z",
}

VALID_WEATHER = {
    "record_id": "WX-TEST", "city": "London", "country_code": "GB",
    "temperature_c": 12.5, "humidity_pct": 70,
    "wind_speed_kmh": 25.0, "condition": "cloudy",
    "recorded_at": "2024-01-15T12:00:00Z",
}


# ── Sales validation ───────────────────────────────────────────────────────────

def test_sales_valid_record_passes():
    result = validate_sales([VALID_SALE])
    assert len(result.clean) == 1
    assert len(result.violations) == 0


def test_sales_missing_customer_id_is_violation():
    bad = {**VALID_SALE, "customer_id": ""}
    result = validate_sales([bad])
    assert len(result.clean) == 0
    assert any(v["field_name"] == "customer_id" for v in result.violations)


def test_sales_zero_quantity_is_violation():
    bad = {**VALID_SALE, "quantity": "0"}
    result = validate_sales([bad])
    assert len(result.clean) == 0


def test_sales_negative_price_is_violation():
    bad = {**VALID_SALE, "unit_price": "-5.00"}
    result = validate_sales([bad])
    assert len(result.clean) == 0


# ── Events validation ──────────────────────────────────────────────────────────

def test_event_valid_record_passes():
    result = validate_events([VALID_EVENT])
    assert len(result.clean) == 1


def test_event_null_user_id_is_violation():
    bad = {**VALID_EVENT, "user_id": None}
    result = validate_events([bad])
    assert len(result.violations) > 0


def test_event_invalid_event_type_is_violation():
    bad = {**VALID_EVENT, "event_type": "hack"}
    result = validate_events([bad])
    assert any(v["field_name"] == "event_type" for v in result.violations)


# ── Weather validation ─────────────────────────────────────────────────────────

def test_weather_valid_passes():
    result = validate_weather([VALID_WEATHER])
    assert len(result.clean) == 1


def test_weather_extreme_temperature_is_violation():
    bad = {**VALID_WEATHER, "temperature_c": 200.0}
    result = validate_weather([bad])
    assert any(v["field_name"] == "temperature_c" for v in result.violations)


# ── Transformers ───────────────────────────────────────────────────────────────

def test_sales_transform_returns_correct_column_count():
    result = validate_sales([VALID_SALE])
    rows = transform_sales(result.clean, batch_id="test-001")
    assert len(rows) == 1
    assert len(rows[0]) == len(SALES_COLS)


def test_sales_transform_normalises_region():
    record = {**VALID_SALE, "region": "north"}
    result = validate_sales([record])
    rows = transform_sales(result.clean, batch_id="test-001")
    assert rows[0][7] == "North"      # region at index 7


def test_pass_rate_calculation():
    records = [VALID_SALE, {**VALID_SALE, "order_id": "ORD-BAD", "customer_id": ""}]
    result = validate_sales(records)
    assert result.pass_rate == 0.5
