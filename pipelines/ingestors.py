"""
Ingestion layer — reads raw data from CSV, JSON, and mock API.
Returns plain list[dict]; no transformation happens here.
"""
from __future__ import annotations

import json
import os
import sys

import pandas as pd

from pipelines.config import (
    API_OUTPUT_PATH, CSV_SOURCE_PATH, JSON_SOURCE_PATH
)
from pipelines.logger import get_logger

log = get_logger(__name__)


# ── CSV ingestion ─────────────────────────────────────────────────────────────

def ingest_csv(path: str = CSV_SOURCE_PATH) -> list[dict]:
    if not os.path.exists(path):
        raise FileNotFoundError(f"CSV source not found: {path}")

    df = pd.read_csv(path, dtype=str).fillna("")   # keep everything as str first
    records = df.to_dict(orient="records")
    log.info(f"CSV ingested: {len(records)} rows from {path}")
    return records


# ── JSON ingestion ────────────────────────────────────────────────────────────

def ingest_json(path: str = JSON_SOURCE_PATH) -> list[dict]:
    if not os.path.exists(path):
        raise FileNotFoundError(f"JSON source not found: {path}")

    with open(path) as f:
        data = json.load(f)

    if isinstance(data, dict):      # some APIs wrap in {"data": [...]}
        data = data.get("data", data.get("records", [data]))

    log.info(f"JSON ingested: {len(data)} records from {path}")
    return data


# ── Mock API ingestion ────────────────────────────────────────────────────────

def ingest_api(output_path: str = API_OUTPUT_PATH) -> list[dict]:
    """
    In production this would be a requests.get(...) call.
    Here we invoke the mock generator and read back the result.
    """
    # Dynamically import the generator so we don't pollute the module namespace
    import importlib.util
    gen_path = os.path.join(os.path.dirname(output_path), "mock_api_generator.py")

    spec   = importlib.util.spec_from_file_location("mock_api_generator", gen_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    records = module.generate_weather_records(20)

    with open(output_path, "w") as f:
        json.dump(records, f, indent=2)

    log.info(f"API ingested: {len(records)} records (mock), saved to {output_path}")
    return records
