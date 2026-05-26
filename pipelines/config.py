"""
Central config — all env vars and constants live here.
Loaded once at import time; use os.getenv with sensible defaults.
"""
import os
from dataclasses import dataclass


# ── Database ──────────────────────────────────────────────────────────────────
DB_HOST     = os.getenv("POSTGRES_HOST", "postgres")
DB_PORT     = int(os.getenv("POSTGRES_PORT", 5432))
DB_NAME     = os.getenv("POSTGRES_DB", "dataforge")
DB_USER     = os.getenv("POSTGRES_USER", "dataforge")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "dataforge123")
DB_SCHEMA   = "dataforge"

DATABASE_URL = (
    f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# ── AWS S3 ────────────────────────────────────────────────────────────────────
AWS_ACCESS_KEY_ID     = os.getenv("AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "")
AWS_REGION            = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET             = os.getenv("S3_BUCKET", "dataforge-etl-archive")
S3_PREFIX             = "raw"              # s3://bucket/raw/<source>/<file>

# ── Data paths ────────────────────────────────────────────────────────────────
BASE_DIR      = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_RAW      = os.path.join(BASE_DIR, "data", "raw")
DATA_PROCESSED = os.path.join(BASE_DIR, "data", "processed")
DATA_ARCHIVE  = os.path.join(BASE_DIR, "data", "archive")

# ── Pipeline defaults ─────────────────────────────────────────────────────────
BATCH_SIZE      = int(os.getenv("BATCH_SIZE", 500))
MAX_RETRIES     = 3
RETRY_DELAY_SEC = 5

# ── Source file paths ─────────────────────────────────────────────────────────
CSV_SOURCE_PATH  = os.path.join(DATA_RAW, "csv", "sales_2024.csv")
JSON_SOURCE_PATH = os.path.join(DATA_RAW, "json", "user_events_2024.json")
API_OUTPUT_PATH  = os.path.join(DATA_RAW, "api", "weather_mock.json")


@dataclass
class SourceType:
    CSV  = "csv"
    JSON = "json"
    API  = "api"
