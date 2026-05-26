"""
S3 archive layer.
Uploads raw source files after a successful pipeline run.
Gracefully no-ops if AWS credentials aren't set (dev mode).
"""
from __future__ import annotations

import os
from datetime import datetime

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

from pipelines.config import (
    AWS_ACCESS_KEY_ID, AWS_REGION, AWS_SECRET_ACCESS_KEY, S3_BUCKET, S3_PREFIX
)
from pipelines.logger import get_logger

log = get_logger(__name__)


def _client():
    return boto3.client(
        "s3",
        region_name=AWS_REGION,
        aws_access_key_id=AWS_ACCESS_KEY_ID or None,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY or None,
    )


def archive_file(local_path: str, source_type: str, batch_id: str) -> str | None:
    """
    Upload a raw file to S3.
    Returns the S3 key on success, None if skipped (no credentials / dev mode).
    """
    if not AWS_ACCESS_KEY_ID:
        log.info(f"S3 archive skipped (no credentials) — would upload: {local_path}")
        return f"[dev-mode] s3://{S3_BUCKET}/{_build_key(local_path, source_type, batch_id)}"

    key = _build_key(local_path, source_type, batch_id)
    try:
        _client().upload_file(local_path, S3_BUCKET, key)
        log.info(f"Archived → s3://{S3_BUCKET}/{key}")
        return key
    except NoCredentialsError:
        log.warning("S3 upload skipped — AWS credentials not found")
    except (BotoCoreError, ClientError) as e:
        log.error(f"S3 upload failed: {e}")
    return None


def _build_key(local_path: str, source_type: str, batch_id: str) -> str:
    filename  = os.path.basename(local_path)
    date_part = datetime.utcnow().strftime("%Y/%m/%d")
    return f"{S3_PREFIX}/{source_type}/{date_part}/{batch_id}_{filename}"
