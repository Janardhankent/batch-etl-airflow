"""
Stages transformed data in S3 as the durable, replayable landing zone
before the warehouse load.

Set LOAD_TARGET=local (default for demo/CI) to write to the local
./data/staged/ folder instead of real S3 — same interface either way, so
swapping to production is just an env var change, not a code change.
"""
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

LOCAL_STAGE_DIR = Path(__file__).resolve().parents[2] / "data" / "staged"


def stage_to_s3(df: pd.DataFrame, table_name: str, bucket: str | None = None) -> str:
    """Writes df as partitioned parquet and returns the destination path/URI."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
    key = f"{table_name}/dt={datetime.now(timezone.utc):%Y-%m-%d}/{table_name}_{ts}.parquet"

    target = os.getenv("LOAD_TARGET", "local")

    if target == "s3":
        import boto3  # imported lazily so local/CI runs don't need boto3+creds configured

        bucket = bucket or os.environ["S3_BUCKET"]
        s3 = boto3.client("s3")
        buf_path = LOCAL_STAGE_DIR / "_tmp.parquet"
        buf_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(buf_path, index=False)
        s3.upload_file(str(buf_path), bucket, key)
        buf_path.unlink()
        uri = f"s3://{bucket}/{key}"
        logger.info("Staged %d rows to %s", len(df), uri)
        return uri

    # local dry-run mode
    dest = LOCAL_STAGE_DIR / key
    dest.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(dest, index=False)
    logger.info("Staged %d rows to local path %s (LOAD_TARGET=local)", len(df), dest)
    return str(dest)
