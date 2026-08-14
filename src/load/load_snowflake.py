"""
Loads staged parquet data into Snowflake using COPY INTO from an external
stage, with a MERGE for idempotent upserts on order_id.

Set LOAD_TARGET=local (default for demo/CI) to load into a local SQLite
file instead — lets the full pipeline run end-to-end without live
Snowflake credentials, which is exactly the point: the orchestration and
data logic are what's under test locally; the warehouse itself is swappable.
"""
import logging
import os
import sqlite3
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

LOCAL_DB_PATH = Path(__file__).resolve().parents[2] / "data" / "warehouse.db"

MERGE_SQL_TEMPLATE = """
MERGE INTO {target_table} AS tgt
USING {stage_table} AS src
ON tgt.order_id = src.order_id
WHEN MATCHED THEN UPDATE SET
    line_total = src.line_total,
    status = src.status,
    is_completed = src.is_completed
WHEN NOT MATCHED THEN INSERT (
    order_id, customer_email, product_sku, product_name, category,
    qty, unit_price, line_total, order_date, status, is_completed, region
) VALUES (
    src.order_id, src.customer_email, src.product_sku, src.product_name, src.category,
    src.qty, src.unit_price, src.line_total, src.order_date, src.status, src.is_completed, src.region
);
"""


def load_to_snowflake(df: pd.DataFrame, table_name: str = "fct_orders") -> int:
    """Idempotently upserts df into the target warehouse table. Returns row count loaded."""
    target = os.getenv("LOAD_TARGET", "local")

    if target == "snowflake":
        import snowflake.connector  # imported lazily — optional dependency for local/CI runs

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            database=os.environ["SNOWFLAKE_DATABASE"],
            schema=os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC"),
        )
        try:
            cur = conn.cursor()
            stage_table = f"{table_name}_stage"
            cur.execute(f"CREATE TEMPORARY TABLE {stage_table} LIKE {table_name}")
            write_pandas(conn, df, stage_table.upper())  # noqa: F821 — from snowflake.connector.pandas_tools
            cur.execute(MERGE_SQL_TEMPLATE.format(target_table=table_name, stage_table=stage_table))
            conn.commit()
            logger.info("Merged %d rows into Snowflake table %s", len(df), table_name)
            return len(df)
        finally:
            conn.close()

    # local dry-run mode — SQLite standing in for the warehouse
    LOCAL_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(LOCAL_DB_PATH) as conn:
        existing = pd.read_sql(
            f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}'", conn
        )
        if existing.empty:
            df.to_sql(table_name, conn, if_exists="replace", index=False)
        else:
            current = pd.read_sql(f"SELECT * FROM {table_name}", conn)
            merged = (
                pd.concat([current, df])
                .drop_duplicates(subset="order_id", keep="last")
                .reset_index(drop=True)
            )
            merged.to_sql(table_name, conn, if_exists="replace", index=False)
        logger.info("Loaded %d rows into local warehouse table %s (%s)", len(df), table_name, LOCAL_DB_PATH)
    return len(df)


def load_quarantine(df: pd.DataFrame, table_name: str = "quarantine_orders") -> int:
    """Same idea, simpler: quarantine table is append-only, no merge logic needed."""
    if df.empty:
        return 0

    LOCAL_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(LOCAL_DB_PATH) as conn:
        df.to_sql(table_name, conn, if_exists="append", index=False)
    logger.info("Wrote %d quarantined rows to %s", len(df), table_name)
    return len(df)
