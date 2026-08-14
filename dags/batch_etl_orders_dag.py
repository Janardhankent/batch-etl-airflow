"""
Batch ETL Pipeline: Orders

Extracts orders (CSV drop) and product catalog (REST API), validates data
quality, transforms into an analytics-ready fact table, stages the result
in S3, and idempotently merges it into Snowflake. Failed rows are routed
to a quarantine table instead of dropped.

Schedule: daily at 03:00 UTC, after the upstream source system's nightly
export is expected to have landed.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["janardhanreddydondeti@gmail.com"],
}


@dag(
    dag_id="batch_etl_orders",
    description="Extract, validate, transform, and load daily order data into the warehouse.",
    schedule="0 3 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["etl", "orders", "batch"],
)
def batch_etl_orders():

    @task
    def extract_orders_task() -> dict:
        from src.extract.extract_orders import extract_orders

        df = extract_orders()
        logger.info("Extracted %d raw order rows", len(df))
        return df.to_json(orient="split")

    @task
    def extract_products_task() -> list[dict]:
        from src.extract.extract_products import extract_products

        products = extract_products()
        logger.info("Extracted %d products", len(products))
        return products

    @task
    def validate_task(orders_json: str, products: list[dict]) -> dict:
        import pandas as pd

        from src.validate.validate_orders import validate_orders

        orders = pd.read_json(orders_json, orient="split")
        known_skus = {p["sku"] for p in products}
        report = validate_orders(orders, known_skus)

        logger.info(report.summary())
        if len(report.bad_row_indices) / max(len(orders), 1) > 0.5:
            # circuit breaker: if more than half the batch is bad, something
            # upstream is broken — fail loudly instead of loading garbage
            raise ValueError(
                f"Validation failure rate too high ({len(report.bad_row_indices)}/{len(orders)} rows) "
                "— aborting load, investigate upstream source."
            )

        return {
            "orders_json": orders_json,
            "bad_row_indices": list(report.bad_row_indices),
        }

    @task
    def transform_task(validation_result: dict, products: list[dict]) -> dict:
        import pandas as pd

        from src.transform.transform_orders import transform_orders
        from src.validate.validate_orders import ValidationReport

        orders = pd.read_json(validation_result["orders_json"], orient="split")
        report = ValidationReport(
            total_rows=len(orders),
            bad_row_indices=set(validation_result["bad_row_indices"]),
        )
        clean, quarantined = transform_orders(orders, products, report)
        return {
            "clean_json": clean.to_json(orient="split"),
            "quarantined_json": quarantined.to_json(orient="split"),
        }

    @task
    def stage_to_s3_task(transformed: dict) -> str:
        import pandas as pd

        from src.load.load_s3 import stage_to_s3

        clean = pd.read_json(transformed["clean_json"], orient="split")
        uri = stage_to_s3(clean, table_name="fct_orders")
        logger.info("Staged clean batch to %s", uri)
        return transformed["clean_json"]  # pass through

    @task
    def load_to_warehouse_task(clean_json: str) -> int:
        import pandas as pd

        from src.load.load_snowflake import load_to_snowflake

        clean = pd.read_json(clean_json, orient="split")
        return load_to_snowflake(clean, table_name="fct_orders")

    @task
    def load_quarantine_task(transformed: dict) -> int:
        import pandas as pd

        from src.load.load_snowflake import load_quarantine

        quarantined = pd.read_json(transformed["quarantined_json"], orient="split")
        return load_quarantine(quarantined, table_name="quarantine_orders")

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def summarize_run(loaded_count: int, quarantined_count: int) -> None:
        logger.info(
            "Run complete — loaded %d clean rows, quarantined %d rows for review",
            loaded_count,
            quarantined_count,
        )

    orders_json = extract_orders_task()
    products = extract_products_task()
    validated = validate_task(orders_json, products)
    transformed = transform_task(validated, products)

    staged_json = stage_to_s3_task(transformed)
    loaded = load_to_warehouse_task(staged_json)
    quarantined_loaded = load_quarantine_task(transformed)

    summarize_run(loaded, quarantined_loaded)


batch_etl_orders()
