"""
Runs the full pipeline once, outside of Airflow, against local sample
data — no Docker, no cloud credentials required.

    python run_local_demo.py

This is meant as a fast way to see the pipeline work end-to-end. For the
real orchestrated version (retries, scheduling, alerting, quarantine
routing as a DAG), see dags/batch_etl_orders_dag.py + docker-compose.yml.
"""
import logging

from src.extract.extract_orders import extract_orders
from src.extract.extract_products import extract_products
from src.load.load_s3 import stage_to_s3
from src.load.load_snowflake import load_quarantine, load_to_snowflake
from src.transform.transform_orders import transform_orders
from src.validate.validate_orders import validate_orders

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")


def main():
    print("\n== 1. EXTRACT ==")
    orders = extract_orders()
    products = extract_products()
    print(f"  orders: {len(orders)} rows | products: {len(products)} SKUs")

    print("\n== 2. VALIDATE ==")
    known_skus = {p["sku"] for p in products}
    report = validate_orders(orders, known_skus)
    print(report.summary())

    print("\n== 3. TRANSFORM ==")
    clean, quarantined = transform_orders(orders, products, report)
    print(f"  clean rows: {len(clean)} | quarantined rows: {len(quarantined)}")

    print("\n== 4. LOAD (stage to S3-equivalent) ==")
    staged_path = stage_to_s3(clean, table_name="fct_orders")
    print(f"  staged at: {staged_path}")

    print("\n== 5. LOAD (merge into warehouse) ==")
    loaded = load_to_snowflake(clean, table_name="fct_orders")
    q_loaded = load_quarantine(quarantined, table_name="quarantine_orders")
    print(f"  loaded {loaded} clean rows, {q_loaded} quarantined rows")

    print("\n== DONE ==")
    print("  clean fact table preview:")
    print(clean.head(5).to_string(index=False))


if __name__ == "__main__":
    main()
