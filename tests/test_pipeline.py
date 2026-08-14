import json
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.extract.extract_orders import extract_orders
from src.load.load_s3 import stage_to_s3
from src.load.load_snowflake import load_quarantine, load_to_snowflake
from src.transform.transform_orders import transform_orders
from src.validate.validate_orders import validate_orders

SAMPLE_ORDERS = ROOT / "data" / "sample" / "orders_raw.csv"
SAMPLE_PRODUCTS = ROOT / "data" / "sample" / "products_api_fixture.json"


@pytest.fixture
def orders_df():
    return extract_orders(SAMPLE_ORDERS)


@pytest.fixture
def products():
    with open(SAMPLE_PRODUCTS) as f:
        return json.load(f)


def test_extract_orders_reads_all_rows(orders_df):
    # sample file has 11 lines incl. one intentional exact duplicate
    assert len(orders_df) == 11
    assert "order_id" in orders_df.columns


def test_validate_flags_known_issues(orders_df, products):
    known_skus = {p["sku"] for p in products}
    report = validate_orders(orders_df, known_skus)

    assert not report.is_clean
    # missing email, non-positive qty, zero price, unknown sku, duplicate id
    assert len(report.issues) == 5
    assert len(report.bad_row_indices) >= 4


def test_transform_quarantines_bad_rows_and_keeps_clean_ones(orders_df, products):
    known_skus = {p["sku"] for p in products}
    report = validate_orders(orders_df, known_skus)
    clean, quarantined = transform_orders(orders_df, products, report)

    assert len(clean) + len(quarantined) <= len(orders_df)  # exact dup collapses
    assert len(quarantined) > 0
    assert "line_total" in clean.columns
    assert (clean["qty"] > 0).all()
    assert clean["customer_email"].notna().all()


def test_transform_computes_line_total_correctly(orders_df, products):
    known_skus = {p["sku"] for p in products}
    report = validate_orders(orders_df, known_skus)
    clean, _ = transform_orders(orders_df, products, report)

    row = clean[clean["order_id"] == 1002].iloc[0]
    assert row["line_total"] == pytest.approx(49.50)


def test_load_pipeline_end_to_end(tmp_path, monkeypatch, orders_df, products):
    # redirect local warehouse + stage paths into a tmp dir for test isolation
    import src.load.load_s3 as s3mod
    import src.load.load_snowflake as sfmod

    monkeypatch.setattr(s3mod, "LOCAL_STAGE_DIR", tmp_path / "staged")
    monkeypatch.setattr(sfmod, "LOCAL_DB_PATH", tmp_path / "warehouse.db")
    monkeypatch.setenv("LOAD_TARGET", "local")

    known_skus = {p["sku"] for p in products}
    report = validate_orders(orders_df, known_skus)
    clean, quarantined = transform_orders(orders_df, products, report)

    staged_path = stage_to_s3(clean, table_name="fct_orders")
    assert Path(staged_path).exists()

    loaded = load_to_snowflake(clean, table_name="fct_orders")
    assert loaded == len(clean)

    q_loaded = load_quarantine(quarantined, table_name="quarantine_orders")
    assert q_loaded == len(quarantined)

    result = pd.read_sql("SELECT COUNT(*) as n FROM fct_orders", __import__("sqlite3").connect(tmp_path / "warehouse.db"))
    assert result["n"].iloc[0] == len(clean)


def test_load_is_idempotent_on_rerun(tmp_path, monkeypatch, orders_df, products):
    import src.load.load_snowflake as sfmod

    monkeypatch.setattr(sfmod, "LOCAL_DB_PATH", tmp_path / "warehouse.db")

    known_skus = {p["sku"] for p in products}
    report = validate_orders(orders_df, known_skus)
    clean, _ = transform_orders(orders_df, products, report)

    load_to_snowflake(clean, table_name="fct_orders")
    load_to_snowflake(clean, table_name="fct_orders")  # rerun same batch

    with __import__("sqlite3").connect(tmp_path / "warehouse.db") as conn:
        result = pd.read_sql("SELECT COUNT(*) as n FROM fct_orders", conn)
    assert result["n"].iloc[0] == len(clean)  # not doubled
