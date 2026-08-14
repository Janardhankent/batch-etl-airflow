"""
Transforms validated orders into an analytics-ready fact table, joined
against the product catalog for category and list-price context.

Rows flagged by validation are quarantined (returned separately) rather
than dropped silently — they're written to a quarantine table downstream
so the pipeline never loses data, it just routes bad rows to a place a
human can review them.
"""
import pandas as pd

from src.validate.validate_orders import ValidationReport


def transform_orders(
    orders: pd.DataFrame,
    products: list[dict],
    validation: ValidationReport,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Returns (clean_orders, quarantined_orders)."""

    products_df = pd.DataFrame(products).rename(columns={"list_price": "catalog_price"})

    quarantined = orders.loc[list(validation.bad_row_indices)].copy()
    quarantined["quarantine_reason"] = "failed_validation"

    clean = orders.drop(index=validation.bad_row_indices).copy()

    # enrich with product catalog
    clean = clean.merge(products_df, left_on="product_sku", right_on="sku", how="left")

    # derived fields
    clean["line_total"] = (clean["qty"] * clean["unit_price"]).round(2)
    clean["order_date"] = pd.to_datetime(clean["order_ts"]).dt.date
    clean["customer_email"] = clean["customer_email"].str.strip().str.lower()
    clean["is_completed"] = clean["status"].eq("completed")

    clean = clean[
        [
            "order_id",
            "customer_email",
            "product_sku",
            "name",
            "category",
            "qty",
            "unit_price",
            "line_total",
            "order_date",
            "status",
            "is_completed",
            "region",
        ]
    ].rename(columns={"name": "product_name"})

    return clean.reset_index(drop=True), quarantined.reset_index(drop=True)
