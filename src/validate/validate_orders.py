"""
Data quality checks for the orders extract.

Each check returns a list of human-readable issue strings for the rows it
flags. Nothing here mutates data — validation only observes and reports.
Downstream transform decides what to do about flagged rows (fix, drop, or
quarantine), keeping the "what's wrong" and "what do we do about it"
concerns separate.
"""
from dataclasses import dataclass, field

import pandas as pd


@dataclass
class ValidationReport:
    total_rows: int
    issues: list[str] = field(default_factory=list)
    bad_row_indices: set[int] = field(default_factory=set)

    @property
    def is_clean(self) -> bool:
        return not self.issues

    def summary(self) -> str:
        lines = [f"Validated {self.total_rows} rows — {len(self.bad_row_indices)} flagged."]
        lines.extend(f"  - {issue}" for issue in self.issues)
        return "\n".join(lines)


def validate_orders(df: pd.DataFrame, known_skus: set[str]) -> ValidationReport:
    report = ValidationReport(total_rows=len(df))

    # 1. Required fields present
    missing_email = df[df["customer_email"].isna() | (df["customer_email"] == "")]
    if len(missing_email):
        report.issues.append(f"{len(missing_email)} row(s) missing customer_email")
        report.bad_row_indices.update(missing_email.index)

    # 2. Quantity must be a positive integer
    bad_qty = df[df["qty"] <= 0]
    if len(bad_qty):
        report.issues.append(f"{len(bad_qty)} row(s) with non-positive qty")
        report.bad_row_indices.update(bad_qty.index)

    # 3. Unit price must be greater than zero
    bad_price = df[df["unit_price"] <= 0]
    if len(bad_price):
        report.issues.append(f"{len(bad_price)} row(s) with zero/negative unit_price")
        report.bad_row_indices.update(bad_price.index)

    # 4. Referential integrity — every SKU must exist in the product catalog
    unknown_sku = df[~df["product_sku"].isin(known_skus)]
    if len(unknown_sku):
        skus = sorted(unknown_sku["product_sku"].unique())
        report.issues.append(f"{len(unknown_sku)} row(s) reference unknown SKU(s): {skus}")
        report.bad_row_indices.update(unknown_sku.index)

    # 5. Duplicate order_id — same order landed twice in the source drop
    dupes = df[df.duplicated(subset="order_id", keep="first")]
    if len(dupes):
        report.issues.append(f"{len(dupes)} duplicate order_id row(s): {sorted(dupes['order_id'].tolist())}")
        report.bad_row_indices.update(dupes.index)

    return report
