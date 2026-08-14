"""
Extracts raw order records from the upstream "source system" CSV drop.

In production this would point at a file landed by an upstream system
(e.g. an SFTP drop, or a file synced into S3 by another team). For local
runs / CI, it defaults to the bundled sample file.
"""
from pathlib import Path

import pandas as pd

DEFAULT_SOURCE_PATH = Path(__file__).resolve().parents[2] / "data" / "sample" / "orders_raw.csv"


def extract_orders(source_path: str | Path = DEFAULT_SOURCE_PATH) -> pd.DataFrame:
    """Read the raw orders CSV into a DataFrame, preserving all columns as-is.

    No cleaning happens here — extract stays dumb and literal so that raw
    data quality issues are visible to the validation stage, not silently
    fixed on the way in.
    """
    source_path = Path(source_path)
    if not source_path.exists():
        raise FileNotFoundError(f"Orders source not found at {source_path}")

    df = pd.read_csv(source_path, dtype={"order_id": "Int64"})
    df["_source_file"] = source_path.name
    return df


if __name__ == "__main__":
    frame = extract_orders()
    print(f"Extracted {len(frame)} raw order rows")
    print(frame.head())
