"""
Extracts the product catalog from an upstream REST API.

Falls back to a bundled local fixture when the API is unreachable (offline
CI runners, local dev without network access, or a flaky third-party
endpoint) — the fallback is logged loudly so it's never silently masking a
real outage in a scheduled production run.
"""
import json
import logging
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

DEFAULT_API_URL = "https://fakestoreapi.com/products"
FIXTURE_PATH = Path(__file__).resolve().parents[2] / "data" / "sample" / "products_api_fixture.json"


def _normalize(records: list[dict]) -> list[dict]:
    """Map heterogeneous upstream shapes into our internal product schema."""
    normalized = []
    for r in records:
        normalized.append(
            {
                "sku": r.get("sku") or f"SKU-{r.get('id')}",
                "name": r.get("name") or r.get("title"),
                "category": r.get("category"),
                "list_price": float(r.get("list_price") or r.get("price") or 0),
            }
        )
    return normalized


def extract_products(api_url: str = DEFAULT_API_URL, timeout: int = 10) -> list[dict]:
    try:
        resp = requests.get(api_url, timeout=timeout)
        resp.raise_for_status()
        return _normalize(resp.json())
    except (requests.RequestException, ValueError) as exc:
        logger.warning("Product API unreachable (%s) — falling back to local fixture", exc)
        with open(FIXTURE_PATH) as f:
            return _normalize(json.load(f))


if __name__ == "__main__":
    products = extract_products()
    print(f"Extracted {len(products)} products")
    for p in products:
        print(p)
