"""
scripts/inspect_competitors.py
================================
Standalone async script: fetches Digiseller product data for two known
competitor Xbox key listings on Plati.market and saves the raw JSON.

Purpose: Discover the exact category_id / subcategory_id values used for
         Xbox US digital keys so we can replicate them in our listings.

Usage:
    python scripts/inspect_competitors.py

Output:
    data/competitor_samples/5957900.json
    data/competitor_samples/5997931.json

Requires: httpx (pip install httpx)
No auth required — this is a public read endpoint.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import httpx

PRODUCTS_TO_CHECK = [5957900, 5997931]
OUTPUT_DIR = Path(__file__).resolve().parent.parent / "data" / "competitor_samples"
BASE_URL = "https://api.digiseller.ru/api/products/{id}/data"
PARAMS = {"currency": "USD", "lang": "en-US"}


def _extract_price_usd(product: dict) -> float | str | None:
    """Extract USD price from Digiseller's dict-based prices structure."""
    prices = product.get("prices")
    if isinstance(prices, dict):
        for bucket in ("default", "initial"):
            bucket_obj = prices.get(bucket)
            if isinstance(bucket_obj, dict) and bucket_obj.get("USD") is not None:
                return bucket_obj["USD"]
        if prices.get("USD") is not None:
            return prices["USD"]
    elif isinstance(prices, list) and prices:
        first = prices[0]
        if isinstance(first, dict) and first.get("price") is not None:
            return first["price"]

    if product.get("price_usd") is not None:
        return product["price_usd"]
    if str(product.get("currency") or "").upper() == "USD":
        return product.get("price")
    return None


def _extract_summary(data: dict) -> dict:
    """Pull exact fields matching Digiseller's /api/products/{id}/data schema."""
    product = data.get("product", data)
    stats = product.get("statistics") if isinstance(product.get("statistics"), dict) else {}
    seller = product.get("seller") if isinstance(product.get("seller"), dict) else {}
    breadcrumbs = product.get("breadcrumbs") if isinstance(product.get("breadcrumbs"), list) else []

    good_reviews = stats.get("good_reviews")
    bad_reviews = stats.get("bad_reviews")
    reviews_total = (
        (good_reviews or 0) + (bad_reviews or 0)
        if good_reviews is not None or bad_reviews is not None
        else None
    )

    return {
        "product_id": product.get("id"),
        "title": product.get("name") or product.get("title"),
        "category_id": product.get("category_id"),
        "section_id": product.get("section_id"),
        "breadcrumbs": breadcrumbs,
        "price_usd": _extract_price_usd(product),
        "currency": product.get("currency"),
        "sales": stats.get("sales"),
        "refunds": stats.get("refunds"),
        "good_reviews": good_reviews,
        "bad_reviews": bad_reviews,
        "reviews_total": reviews_total,
        "seller_id": seller.get("id") or product.get("seller_id"),
        "seller_name": seller.get("name"),
        "is_available": product.get("is_available"),
        "type": product.get("type"),
        "collection": product.get("collection"),
        "description_preview": (product.get("info") or "")[:300] if product.get("info") else None,
    }


async def fetch_product(client: httpx.AsyncClient, product_id: int) -> dict:
    """Fetch and return the full JSON response for a Digiseller product."""
    url = BASE_URL.format(id=product_id)
    print(f"[→] GET {url}")
    response = await client.get(url, params=PARAMS, timeout=30.0)
    response.raise_for_status()
    return response.json()


async def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    async with httpx.AsyncClient(
        headers={
            "Accept": "application/json",
            "User-Agent": "PlatiArbitrageBot/1.0 (inspector)",
        },
        follow_redirects=True,
    ) as client:
        for product_id in PRODUCTS_TO_CHECK:
            try:
                data = await fetch_product(client, product_id)

                # Save full raw response
                out_path = OUTPUT_DIR / f"{product_id}.json"
                out_path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
                print(f"[✓] Saved full response → {out_path}")

                # Print the summary fields we need
                summary = _extract_summary(data)
                print(f"\n{'='*60}")
                print(f"  Product ID   : {summary['product_id']}")
                print(f"  Title        : {summary['title']}")
                print(f"  Category ID  : {summary['category_id']}")
                print(f"  Section ID   : {summary['section_id']}")
                print(f"  Breadcrumbs  : {summary['breadcrumbs']}")
                print(f"  Price USD    : {summary['price_usd']} ({summary['currency']})")
                print(f"  Sales        : {summary['sales']} (refunds: {summary['refunds']})")
                print(f"  Reviews      : +{summary['good_reviews']} / -{summary['bad_reviews']} (total: {summary['reviews_total']})")
                print(f"  Seller       : {summary['seller_id']} ({summary['seller_name']})")
                print(f"  Available    : {summary['is_available']} (type={summary['type']}, collection={summary['collection']})")
                print(f"{'='*60}\n")

            except httpx.HTTPStatusError as exc:
                print(f"[✗] HTTP {exc.response.status_code} for product {product_id}: {exc}")
            except httpx.RequestError as exc:
                print(f"[✗] Request error for product {product_id}: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
