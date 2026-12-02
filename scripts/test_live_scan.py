"""
scripts/test_live_scan.py
=========================
Read-only live verification script for Module A (XboxCatalogClient + PlatiAnalyzer).
Performs ZERO database writes and ZERO mutations.

Tests:
  1. Fetches 5 live Xbox US deals via Microsoft Reco V8.0 + DisplayCatalog v7.0.
  2. Searches Plati.market / Digiseller live for:
       - "EA SPORTS FC 27 Xbox"
       - "Grand Theft Auto VI Xbox"
     Prints the Top 5 cheapest valid key competitors across all sellers and
     reports how many non-key / account / foreign-region listings were filtered out.

Usage:
    python scripts/test_live_scan.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import httpx
from loguru import logger

# Ensure project root is importable when invoked as `python scripts/test_live_scan.py`
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

LIVE_PLATI_QUERIES = [
    ("EA SPORTS FC 27 Xbox", None, False),
    ("Grand Theft Auto VI: Ultimate Edition", "Ultimate", True),
    ("Destiny 2: The Collection", "Standard", True),
]


async def run_live_check() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    # Keep console output focused on live verification results
    logger.remove()
    logger.add(sys.stderr, level="WARNING")

    async with httpx.AsyncClient(
        headers={
            "Accept": "application/json",
            "User-Agent": "PlatiArbitrageLiveVerifier/1.0",
        },
        follow_redirects=True,
    ) as client:
        # 1. Live Xbox US Deals via Xbox Browse + DisplayCatalog
        print("=" * 72)
        print("1) XBOX US LIVE DEALS (Xbox Store Browse + DisplayCatalog v7.0)")
        print("=" * 72)

        xbox_client = XboxCatalogClient(client, max_items_per_list=25, batch_size=20, min_delay_s=0.2)
        deal_ids = await xbox_client.fetch_reco_product_ids("Deal")
        deals = await xbox_client.fetch_products_by_ids(deal_ids[:20])
        active_deals = [g for g in deals if g.is_on_sale][:5]

        print(f"Deal IDs fetched: {len(deal_ids)} | Giftable paid deals shown: {len(active_deals)}")
        for idx, game in enumerate(active_deals, start=1):
            end_str = game.sale_end_at.isoformat() if game.sale_end_at else "N/A"
            print(
                f"  {idx}. [{game.product_id}] {game.title} "
                f"(Edition={game.edition}) | List=${game.us_list_price_usd} "
                f"-> Sale=${game.us_sale_price_usd} | Ends={end_str}"
            )

        # 2. Live Plati / Digiseller Competitor Searches
        print("\n" + "=" * 72)
        print("2) PLATI.MARKET LIVE COMPETITOR SCAN (Digital Keys ONLY)")
        print("=" * 72)

        analyzer = PlatiAnalyzer(
            client,
            search_rows=40,
            max_detail_fetches=25,
            top_n=5,
            min_delay_s=0.2,
        )

        for query, target_edition, match_edition in LIVE_PLATI_QUERIES:
            print(f"\n--- Query: {query!r} (edition={target_edition}) ---")
            competitors, stats = await analyzer.find_key_competitors_with_stats(
                query,
                edition=target_edition,
                match_edition=match_edition,
            )
            print(
                f"Raw results: {stats.raw_candidates} | "
                f"Filtered out (non-key/account/region/etc.): {stats.total_filtered_out} "
                f"(prefilter={stats.prefilter_rejected}, detail={stats.detail_rejected}) | "
                f"Detail fetched: {stats.detail_fetched} | "
                f"Valid key listings: {stats.valid_total}"
            )
            if stats.rejection_reasons:
                reasons_fmt = ", ".join(f"{k}={v}" for k, v in stats.rejection_reasons.most_common())
                print(f"Rejection breakdown: {reasons_fmt}")

            if not competitors:
                print("  No valid digital key competitors matched.")
                continue

            print("Top 5 cheapest valid key competitors:")
            for rank, item in enumerate(competitors, start=1):
                print(
                    f"  #{rank} | Seller: {item.seller_name or 'N/A'} | "
                    f"Product ID: {item.product_id} | "
                    f"Price USD: ${item.price_usd} | "
                    f"Sales: {item.sales_count} | "
                    f"Title: {item.title}"
                )


if __name__ == "__main__":
    asyncio.run(run_live_check())
