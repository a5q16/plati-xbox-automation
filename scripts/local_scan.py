"""
scripts/local_scan.py
=====================
Dedicated local full-catalog Xbox -> Plati.market scanner CLI.

Designed to run on the admin's Windows PC whenever hunting for new deals,
complementing the fast 24/7 Vercel portal/repricer/expiry-guard runtime:
  - Connects directly to the same PostgreSQL (Supabase) / SQLite DATABASE_URL
    configured in ``.env``.
  - Initializes an ``aiogram.Bot`` instance purely for outbound Deal Cards and
    pause alerts to ``TELEGRAM_ADMIN_ID`` WITHOUT starting Telegram polling
    (zero conflict with Vercel's active Telegram webhook).
  - Runs an unrestricted full-accuracy scan:
      * Xbox US Store ``TopPaid`` + ``Deals`` (up to 200 per list, 400 combined)
      * Pre-filters ``us_list_price_usd >= $14.99``
      * Sorts candidates by dollar discount descending (``list - sale``)
      * Evaluates up to ``max_games_per_cycle=100`` games with no 40s timeout
      * Searches Plati.market with ``search_rows=500`` sorted by USD price asc
      * Prints live progress in the terminal and sends Deal Cards immediately

Usage:
    python scripts/local_scan.py
    python scripts/local_scan.py --max-games 100 --min-list-price 14.99
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from contextlib import AbstractAsyncContextManager
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlsplit, urlunsplit

import httpx
from aiogram import Bot
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _bootstrap_dotenv_if_needed() -> None:
    """Load PROJECT_ROOT/.env into os.environ when invoked outside PROJECT_ROOT."""
    if Path(".env").is_file():
        return
    env_path = PROJECT_ROOT / ".env"
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        key = k.strip()
        val = v.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, val)


_bootstrap_dotenv_if_needed()

from src.core.config import settings
from src.db.models import OpportunityStatus, XboxGame
from src.db.session import engine, get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.scanner_service import (
    SCAN_LOCK_BUSY_MESSAGE,
    ScanResult,
    ScannerService,
    _discount_usd,
    is_panic_stopped,
    release_scan_lease,
)
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
from src.modules.telegram_bot.deal_cards import pause_listings_from_alerts, send_deal_card

SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

DEFAULT_LOCAL_MAX_GAMES = 100
DEFAULT_LOCAL_MIN_LIST_PRICE_USD = Decimal("14.99")
DEFAULT_LOCAL_SEARCH_ROWS = 80
DEFAULT_LOCAL_MAX_ITEMS_PER_LIST = 200
DEFAULT_LOCAL_CATALOG_MAX_ITEMS = 400
DEFAULT_LOCAL_LEASE_SECONDS = 600


def _mask_database_url(database_url: str) -> str:
    """Mask userinfo credentials before printing DATABASE_URL target in terminal."""
    raw = (database_url or "").strip()
    if not raw or raw.lower().startswith("sqlite"):
        return raw or "sqlite"
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return "postgresql"
    host = parsed.hostname or "?"
    port = f":{parsed.port}" if parsed.port else ""
    netloc = f"***@{host}{port}" if (parsed.username or parsed.password) else f"{host}{port}"
    return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))


def _format_money(val: Any) -> str:
    if val is None:
        return "N/A"
    return f"${Decimal(str(val)):.2f}"


async def run_local_scan(
    *,
    max_games_per_cycle: int = DEFAULT_LOCAL_MAX_GAMES,
    min_list_price_usd: Decimal = DEFAULT_LOCAL_MIN_LIST_PRICE_USD,
    search_rows: int = DEFAULT_LOCAL_SEARCH_ROWS,
    recheck_cooldown_hours: int = 0,
    force_refresh_catalog: bool = True,
    session_factory: Optional[SessionFactory] = None,
    bot: Optional[Any] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    scanner_service: Optional[ScannerService] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    admin_id: Optional[int] = None,
    skip_init_db: bool = False,
) -> ScanResult:
    """
    Execute a full-catalog Xbox US + Plati scan from the local machine, printing
    live terminal progress and pushing Deal Cards directly to ``TELEGRAM_ADMIN_ID``
    without polling.
    """
    sf: SessionFactory = session_factory if session_factory is not None else get_session
    target_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID
    if target_admin <= 0:
        raise ValueError("TELEGRAM_ADMIN_ID must be configured (> 0) in .env")

    owns_bot = bot is None
    if owns_bot:
        token = (settings.TELEGRAM_BOT_TOKEN or "").strip()
        if not token:
            raise ValueError("TELEGRAM_BOT_TOKEN must be configured in .env")
        bot_inst: Any = Bot(token=token)
    else:
        bot_inst = bot

    if not skip_init_db and session_factory is None:
        await init_db()

    db_raw = (settings.DATABASE_URL or "").strip()
    db_label = _mask_database_url(db_raw)
    mode_label = "DRY_RUN (simulation)" if settings.DRY_RUN else "LIVE"
    if db_raw.lower().startswith("sqlite"):
        print("!" * 74, flush=True)
        print("  ⚠️  WARNING: DATABASE_URL points to local SQLite!", flush=True)
        print(
            "  Local scan results WILL NOT sync with Vercel or Supabase!",
            flush=True,
        )
        print(
            "  Set DATABASE_URL to your Supabase PostgreSQL URI in .env to sync.",
            flush=True,
        )
        print("!" * 74, flush=True)
    print("=" * 74, flush=True)
    print("  Plati Arbitrage — Local Full-Catalog Scanner", flush=True)
    print(f"  DB: {db_label} | Mode: {mode_label} | Admin ID: {target_admin}", flush=True)
    print(
        f"  Config: TopPaid+Deals | max_games={max_games_per_cycle} | "
        f"min_list_price>=${min_list_price_usd:.2f} | sort=$discount_desc | "
        f"search_rows={search_rows}",
        flush=True,
    )
    print("=" * 74, flush=True)

    owns_http = http_client is None
    client_http = http_client or httpx.AsyncClient(
        timeout=30.0,
        follow_redirects=True,
        headers={"User-Agent": "PlatiLocalFullScanner/1.0"},
    )

    sent_opp_ids: set[int] = set()
    sent_cards = 0
    started_mono = time.monotonic()

    try:
        if digiseller_client is not None:
            digi_client = digiseller_client
        else:
            async def _panic_checker() -> bool:
                async with sf() as session:
                    return await is_panic_stopped(session)

            auth = DigisellerAuth(
                settings.DIGISELLER_SELLER_ID,
                settings.DIGISELLER_API_KEY,
            )
            digi_client = DigisellerClient(auth, client_http, panic_checker=_panic_checker)

        if scanner_service is not None:
            scanner = scanner_service
        else:
            xbox_catalog = XboxCatalogClient(
                client_http,
                max_items_per_list=DEFAULT_LOCAL_MAX_ITEMS_PER_LIST,
                batch_size=20,
                max_concurrency=8,
                min_delay_s=0.05,
                max_retries=2,
                timeout_s=15.0,
            )
            plati_analyzer = PlatiAnalyzer(
                client_http,
                search_rows=search_rows,
                max_detail_fetches=12,
                early_exit_target=5,
                top_n=5,
                max_concurrency=3,
                min_delay_s=0.25,
                max_retries=2,
                timeout_s=15.0,
            )
            scanner = ScannerService(
                xbox_catalog=xbox_catalog,
                plati_analyzer=plati_analyzer,
                min_competitor_sales=5,
                max_games_per_cycle=max_games_per_cycle,
                recheck_cooldown_hours=recheck_cooldown_hours,
                catalog_deals_only=False,
                catalog_max_items=DEFAULT_LOCAL_CATALOG_MAX_ITEMS,
                min_list_price_usd=min_list_price_usd,
                sort_by="discount_usd",
                digiseller_client=digi_client,
                fetch_live_store=True,
            )

        async def _on_progress(event_data: dict[str, Any]) -> None:
            nonlocal sent_cards
            event = event_data.get("event")
            if event == "catalog_ready":
                source = "DB cache" if event_data.get("used_cache") else "Xbox US Store (TopPaid + Deals)"
                print(
                    f"[1/4] Catalog ready from {source}: "
                    f"{event_data.get('games_count', 0)} games fetched "
                    f"({event_data.get('giftable_count', 0)} giftable, "
                    f"{event_data.get('upserted_count', 0)} upserted)",
                    flush=True,
                )
            elif event == "expiry_guard":
                pauses = int(event_data.get("pause_alerts_count", 0))
                print(
                    f"[2/4] Expiry & Margin Guard checked active listings: {pauses} alert(s)",
                    flush=True,
                )
            elif event == "candidates_selected":
                print(
                    f"[3/4] Qualifying sale candidates (list >= ${min_list_price_usd:.2f}, "
                    f"sorted by $ discount desc; excluded {event_data.get('store_owned_excluded_count', 0)} "
                    f"store-owned titles): {event_data.get('eligible_count', 0)} eligible -> "
                    f"scanning top {event_data.get('selected_count', 0)}",
                    flush=True,
                )
                if int(event_data.get("selected_count", 0)) > 0:
                    print("[4/4] Checking Plati.market competitors:", flush=True)
            elif event == "checking_game":
                idx = event_data.get("index", 0)
                total = event_data.get("total", 0)
                game = event_data["game"]
                disc = _discount_usd(game)
                sale_str = _format_money(game.us_sale_price_usd)
                list_str = _format_money(game.us_list_price_usd)
                print(
                    f"  [{idx:3d}/{total:3d}] {game.title} ({list_str} -> {sale_str}, -${disc:.2f}) ...",
                    end=" ",
                    flush=True,
                )
            elif event == "game_checked":
                status = event_data.get("status")
                game = event_data["game"]
                if status == "opportunity":
                    deal = event_data.get("deal")
                    opp = event_data.get("opportunity")
                    profit_str = _format_money(deal.expected_net_profit_usd if deal else None)
                    comp_str = _format_money(event_data.get("lowest_competitor_price_usd"))
                    sell_str = _format_money(deal.suggested_sell_price_usd if deal else None)
                    sales = event_data.get("total_sales", 0)
                    print(
                        f"DEAL! Plati={comp_str} (sales={sales}) -> Sell={sell_str} | Net Profit={profit_str}",
                        flush=True,
                    )
                    if opp is not None and opp.status == OpportunityStatus.pending_approval.value:
                        try:
                            await send_deal_card(
                                bot_inst,
                                opp,
                                game,
                                chat_id=target_admin,
                                top_competitors=event_data.get("top_competitors"),
                            )
                            if opp.id is not None:
                                sent_opp_ids.add(int(opp.id))
                            sent_cards += 1
                            print(f"            -> Sent Deal Card #{opp.id} to Telegram admin", flush=True)
                        except Exception as exc:
                            logger.warning("Failed sending Deal Card for opp #{}: {}", opp.id, exc)
                            print(f"            -> WARNING: Telegram send failed: {exc}", flush=True)
                elif status == "below_min_profit":
                    deal = event_data.get("deal")
                    profit_str = _format_money(deal.expected_net_profit_usd if deal else None)
                    comp_str = _format_money(event_data.get("lowest_competitor_price_usd"))
                    print(
                        f"skip (profit {profit_str} < ${settings.MIN_NET_PROFIT_USD:.2f}, lowest={comp_str})",
                        flush=True,
                    )
                elif status == "illiquid":
                    sales = event_data.get("total_sales", 0)
                    print(f"skip (illiquid: sales={sales})", flush=True)
                elif status == "no_competitors":
                    print("skip (no valid 25-digit key listings)", flush=True)
                elif status == "error":
                    print(f"error ({event_data.get('error', 'unknown')})", flush=True)

        async with sf() as session:
            scan_result = await scanner.run_scan_cycle(
                session,
                max_games_per_cycle=max_games_per_cycle,
                recheck_cooldown_hours=recheck_cooldown_hours,
                force_refresh_catalog=force_refresh_catalog,
                timeout_seconds=None,
                deals_only=False,
                catalog_max_items=DEFAULT_LOCAL_CATALOG_MAX_ITEMS,
                min_list_price_usd=min_list_price_usd,
                sort_by="discount_usd",
                lease_seconds=DEFAULT_LOCAL_LEASE_SECONDS,
                on_progress=_on_progress,
            )

        if scan_result.panic_stopped:
            print("\n[ABORTED] PANIC_STOP is active in database. Run /resume first.", flush=True)
            return scan_result

        if scan_result.busy:
            print(f"\n[BUSY] {SCAN_LOCK_BUSY_MESSAGE}", flush=True)
            return scan_result

        paused_pids: list[int] = []
        if scan_result.listings_to_pause:
            paused_pids, failed_pauses = await pause_listings_from_alerts(
                session_factory=sf,
                digiseller_client=digi_client,
                bot=bot_inst,
                alerts=scan_result.listings_to_pause,
                admin_id=target_admin,
            )
            print(
                f"\n[EXPIRY/MARGIN GUARD] Paused {len(paused_pids)} listing(s): {paused_pids}"
                + (f" (failed: {failed_pauses})" if failed_pauses else ""),
                flush=True,
            )

        # Fallback card dispatch if a mocked/custom scanner did not invoke on_progress
        unsent_opps = [
            opp
            for opp in scan_result.opportunities
            if opp.status == OpportunityStatus.pending_approval.value
            and (opp.id is None or int(opp.id) not in sent_opp_ids)
        ]
        if unsent_opps:
            pids = list({opp.xbox_product_id for opp in unsent_opps})
            async with sf() as session:
                rows = (
                    await session.scalars(select(XboxGame).where(XboxGame.product_id.in_(pids)))
                ).all()
                games_map = {row.product_id: row for row in rows}
            top_comps_map = getattr(scan_result, "top_competitors_by_pid", None) or {}
            for opp in unsent_opps:
                game_row = games_map.get(opp.xbox_product_id)
                if game_row is None:
                    continue
                await send_deal_card(
                    bot_inst,
                    opp,
                    game_row,
                    chat_id=target_admin,
                    top_competitors=top_comps_map.get(opp.xbox_product_id),
                )
                if opp.id is not None:
                    sent_opp_ids.add(int(opp.id))
                sent_cards += 1

        elapsed_s = (
            scan_result.elapsed_seconds
            if scan_result.elapsed_seconds > 0
            else round(max(0.0, time.monotonic() - started_mono), 2)
        )
        print("\n" + "=" * 74, flush=True)
        print(
            f"  Scan Complete in {elapsed_s:.2f}s | "
            f"Catalog: {scan_result.games_scanned} (upserted {scan_result.games_upserted}) | "
            f"Evaluated: {scan_result.games_evaluated} | "
            f"Deals: {len(scan_result.opportunities)} | "
            f"Cards Sent: {sent_cards} | "
            f"Paused: {len(paused_pids)}",
            flush=True,
        )
        print("=" * 74, flush=True)
        return scan_result

    except (KeyboardInterrupt, asyncio.CancelledError):
        print("\n[INTERRUPTED] Scan stopped by user; releasing DB scan lease...", flush=True)
        try:
            await release_scan_lease(sf)
        except Exception as exc:
            logger.warning("Failed releasing scan lease on interrupt: {}", exc)
        raise
    finally:
        if owns_bot and getattr(bot_inst, "session", None) is not None:
            await bot_inst.session.close()
        if owns_http:
            await client_http.aclose()


def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run unrestricted full-catalog Xbox -> Plati.market deal scanner locally."
    )
    parser.add_argument(
        "--max-games",
        type=int,
        default=DEFAULT_LOCAL_MAX_GAMES,
        help=f"Max qualifying sale games to check on Plati (default: {DEFAULT_LOCAL_MAX_GAMES}).",
    )
    parser.add_argument(
        "--min-list-price",
        type=Decimal,
        default=DEFAULT_LOCAL_MIN_LIST_PRICE_USD,
        help=f"Minimum US list price USD filter (default: {DEFAULT_LOCAL_MIN_LIST_PRICE_USD}).",
    )
    parser.add_argument(
        "--search-rows",
        type=int,
        default=DEFAULT_LOCAL_SEARCH_ROWS,
        help=f"Plati search rows per game (default: {DEFAULT_LOCAL_SEARCH_ROWS}).",
    )
    parser.add_argument(
        "--cooldown-hours",
        type=int,
        default=0,
        help="Recheck cooldown hours (default: 0 for unrestricted local scan).",
    )
    parser.add_argument(
        "--use-cache",
        action="store_true",
        help="Reuse 6h XboxGame DB cache instead of forcing a fresh Xbox Store fetch.",
    )
    return parser.parse_args(argv)


async def _async_main(args: argparse.Namespace) -> int:
    try:
        result = await run_local_scan(
            max_games_per_cycle=args.max_games,
            min_list_price_usd=args.min_list_price,
            search_rows=args.search_rows,
            recheck_cooldown_hours=args.cooldown_hours,
            force_refresh_catalog=not args.use_cache,
        )
        return 1 if result.panic_stopped or result.busy else 0
    finally:
        await engine.dispose()


def main(argv: Optional[list[str]] = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    logger.remove()
    logger.add(sys.stderr, level="WARNING")

    args = _parse_args(argv)
    try:
        return asyncio.run(_async_main(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
