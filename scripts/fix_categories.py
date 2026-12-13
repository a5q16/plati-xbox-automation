"""
scripts/fix_categories.py
-------------------------
Audit and fix misplaced Plati categories across all active tracked Xbox listings,
using Competitor-Consensus category resolution (Top 3–5 verified Xbox 25-digit key
competitors), with optional `--also-sync-repricer` auto-pin / auto-exclude / tiered floor backfill.

Usage:
  python scripts/fix_categories.py --dry-run
  python scripts/fix_categories.py --apply --also-sync-repricer
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
from decimal import Decimal
import inspect
import re
import sys
from pathlib import Path
from typing import Any, Optional, Sequence

import httpx
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.core.config import settings
from src.core.schemas import CompetitorListing, XboxGameData
from src.db.models import DigisellerListing, InventoryLot, MSAccount, SystemSetting, XboxGame
from src.db.session import engine, get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import (
    compute_tiered_floor_price,
    dump_competitor_id_list,
    listing_floor_key,
    parse_plati_comp_cache,
    save_plati_comp_cache,
)
from src.modules.market_scanner.scanner_service import resolve_listing_cost_and_rate
from src.modules.market_scanner.store_inventory import AUTO_SYNC_IGNORE_PREFIX
from src.modules.telegram_bot.deal_cards import (
    _BUILTIN_PLATI_CATEGORIES,
    _extract_competitor_category_id,
    _fetch_competitor_product_data,
    _fetch_platform_categories_tree,
    _flatten_plati_categories,
    resolve_consensus_plati_category,
)
from src.modules.winner_finder.classifier import FourLayerClassifier
from src.modules.winner_finder.discovery import PlatiFirstDiscovery
from src.modules.winner_finder.schemas import PlatiRawListing

_NON_XBOX_TITLE_RE = re.compile(
    r"\b(?:psn|ps4|ps5|playstation|steam|nintendo|eshop|origin|uplay)\b",
    re.IGNORECASE,
)


@dataclass(slots=True)
class ListingCategoryAuditItem:
    pid: int
    xbox_product_id: str
    title: str
    current_category_id: int
    current_category_name: str
    target_category_id: int
    target_category_name: str
    category_source: str
    top_comp_price_usd: Optional[Decimal] = None
    pinned_ids: list[int] = field(default_factory=list)
    excluded_ids: list[int] = field(default_factory=list)
    tiered_floor_usd: Optional[Decimal] = None
    status: str = "OK"  # OK | MISMATCH | SKIPPED | ERROR
    applied: bool = False
    repricer_synced: bool = False
    error: Optional[str] = None


@dataclass(slots=True)
class FixCategoriesReport:
    dry_run: bool = True
    total_scanned: int = 0
    ok_count: int = 0
    mismatch_count: int = 0
    applied_count: int = 0
    repricer_synced_count: int = 0
    skipped_count: int = 0
    error_count: int = 0
    items: list[ListingCategoryAuditItem] = field(default_factory=list)


def _should_skip_listing(
    listing: DigisellerListing,
    game: Optional[XboxGame],
    ignored_pids: set[int],
) -> Optional[str]:
    pid = int(getattr(listing, "digiseller_product_id", 0) or 0)
    if pid <= 0:
        return "dry_run_placeholder"
    if pid in ignored_pids:
        return "auto_sync_ignored"
    if game is None:
        return "missing_game_record"
    xbox_pid = str(getattr(game, "product_id", "") or "").strip().upper()
    if xbox_pid.startswith(("MANUAL", "PSN")):
        return "manual_or_non_xbox"
    if _NON_XBOX_TITLE_RE.search(str(getattr(game, "title", "") or "")):
        return "non_xbox_platform"
    return None


def _build_xbox_game_data(game: XboxGame) -> XboxGameData:
    list_price = Decimal(str(game.us_list_price_usd))
    sale_price = (
        Decimal(str(game.us_sale_price_usd))
        if game.us_sale_price_usd is not None
        else None
    )
    return XboxGameData(
        product_id=game.product_id,
        title=game.title,
        edition=game.edition,
        us_list_price_usd=list_price,
        us_sale_price_usd=sale_price,
        is_on_sale=bool(game.is_on_sale),
        sale_end_at=game.sale_end_at,
        cover_image_url=game.cover_image_url,
    )


def _extract_live_category_label(
    cat_id: int,
    live_payload: Optional[dict[str, Any]],
    by_id: dict[int, dict[str, Any]],
) -> str:
    if cat_id in by_id:
        return str(by_id[cat_id]["path"])
    if cat_id in _BUILTIN_PLATI_CATEGORIES:
        return str(_BUILTIN_PLATI_CATEGORIES[cat_id][0])
    if isinstance(live_payload, dict):
        prod = live_payload.get("product") if isinstance(live_payload.get("product"), dict) else live_payload
        if isinstance(prod, dict):
            breadcrumbs = prod.get("breadcrumbs")
            if isinstance(breadcrumbs, list):
                names = [
                    str(b.get("name") or "").strip()
                    for b in breadcrumbs
                    if isinstance(b, dict) and str(b.get("name") or "").strip()
                ]
                if names:
                    return " > ".join(names)
            for key in ("section_name", "category_name"):
                val = str(prod.get(key) or "").strip()
                if val:
                    return val
    return f"Category #{cat_id}" if cat_id > 0 else "Unknown"


def _effective_xbox_cost_for_classifier(game: XboxGame) -> Decimal:
    if game.is_on_sale and game.us_sale_price_usd is not None and game.us_sale_price_usd > 0:
        return Decimal(str(game.us_sale_price_usd))
    return Decimal(str(game.us_list_price_usd))


async def _collect_verified_competitors_for_listing(
    *,
    session: AsyncSession,
    listing: DigisellerListing,
    game: XboxGame,
    discovery: PlatiFirstDiscovery,
    classifier: FourLayerClassifier,
) -> tuple[dict[str, Any], list[PlatiRawListing], list[int]]:
    """
    Run Option C discovery + 4-layer Xbox 25-digit key classification for ``listing``,
    falling back seamlessly to ``PLATI_COMP_CACHE:{xbox_product_id}`` if Option C returns empty.
    Returns ``(meta_payload, verified_raw_sorted, excluded_pids)``.
    """
    game_data = _build_xbox_game_data(game)
    own_pid = int(listing.digiseller_product_id)

    cache_row = await session.get(SystemSetting, f"PLATI_COMP_CACHE:{game.product_id.upper()}")
    cached_meta = parse_plati_comp_cache(cache_row.value if cache_row else None) or {}
    seed_listings: list[PlatiRawListing] = []

    raw_competitors: list[PlatiRawListing] = []
    meta: dict[str, Any] = dict(cached_meta)
    try:
        opt_meta, opt_comps = await discovery._collect_option_c_competitors(  # noqa: SLF001
            game_data,
            cluster_seed_listings=seed_listings,
        )
        if isinstance(opt_meta, dict):
            meta.update({k: v for k, v in opt_meta.items() if v})
        raw_competitors = [c for c in opt_comps if int(c.product_id) != own_pid]
    except Exception as exc:
        logger.warning(
            "fix_categories Option C discovery failed for #{} ({}): {}",
            own_pid,
            game.title,
            exc,
        )

    if not raw_competitors and cached_meta.get("competitor_pids"):
        cached_pids = [
            int(pid)
            for pid in cached_meta.get("competitor_pids") or []
            if int(pid) > 0 and int(pid) != own_pid
        ]
        if cached_pids:
            try:
                l2_map = await discovery._analyzer.fetch_products_list2(cached_pids[:8])  # noqa: SLF001
            except Exception:
                l2_map = {}
            for cpid in cached_pids[:8]:
                info = l2_map.get(cpid) if isinstance(l2_map, dict) else None
                if isinstance(info, dict):
                    raw_competitors.append(
                        PlatiRawListing(
                            product_id=cpid,
                            title=str(info.get("name") or f"Competitor #{cpid}"),
                            price_usd=Decimal(str(info.get("price_usd") or "0.00")),
                            seller_id=info.get("seller_id"),
                            seller_name=str(info.get("seller_name") or ""),
                            sales_count=int(info.get("sales_count") or 0),
                            is_available=bool(info.get("is_available", True)),
                            description_snippet=str(info.get("info") or "")[:300],
                            source="plati_comp_cache",
                        )
                    )
                else:
                    raw_competitors.append(
                        PlatiRawListing(
                            product_id=cpid,
                            title=f"{game.title} Xbox 25-Digit Key",
                            price_usd=Decimal("0.00"),
                            sales_count=0,
                            source="plati_comp_cache",
                        )
                    )

    if not raw_competitors:
        return meta, [], [int(x) for x in (cached_meta.get("excluded_pids") or []) if int(x) > 0]

    xbox_cost = _effective_xbox_cost_for_classifier(game)
    verdicts = await classifier.classify_batch(
        xbox_title=game.title,
        target_edition=game.edition,
        xbox_us_effective_price=xbox_cost,
        listings=raw_competitors,
    )
    by_pid = {c.product_id: c for c in raw_competitors}
    verified_raw: list[PlatiRawListing] = []
    excluded_set: set[int] = {
        int(x) for x in (cached_meta.get("excluded_pids") or []) if int(x) > 0 and int(x) != own_pid
    }
    for v in verdicts:
        if v.product_id == own_pid:
            continue
        if v.passed and v.delivery_type == "key_25digit":
            raw = by_pid.get(v.product_id)
            if raw is not None:
                verified_raw.append(raw)
        else:
            excluded_set.add(int(v.product_id))

    verified_raw.sort(
        key=lambda c: (
            c.price_usd if c.price_usd > Decimal("0") else Decimal("999999.99"),
            -max(0, int(c.sales_count)),
        )
    )
    verified_ids = {c.product_id for c in verified_raw}
    excluded_ids = sorted(pid for pid in excluded_set if pid not in verified_ids)
    return meta, verified_raw, excluded_ids


async def run_fix_categories_audit(
    session: AsyncSession,
    *,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    discovery: Optional[PlatiFirstDiscovery] = None,
    classifier: Optional[FourLayerClassifier] = None,
    apply: bool = False,
    also_sync_repricer: bool = False,
    limit: Optional[int] = None,
) -> FixCategoriesReport:
    """
    Audit ALL active tracked Xbox listings against Competitor-Consensus Plati categories.

    - ``apply=True`` pushes ``DigisellerClient.update_product_category(pid, target_cat_id)``
      (respecting ``settings.DRY_RUN``) for every mismatched listing.
    - ``also_sync_repricer=True`` backfills ``pinned_competitor_ids`` (top 3–5 verified key comps),
      ``excluded_competitor_ids``, and tiered ``LISTING_FLOOR:{pid}`` (when no manual floor exists).
    """
    report = FixCategoriesReport(dry_run=not apply)

    ignored_rows = (
        await session.scalars(
            select(SystemSetting).where(SystemSetting.key.startswith(AUTO_SYNC_IGNORE_PREFIX))
        )
    ).all()
    ignored_pids: set[int] = set()
    for row in ignored_rows:
        suffix = str(row.key or "")[len(AUTO_SYNC_IGNORE_PREFIX) :].strip()
        if suffix.isdigit() and str(row.value or "").strip().lower() in {"1", "true", "yes"}:
            ignored_pids.add(int(suffix))

    floor_rows = (
        await session.scalars(
            select(SystemSetting).where(SystemSetting.key.startswith("LISTING_FLOOR:"))
        )
    ).all()
    existing_floor_keys = {str(r.key) for r in floor_rows}

    accounts = (await session.scalars(select(MSAccount))).all()
    default_rate = settings.default_funding_rate_decimal

    joined_rows = (
        await session.execute(
            select(DigisellerListing, XboxGame)
            .outerjoin(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .where(DigisellerListing.is_active == True)  # noqa: E712
            .order_by(DigisellerListing.digiseller_product_id.asc())
        )
    ).all()

    own_http = http_client is None
    own_digi = digiseller_client is None
    if http_client is None:
        http_client = httpx.AsyncClient(timeout=20.0, follow_redirects=True)
    if digiseller_client is None:
        auth = DigisellerAuth(
            int(settings.DIGISELLER_SELLER_ID or 0),
            str(settings.DIGISELLER_API_KEY or ""),
        )
        digiseller_client = DigisellerClient(auth, http_client)

    try:
        if discovery is None:
            analyzer = PlatiAnalyzer(http_client)
            discovery = PlatiFirstDiscovery(http_client, plati_analyzer=analyzer)
        if classifier is None:
            classifier = FourLayerClassifier(use_llm=False)

        raw_tree = await _fetch_platform_categories_tree(digiseller_client)
        flat_entries = _flatten_plati_categories(raw_tree)
        by_id = {entry["id"]: entry for entry in flat_entries}

        processed = 0
        for listing, game in joined_rows:
            if limit is not None and processed >= int(limit):
                break
            skip_reason = _should_skip_listing(listing, game, ignored_pids)
            pid = int(listing.digiseller_product_id or 0)
            if skip_reason is not None or game is None:
                report.skipped_count += 1
                report.items.append(
                    ListingCategoryAuditItem(
                        pid=pid,
                        xbox_product_id=str(getattr(listing, "xbox_product_id", "") or ""),
                        title=str(getattr(game, "title", None) or f"Listing #{pid}"),
                        current_category_id=int(getattr(listing, "category_id", 0) or 0),
                        current_category_name="SKIPPED",
                        target_category_id=0,
                        target_category_name=skip_reason or "skipped",
                        category_source="skipped",
                        status="SKIPPED",
                    )
                )
                continue

            processed += 1
            report.total_scanned += 1
            try:
                live_payload = await _fetch_competitor_product_data(pid, digiseller_client)
                current_cat_id = (
                    _extract_competitor_category_id(live_payload)
                    if isinstance(live_payload, dict)
                    else 0
                )
                if current_cat_id <= 0:
                    current_cat_id = int(listing.category_id or 0)
                current_cat_name = _extract_live_category_label(current_cat_id, live_payload, by_id)

                meta, verified_raw, excluded_ids = await _collect_verified_competitors_for_listing(
                    session=session,
                    listing=listing,
                    game=game,
                    discovery=discovery,
                    classifier=classifier,
                )
                top_comps = verified_raw[:5]
                top_comp_ids = [int(c.product_id) for c in top_comps if int(c.product_id) > 0]
                sales_hints = {int(c.product_id): max(0, int(c.sales_count)) for c in top_comps}
                top_price = (
                    top_comps[0].price_usd
                    if top_comps and top_comps[0].price_usd > Decimal("0")
                    else None
                )

                target_cat_id, target_subcat_id, target_cat_name, cat_source = (
                    await resolve_consensus_plati_category(
                        game_title=game.title,
                        competitor_ids=top_comp_ids,
                        digiseller_client=digiseller_client,
                        explicit_subcategory_id=listing.subcategory_id,
                        competitor_sales_hints=sales_hints,
                    )
                )

                status = (
                    "MISMATCH"
                    if target_cat_id > 0 and current_cat_id != target_cat_id
                    else "OK"
                )
                if status == "MISMATCH":
                    report.mismatch_count += 1
                else:
                    report.ok_count += 1

                applied = False
                if apply and status == "MISMATCH" and target_cat_id > 0:
                    await digiseller_client.update_product_category(
                        pid,
                        target_cat_id,
                        subcategory_id=target_subcat_id,
                    )
                    if not settings.DRY_RUN:
                        listing.category_id = target_cat_id
                    applied = True
                    report.applied_count += 1

                tiered_floor_val: Optional[Decimal] = None
                repricer_synced = False
                if also_sync_repricer:
                    lot = (
                        await session.get(InventoryLot, int(listing.inventory_lot_id))
                        if getattr(listing, "inventory_lot_id", None)
                        else None
                    )
                    xbox_cost, eff_rate, _ = resolve_listing_cost_and_rate(
                        listing,
                        game,
                        accounts,
                        inventory_lot=lot,
                        default_rate=default_rate,
                    )
                    ref_price = top_price if top_price is not None else xbox_cost
                    tiered_floor_val = compute_tiered_floor_price(
                        xbox_cost,
                        eff_rate,
                        settings.total_fee_decimal,
                        tier_reference_price_usd=ref_price,
                    )

                    if top_comp_ids:
                        listing.pinned_competitor_ids = dump_competitor_id_list(top_comp_ids[:5])
                    if excluded_ids:
                        listing.excluded_competitor_ids = dump_competitor_id_list(excluded_ids)

                    if top_comp_ids:
                        cache_payload = {
                            "id_cb": meta.get("id_cb"),
                            "id_cs": meta.get("id_cs") or [],
                            "cataloguer_q": meta.get("cataloguer_q") or game.title,
                            "edition": game.edition,
                            "competitor_pids": top_comp_ids[:8],
                            "excluded_pids": excluded_ids[:30],
                        }
                        await save_plati_comp_cache(session, game.product_id, cache_payload)

                    fl_key = listing_floor_key(pid)
                    if fl_key not in existing_floor_keys:
                        session.add(SystemSetting(key=fl_key, value=f"{tiered_floor_val:.2f}"))
                        existing_floor_keys.add(fl_key)

                    repricer_synced = True
                    report.repricer_synced_count += 1

                report.items.append(
                    ListingCategoryAuditItem(
                        pid=pid,
                        xbox_product_id=game.product_id,
                        title=game.title,
                        current_category_id=current_cat_id,
                        current_category_name=current_cat_name,
                        target_category_id=target_cat_id,
                        target_category_name=target_cat_name,
                        category_source=cat_source,
                        top_comp_price_usd=top_price,
                        pinned_ids=top_comp_ids[:5],
                        excluded_ids=excluded_ids,
                        tiered_floor_usd=tiered_floor_val,
                        status=status,
                        applied=applied,
                        repricer_synced=repricer_synced,
                    )
                )
            except Exception as exc:
                logger.exception("fix_categories failed on PID {}: {}", pid, exc)
                report.error_count += 1
                report.items.append(
                    ListingCategoryAuditItem(
                        pid=pid,
                        xbox_product_id=game.product_id,
                        title=game.title,
                        current_category_id=int(listing.category_id or 0),
                        current_category_name="ERROR",
                        target_category_id=0,
                        target_category_name="ERROR",
                        category_source="error",
                        status="ERROR",
                        error=str(exc),
                    )
                )

        if apply or also_sync_repricer:
            await session.commit()
    finally:
        if own_digi and digiseller_client is not None:
            close_fn = getattr(digiseller_client, "aclose", None) or getattr(
                digiseller_client, "close", None
            )
            if callable(close_fn):
                res = close_fn()
                if inspect.isawaitable(res):
                    await res
        if own_http and http_client is not None:
            await http_client.aclose()

    return report


def _short_cat(cat_id: int, name: str, max_len: int = 34) -> str:
    label = name.split(" > ")[-1].strip() if " > " in name else name.strip()
    raw = f"{label} (#{cat_id})" if cat_id > 0 else label
    if len(raw) <= max_len:
        return raw
    return raw[: max_len - 1] + "…"


def format_audit_table(report: FixCategoriesReport) -> str:
    """Format CLI audit table: PID | Game | Current Category | Target Consensus Category | Top Comp Price | Status."""
    header = (
        f"{'PID':<8} | {'Game':<30} | {'Current Category':<34} | "
        f"{'Target Consensus Category':<34} | {'Top Comp Price':<14} | Status"
    )
    sep = "-" * len(header)
    lines = [header, sep]
    for item in report.items:
        if item.status == "SKIPPED":
            continue
        game_col = item.title[:29] + "…" if len(item.title) > 30 else item.title
        curr_col = _short_cat(item.current_category_id, item.current_category_name)
        targ_col = _short_cat(item.target_category_id, item.target_category_name)
        price_col = f"${item.top_comp_price_usd:.2f}" if item.top_comp_price_usd is not None else "n/a"
        status_col = item.status
        if item.applied:
            status_col = "FIXED"
        elif item.status == "ERROR" and item.error:
            status_col = f"ERROR ({item.error[:24]})"
        lines.append(
            f"{item.pid:<8} | {game_col:<30} | {curr_col:<34} | {targ_col:<34} | {price_col:<14} | {status_col}"
        )
    lines.append(sep)
    lines.append(
        f"Summary: scanned={report.total_scanned} | ok={report.ok_count} | "
        f"mismatch={report.mismatch_count} | fixed={report.applied_count} | "
        f"repricer_synced={report.repricer_synced_count} | skipped={report.skipped_count} | errors={report.error_count}"
    )
    return "\n".join(lines)


def format_telegram_audit_summary(report: FixCategoriesReport) -> str:
    """Render concise HTML/plain Telegram summary of category placements."""
    mode_tag = "DRY-RUN" if report.dry_run else ("SIMULATED (DRY_RUN=True)" if settings.DRY_RUN else "LIVE APPLY")
    lines = [
        f"📂 Plati Category & Repricer Audit ({mode_tag})",
        f"• Scanned: {report.total_scanned} | OK: {report.ok_count} | Mismatches: {report.mismatch_count} | Fixed: {report.applied_count}",
        f"• Repricer Synced: {report.repricer_synced_count} | Skipped (manual/ignored/non-Xbox): {report.skipped_count}",
    ]
    mismatches = [i for i in report.items if i.status == "MISMATCH"]
    if mismatches:
        lines.append("\n⚠️ Mismatched Listings:")
        for item in mismatches[:15]:
            curr_short = _short_cat(item.current_category_id, item.current_category_name, 24)
            targ_short = _short_cat(item.target_category_id, item.target_category_name, 24)
            mark = "✅" if item.applied else "❌"
            lines.append(f"{mark} #{item.pid} {item.title[:28]}: {curr_short} → {targ_short}")
    else:
        lines.append("\n✅ All scanned Xbox listings are placed in their consensus Plati categories!")
    return "\n".join(lines)


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Audit & fix Plati catalog placement using Competitor-Consensus categories."
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Audit placements without calling Digiseller category update API (default).",
    )
    mode_group.add_argument(
        "--apply",
        action="store_true",
        help="Apply consensus category fixes via DigisellerClient.update_product_category (respects settings.DRY_RUN).",
    )
    parser.add_argument(
        "--also-sync-repricer",
        action="store_true",
        help="Also auto-pin top 3–5 verified competitors, exclude flagged non-keys, and set tiered LISTING_FLOOR.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional max number of Xbox listings to scan.",
    )
    return parser.parse_args(argv)


async def _run_cli(args: argparse.Namespace) -> int:
    await init_db()
    apply = bool(args.apply) and not bool(args.dry_run)
    try:
        async with get_session() as session:
            report = await run_fix_categories_audit(
                session,
                apply=apply,
                also_sync_repricer=bool(args.also_sync_repricer),
                limit=args.limit,
            )
    finally:
        await engine.dispose()
    print(format_audit_table(report))
    return 1 if report.error_count > 0 else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parse_args(argv)
    return asyncio.run(_run_cli(args))


if __name__ == "__main__":
    raise SystemExit(main())
