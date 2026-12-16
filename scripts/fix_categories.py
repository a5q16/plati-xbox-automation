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
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.core.config import settings
from src.core.schemas import CompetitorListing, XboxGameData
from src.db.models import DigisellerListing, InventoryLot, MSAccount, Order, SystemSetting, XboxGame
from src.db.session import engine, get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import (
    calculate_breakeven_sell_price,
    compute_tiered_floor_price,
    dump_competitor_id_list,
    listing_floor_key,
    parse_plati_comp_cache,
    save_plati_comp_cache,
)
from src.modules.market_scanner.scanner_service import (
    cleanup_sleeping_listings,
    resolve_listing_cost_and_rate,
    save_listing_pause_reason,
)
from src.modules.winner_finder.engine import resolve_effective_xbox_cost
from src.modules.market_scanner.store_inventory import AUTO_SYNC_IGNORE_PREFIX
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
from src.modules.telegram_bot.deal_cards import (
    _BUILTIN_PLATI_CATEGORIES,
    _extract_competitor_category_id,
    _fetch_competitor_product_data,
    _fetch_platform_categories_tree,
    _flatten_plati_categories,
    resolve_consensus_plati_category,
    resolve_xbox_cataloguer_placement_safe,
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
    cataloguer_category_id: Optional[int] = None
    cataloguer_attributes: list[dict[str, int]] = field(default_factory=list)
    attributes_fixed: bool = False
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
    attributes_fixed_count: int = 0
    repricer_synced_count: int = 0
    skipped_count: int = 0
    error_count: int = 0
    items: list[ListingCategoryAuditItem] = field(default_factory=list)


@dataclass(slots=True)
class DeadListingAuditItem:
    pid: int
    xbox_product_id: str
    title: str
    sales_count: int
    xbox_cost_usd: Decimal = Decimal("0.00")
    breakeven_usd: Decimal = Decimal("0.00")
    cheapest_comp_usd: Optional[Decimal] = None
    gap_usd: Optional[Decimal] = None
    is_dead: bool = False
    paused: bool = False
    status: str = "WINNABLE"  # DEAD | PAUSED | WINNABLE | NO_COMP | HAS_SALES | SKIPPED | ERROR
    error: Optional[str] = None


@dataclass(slots=True)
class DeadListingAuditReport:
    dry_run: bool = True
    total_scanned: int = 0
    dead_count: int = 0
    paused_count: int = 0
    winnable_count: int = 0
    has_sales_count: int = 0
    no_comp_count: int = 0
    skipped_count: int = 0
    error_count: int = 0
    items: list[DeadListingAuditItem] = field(default_factory=list)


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


async def _load_ignored_pids(session: AsyncSession) -> set[int]:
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
    return ignored_pids


async def _close_owned_clients(
    own_digi: bool,
    digiseller_client: Any,
    own_http: bool,
    http_client: Optional[httpx.AsyncClient],
) -> None:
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


async def run_fix_categories_audit(
    session: AsyncSession,
    *,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    discovery: Optional[PlatiFirstDiscovery] = None,
    classifier: Optional[FourLayerClassifier] = None,
    apply: bool = False,
    also_sync_repricer: bool = False,
    fix_attributes: Optional[bool] = None,
    limit: Optional[int] = None,
) -> FixCategoriesReport:
    """
    Audit ALL active tracked Xbox listings against Competitor-Consensus Plati categories
    and Plati cataloguer Xbox filter attributes (``Platform=Xbox``, ``Content type=Keys``).

    - ``apply=True`` pushes ``DigisellerClient.update_product_category(...)`` (respecting
      ``settings.DRY_RUN``) for mismatched categories and (unless ``fix_attributes=False``)
      assigns Xbox cataloguer filter attributes across existing active listings.
    - ``also_sync_repricer=True`` backfills ``pinned_competitor_ids`` (top 3–5 verified key comps),
      ``excluded_competitor_ids``, and tiered ``LISTING_FLOOR:{pid}`` (when no manual floor exists).
    """
    effective_fix_attributes = bool(apply) if fix_attributes is None else bool(fix_attributes)
    report = FixCategoriesReport(dry_run=not apply)
    ignored_pids = await _load_ignored_pids(session)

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

                cat_sub_id: Optional[int] = target_subcat_id
                cat_attrs: list[dict[str, int]] = []
                if effective_fix_attributes or apply:
                    resolved_sub_id, resolved_attrs = await resolve_xbox_cataloguer_placement_safe(
                        digiseller_client,
                        game.title,
                        edition=game.edition,
                        explicit_cataloguer_category_id=target_subcat_id or listing.subcategory_id,
                    )
                    if resolved_sub_id is not None:
                        cat_sub_id = resolved_sub_id
                    cat_attrs = resolved_attrs

                applied = False
                attrs_fixed = False
                needs_cat_write = status == "MISMATCH"
                needs_attr_write = effective_fix_attributes and bool(cat_attrs)
                if apply and target_cat_id > 0 and (needs_cat_write or needs_attr_write):
                    upd_kwargs: dict[str, Any] = {"subcategory_id": cat_sub_id}
                    if cat_attrs:
                        upd_kwargs["cataloguer_attributes"] = cat_attrs
                    await digiseller_client.update_product_category(
                        pid,
                        target_cat_id,
                        **upd_kwargs,
                    )
                    if not settings.DRY_RUN:
                        listing.category_id = target_cat_id
                        if cat_sub_id is not None:
                            listing.subcategory_id = cat_sub_id
                    if needs_cat_write:
                        applied = True
                        report.applied_count += 1
                    if needs_attr_write:
                        attrs_fixed = True
                        report.attributes_fixed_count += 1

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
                        cataloguer_category_id=cat_sub_id,
                        cataloguer_attributes=cat_attrs,
                        attributes_fixed=attrs_fixed,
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
        await _close_owned_clients(own_digi, digiseller_client, own_http, http_client)

    return report


def _extract_product_data_sales(payload: Any) -> int:
    if not isinstance(payload, dict):
        return 0
    prod = payload.get("product") if isinstance(payload.get("product"), dict) else payload
    stats = prod.get("statistics") if isinstance(prod.get("statistics"), dict) else {}
    for raw in (
        stats.get("sales"),
        stats.get("sells"),
        prod.get("cnt_sell"),
        prod.get("sales_count"),
    ):
        if raw is not None:
            try:
                val = int(raw)
                return max(0, val)
            except (TypeError, ValueError):
                continue
    return 0


async def run_dead_listing_audit(
    session: AsyncSession,
    *,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    xbox_client: Optional[XboxCatalogClient] = None,
    discovery: Optional[PlatiFirstDiscovery] = None,
    classifier: Optional[FourLayerClassifier] = None,
    pause_dead: bool = False,
    refresh_xbox: bool = True,
    limit: Optional[int] = None,
) -> DeadListingAuditReport:
    """
    Scan active ``on_demand`` listings, compare live Xbox US breakeven (via ``src/core/pricing.py``)
    against cheapest verified Plati competitor price, and flag unwinnable zero-sale listings
    (``sales == 0 and cheapest_comp < breakeven``). With ``pause_dead=True`` (respecting
    ``settings.DRY_RUN``), pauses flagged listings on Digiseller & DB cleanly.
    """
    report = DeadListingAuditReport(dry_run=(not pause_dead) or bool(settings.DRY_RUN))
    ignored_pids = await _load_ignored_pids(session)
    accounts = list((await session.scalars(select(MSAccount))).all())
    default_rate = settings.default_funding_rate_decimal

    joined_rows = (
        await session.execute(
            select(DigisellerListing, XboxGame)
            .outerjoin(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .where(
                DigisellerListing.is_active == True,  # noqa: E712
                DigisellerListing.fulfillment_mode == "on_demand",
            )
            .order_by(DigisellerListing.digiseller_product_id.asc())
        )
    ).all()

    order_rows = (
        await session.execute(
            select(Order.digiseller_product_id, func.count(Order.id)).group_by(
                Order.digiseller_product_id
            )
        )
    ).all()
    db_order_counts: dict[int, int] = {
        int(pid): int(cnt or 0) for pid, cnt in order_rows if pid is not None
    }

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
        if xbox_client is None:
            xbox_client = XboxCatalogClient(http_client)

        tracked_pids = [
            int(listing.digiseller_product_id)
            for listing, _ in joined_rows
            if int(getattr(listing, "digiseller_product_id", 0) or 0) > 0
        ]
        bulk_info: dict[int, Any] = {}
        bulk_fn = getattr(digiseller_client, "get_bulk_products_info", None)
        if callable(bulk_fn) and tracked_pids:
            try:
                maybe_bulk = bulk_fn(tracked_pids)
                if inspect.isawaitable(maybe_bulk):
                    res_bulk = await maybe_bulk
                    if isinstance(res_bulk, dict):
                        bulk_info = res_bulk
            except Exception as exc:
                logger.debug("Bulk sales fetch failed during dead-listing audit: {}", exc)

        live_xbox_map: dict[str, XboxGameData] = {}
        if refresh_xbox:
            xbox_pids = sorted(
                {
                    str(game.product_id)
                    for listing, game in joined_rows
                    if game is not None and _should_skip_listing(listing, game, ignored_pids) is None
                }
            )
            fetch_fn = getattr(xbox_client, "fetch_products_by_ids", None)
            if callable(fetch_fn) and xbox_pids:
                try:
                    maybe_refreshed = fetch_fn(xbox_pids)
                    if inspect.isawaitable(maybe_refreshed):
                        refreshed_list = await maybe_refreshed
                        if isinstance(refreshed_list, list):
                            for xg in refreshed_list:
                                if isinstance(xg, XboxGameData):
                                    live_xbox_map[xg.product_id] = xg
                except Exception as exc:
                    logger.debug("Live Xbox refresh skipped in dead-listing audit: {}", exc)

        processed = 0
        for listing, game in joined_rows:
            if limit is not None and processed >= int(limit):
                break
            skip_reason = _should_skip_listing(listing, game, ignored_pids)
            pid = int(getattr(listing, "digiseller_product_id", 0) or 0)
            if skip_reason is not None or game is None:
                report.skipped_count += 1
                report.items.append(
                    DeadListingAuditItem(
                        pid=pid,
                        xbox_product_id=str(getattr(listing, "xbox_product_id", "") or ""),
                        title=str(getattr(game, "title", None) or f"Listing #{pid}"),
                        sales_count=0,
                        status="SKIPPED",
                        error=skip_reason,
                    )
                )
                continue

            processed += 1
            report.total_scanned += 1
            try:
                bulk_prod = bulk_info.get(pid)
                if bulk_prod is not None:
                    live_sales = max(0, int(getattr(bulk_prod, "sales_count", 0) or 0))
                else:
                    live_payload = await _fetch_competitor_product_data(pid, digiseller_client)
                    live_sales = _extract_product_data_sales(live_payload)
                sales_count = max(live_sales, db_order_counts.get(pid, 0))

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
                if getattr(listing, "override_cost_usd", None) is None and game.product_id in live_xbox_map:
                    live_cost, _ = resolve_effective_xbox_cost(live_xbox_map[game.product_id])
                    if live_cost > Decimal("0.00"):
                        xbox_cost = live_cost

                breakeven = calculate_breakeven_sell_price(
                    xbox_cost,
                    eff_rate,
                    settings.total_fee_decimal,
                )

                _, verified_raw, _ = await _collect_verified_competitors_for_listing(
                    session=session,
                    listing=listing,
                    game=game,
                    discovery=discovery,
                    classifier=classifier,
                )
                cheapest_comp = (
                    verified_raw[0].price_usd
                    if verified_raw and verified_raw[0].price_usd > Decimal("0.00")
                    else None
                )
                gap = (
                    (cheapest_comp - breakeven).quantize(Decimal("0.01"))
                    if cheapest_comp is not None
                    else None
                )

                is_dead = (
                    sales_count == 0
                    and cheapest_comp is not None
                    and cheapest_comp < breakeven
                )
                paused = False
                if sales_count > 0:
                    status = "HAS_SALES"
                    report.has_sales_count += 1
                elif cheapest_comp is None:
                    status = "NO_COMP"
                    report.no_comp_count += 1
                elif is_dead:
                    report.dead_count += 1
                    status = "DEAD"
                    if pause_dead:
                        pause_fn = getattr(digiseller_client, "set_product_active", None)
                        if callable(pause_fn):
                            maybe_pause = pause_fn(pid, False)
                            if inspect.isawaitable(maybe_pause):
                                await maybe_pause
                        if not settings.DRY_RUN:
                            listing.is_active = False
                            await save_listing_pause_reason(
                                session,
                                pid,
                                reason="negative_margin",
                                xbox_product_id=game.product_id,
                            )
                            paused = True
                            status = "PAUSED"
                            report.paused_count += 1
                else:
                    status = "WINNABLE"
                    report.winnable_count += 1

                report.items.append(
                    DeadListingAuditItem(
                        pid=pid,
                        xbox_product_id=game.product_id,
                        title=game.title,
                        sales_count=sales_count,
                        xbox_cost_usd=xbox_cost,
                        breakeven_usd=breakeven,
                        cheapest_comp_usd=cheapest_comp,
                        gap_usd=gap,
                        is_dead=is_dead,
                        paused=paused,
                        status=status,
                    )
                )
            except Exception as exc:
                logger.exception("audit_dead failed on PID {}: {}", pid, exc)
                report.error_count += 1
                report.items.append(
                    DeadListingAuditItem(
                        pid=pid,
                        xbox_product_id=game.product_id,
                        title=game.title,
                        sales_count=0,
                        status="ERROR",
                        error=str(exc),
                    )
                )

        if pause_dead and not settings.DRY_RUN and report.paused_count > 0:
            await session.commit()
    finally:
        await _close_owned_clients(own_digi, digiseller_client, own_http, http_client)

    return report


def format_dead_audit_table(report: DeadListingAuditReport) -> str:
    """Format CLI table of dead / unwinnable zero-sale listings undercut below breakeven."""
    header = (
        f"{'PID':<8} | {'Game':<30} | {'Sales':<5} | {'Xbox US':<8} | "
        f"{'Breakeven':<9} | {'Cheapest':<9} | {'Gap':<8} | Status"
    )
    sep = "-" * len(header)
    lines = [header, sep]
    for item in report.items:
        if item.status == "SKIPPED":
            continue
        game_col = item.title[:29] + "…" if len(item.title) > 30 else item.title
        comp_col = f"${item.cheapest_comp_usd:.2f}" if item.cheapest_comp_usd is not None else "n/a"
        gap_col = f"{item.gap_usd:+.2f}" if item.gap_usd is not None else "n/a"
        lines.append(
            f"{item.pid:<8} | {game_col:<30} | {item.sales_count:<5} | "
            f"${item.xbox_cost_usd:<7.2f} | ${item.breakeven_usd:<8.2f} | "
            f"{comp_col:<9} | {gap_col:<8} | {item.status}"
        )
    lines.append(sep)
    lines.append(
        f"Dead Audit Summary (dry_run={report.dry_run}): scanned={report.total_scanned} | "
        f"dead={report.dead_count} | paused={report.paused_count} | "
        f"winnable={report.winnable_count} | has_sales={report.has_sales_count} | "
        f"no_comp={report.no_comp_count} | skipped={report.skipped_count} | errors={report.error_count}"
    )
    return "\n".join(lines)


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
        if item.applied and item.attributes_fixed:
            status_col = "FIXED+ATTRS"
        elif item.applied:
            status_col = "FIXED"
        elif item.attributes_fixed:
            status_col = "ATTRS_FIXED"
        elif item.status == "ERROR" and item.error:
            status_col = f"ERROR ({item.error[:24]})"
        lines.append(
            f"{item.pid:<8} | {game_col:<30} | {curr_col:<34} | {targ_col:<34} | {price_col:<14} | {status_col}"
        )
    lines.append(sep)
    lines.append(
        f"Summary: scanned={report.total_scanned} | ok={report.ok_count} | "
        f"mismatch={report.mismatch_count} | fixed={report.applied_count} | "
        f"attrs_fixed={report.attributes_fixed_count} | "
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


def format_sleeping_cleanup_table(summary: dict[str, Any]) -> str:
    """Format CLI summary table for ``--cleanup-sleeping``."""
    header = (
        f"{'PID':<8} | {'Game':<30} | {'Age(d)':<7} | {'Sales':<5} | "
        f"{'Views':<6} | {'Trigger':<42} | Action"
    )
    sep = "-" * len(header)
    lines = [header, sep]
    for item in summary.get("items") or []:
        title = str(item.get("title") or "")
        game_col = title[:29] + "…" if len(title) > 30 else title
        views_val = item.get("views_count")
        views_col = str(views_val) if views_val is not None else "n/a"
        trig = str(item.get("trigger") or "")
        trig_col = trig[:41] + "…" if len(trig) > 42 else trig
        action_col = (
            f"RETIRED ({item.get('remote_action')})"
            if item.get("retired")
            else str(item.get("remote_action") or "DRY_RUN")
        )
        lines.append(
            f"{int(item.get('pid') or 0):<8} | {game_col:<30} | "
            f"{float(item.get('age_days') or 0.0):<7.1f} | "
            f"{int(item.get('sales_count') or 0):<5} | "
            f"{views_col:<6} | {trig_col:<42} | {action_col}"
        )
    lines.append(sep)
    lines.append(
        f"Sleeping Cleanup Summary (dry_run_only={summary.get('dry_run_only')}): "
        f"scanned={summary.get('scanned_count', 0)} | "
        f"evaluated={summary.get('evaluated_count', 0)} | "
        f"flagged={len(summary.get('flagged_product_ids') or [])} | "
        f"retired={len(summary.get('retired_product_ids') or [])} | "
        f"skipped={len(summary.get('skipped_reasons') or {})} | "
        f"errors={len(summary.get('errors') or [])}"
    )
    return "\n".join(lines)


async def run_sleeping_listings_cleanup_cli(
    session: AsyncSession,
    *,
    apply: bool = False,
    limit: Optional[int] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
) -> dict[str, Any]:
    """Run ``cleanup_sleeping_listings`` from CLI honoring ``--dry-run`` vs ``--apply``."""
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
    if plati_analyzer is None:
        plati_analyzer = PlatiAnalyzer(http_client)

    try:
        return await cleanup_sleeping_listings(
            session,
            digiseller_client,
            dry_run_only=not apply,
            delete_remote=True,
            plati_analyzer=plati_analyzer,
            batch_cap=0,  # CLI drains all flagged listings with 1.2s pacing
            limit=limit,
        )
    finally:
        await _close_owned_clients(own_digi, digiseller_client, own_http, http_client)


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
        help="Apply consensus category fixes or sleeping-listing retirement (respects settings.DRY_RUN).",
    )
    parser.add_argument(
        "--also-sync-repricer",
        action="store_true",
        help="Also auto-pin top 3–5 verified competitors, exclude flagged non-keys, and set tiered LISTING_FLOOR.",
    )
    parser.add_argument(
        "--fix-attributes",
        dest="fix_attributes",
        action="store_true",
        default=None,
        help="Resolve and assign Plati Xbox Key cataloguer attributes (enabled by default on --apply).",
    )
    parser.add_argument(
        "--no-fix-attributes",
        dest="fix_attributes",
        action="store_false",
        help="Skip cataloguer Xbox attribute resolution/assignment.",
    )
    parser.add_argument(
        "--audit-dead",
        action="store_true",
        help="Scan active on_demand listings and flag zero-sale listings undercut below Xbox US breakeven.",
    )
    parser.add_argument(
        "--pause-dead",
        action="store_true",
        help="Pause flagged zero-sale unwinnable listings (respects settings.DRY_RUN).",
    )
    parser.add_argument(
        "--cleanup-sleeping",
        action="store_true",
        help="Audit (--dry-run, default) or permanently retire (--apply) sleeping on_demand listings (0 sales & <10 views / undercut after min age).",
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
            if args.cleanup_sleeping:
                sleep_summary = await run_sleeping_listings_cleanup_cli(
                    session,
                    apply=apply,
                    limit=args.limit,
                )
                print(format_sleeping_cleanup_table(sleep_summary))
                return 1 if sleep_summary.get("errors") else 0

            if args.audit_dead or args.pause_dead:
                dead_report = await run_dead_listing_audit(
                    session,
                    pause_dead=bool(args.pause_dead),
                    limit=args.limit,
                )
                print(format_dead_audit_table(dead_report))
                return 1 if dead_report.error_count > 0 else 0

            report = await run_fix_categories_audit(
                session,
                apply=apply,
                also_sync_repricer=bool(args.also_sync_repricer),
                fix_attributes=args.fix_attributes,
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
