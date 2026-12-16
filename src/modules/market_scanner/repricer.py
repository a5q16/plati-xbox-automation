"""
src/modules/market_scanner/repricer.py
======================================
Smart Competitive Auto-Repricer with Mathematical Stop-Loss (Module A / C).

Features:
  - Pure ``compute_reprice_decision(...)`` using ``calculate_min_sell_price`` and
    ``calculate_net_profit`` from ``src/core/pricing.py``.
  - Never prices any listing below the exact stop-loss floor ensuring >=
    ``MIN_NET_PROFIT_USD`` net profit after all WMT/Digiseller fees.
  - Supports both competitive undercutting (``-$0.02`` by default) and upward
    bounce-back price recovery when competitors raise prices or sell out.
  - Excludes own ``DIGISELLER_SELLER_ID`` and out-of-stock listings.
  - Applies bulk price updates via ``DigisellerClient.update_prices_bulk(...)``
    (respecting ``DRY_RUN`` and ``PANIC_STOP``), and sends Telegram alerts with
    an inline ``[⏸️ إيقاف الإعلان مؤقتاً]`` button whenever stop-loss is hit.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Literal, Optional, Sequence

from aiogram.methods import EditMessageText
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.exceptions import PanicStopError
from src.core.ops_log import record_ops_activity
from src.core.pricing import calculate_min_sell_price, calculate_net_profit
from src.core.schemas import CompetitorListing
from src.db.models import (
    CompetitorPriceHistory,
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MSAccountStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner._editions import extract_edition
from src.modules.market_scanner.plati_analyzer import (
    PlatiAnalyzer,
    _build_search_query,
    parse_product_data_payload,
)
from src.modules.market_scanner.scanner_service import (
    LISTING_FLOOR_PREFIX,
    compute_effective_funding_rate,
    is_panic_stopped,
    listing_floor_key,
    parse_listing_floor,
    resolve_listing_cost_and_rate,
)

_TWO_DP = Decimal("0.01")
PLATI_COMP_CACHE_PREFIX = "PLATI_COMP_CACHE:"
REPRICE_LAST_SIG_PREFIX = "REPRICE_LAST_SIG:"
REPRICE_ANOMALY_SIG_PREFIX = "REPRICE_ANOMALY_SIG:"
REPRICE_PAUSED_PREFIX = "REPRICE_PAUSED:"
REPRICER_LIVE_MSG_ID_KEY = "REPRICER_LIVE_MSG_ID"
AUDIT_REPRICER_OVERRIDES_KEY = "AUDIT_REPRICER_OVERRIDES"
AUDIT_RING_BUFFER_MAX = 100
HISTORY_THROTTLE_MINUTES = 60

RepriceAction = Literal[
    "undercut",
    "recover_up",
    "hold",
    "stop_loss",
    "hold_stale",
    "hold_uncertain",
    "hold_no_competitor",
]


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_competitor_id_list(raw_json: Optional[str]) -> list[int]:
    """Parse a JSON integer array stored on ``DigisellerListing``."""
    if not raw_json or not isinstance(raw_json, str):
        return []
    stripped = raw_json.strip()
    if not stripped:
        return []
    try:
        loaded = json.loads(stripped)
    except ValueError:
        return []
    if not isinstance(loaded, list):
        return []
    out: list[int] = []
    seen: set[int] = set()
    for item in loaded:
        if isinstance(item, bool):
            continue
        try:
            val = int(item)
        except (TypeError, ValueError):
            continue
        if val > 0 and val not in seen:
            seen.add(val)
            out.append(val)
    return out


def dump_competitor_id_list(ids: Sequence[int]) -> Optional[str]:
    """Serialize unique positive integer IDs as compact JSON (or ``None`` if empty)."""
    out: list[int] = []
    seen: set[int] = set()
    for item in ids:
        if isinstance(item, bool):
            continue
        val = int(item)
        if val > 0 and val not in seen:
            seen.add(val)
            out.append(val)
    return json.dumps(out, separators=(",", ":")) if out else None


def _parse_int_list(raw_vals: Any) -> list[int]:
    if not isinstance(raw_vals, list):
        return []
    out: list[int] = []
    seen: set[int] = set()
    for item in raw_vals:
        if isinstance(item, bool):
            continue
        try:
            val = int(item)
        except (TypeError, ValueError):
            continue
        if val > 0 and val not in seen:
            seen.add(val)
            out.append(val)
    return out


def reprice_anomaly_sig_key(listing_pid: int, comp_pid: int) -> str:
    """Return the SystemSetting key storing last-notified anomaly signature."""
    return f"{REPRICE_ANOMALY_SIG_PREFIX}{int(listing_pid)}:{int(comp_pid)}"


def is_cache_stale(
    cache_entry: Optional[dict[str, Any]],
    *,
    now_utc: datetime,
    max_age_hours: Optional[int] = None,
) -> bool:
    """Return True if a present ``PLATI_COMP_CACHE`` entry is missing or older than ``max_age_hours``."""
    if cache_entry is None:
        return False
    max_hours = max(
        1,
        int(max_age_hours if max_age_hours is not None else settings.REPRICER_MAX_CACHE_AGE_HOURS),
    )
    raw_ts = cache_entry.get("ts")
    if not raw_ts or not isinstance(raw_ts, str):
        return True
    ts_str = raw_ts.strip()
    if ts_str.endswith("Z"):
        ts_str = ts_str[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(ts_str)
    except ValueError:
        return True
    dt_utc = _ensure_utc(dt)
    if dt_utc is None:
        return True
    return (_ensure_utc(now_utc) or datetime.now(tz=timezone.utc)) - dt_utc > timedelta(
        hours=max_hours
    )


async def record_repricer_audit(
    session: AsyncSession,
    listing_pid: int,
    event_type: str,
    detail: Any,
    *,
    now: Optional[datetime] = None,
) -> list[dict[str, Any]]:
    """
    Append an audit entry into the bounded (last 100 entries) JSON ring buffer
    in ``SystemSetting('AUDIT_REPRICER_OVERRIDES')``.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    row = await session.scalar(
        select(SystemSetting)
        .where(SystemSetting.key == AUDIT_REPRICER_OVERRIDES_KEY)
        .with_for_update()
    )
    entries: list[dict[str, Any]] = []
    if row is not None and row.value:
        try:
            loaded = json.loads(row.value)
            if isinstance(loaded, list):
                entries = [item for item in loaded if isinstance(item, dict)]
        except ValueError:
            entries = []

    entries.append(
        {
            "ts": now_utc.isoformat(),
            "listing_pid": int(listing_pid),
            "event_type": str(event_type).strip(),
            "detail": detail,
        }
    )
    if len(entries) > AUDIT_RING_BUFFER_MAX:
        entries = entries[-AUDIT_RING_BUFFER_MAX:]

    serialized = json.dumps(entries, ensure_ascii=False, separators=(",", ":"))
    if row is None:
        session.add(SystemSetting(key=AUDIT_REPRICER_OVERRIDES_KEY, value=serialized))
    else:
        row.value = serialized
    await session.flush()
    return entries


def reprice_last_sig_key(digiseller_product_id: int) -> str:
    """Return the SystemSetting key storing the last-notified repricer signature."""
    return f"{REPRICE_LAST_SIG_PREFIX}{int(digiseller_product_id)}"


def reprice_paused_key(digiseller_product_id: int) -> str:
    """Return the SystemSetting key storing per-listing repricer pause state."""
    return f"{REPRICE_PAUSED_PREFIX}{int(digiseller_product_id)}"


def is_reprice_paused_value(raw_value: Optional[str]) -> bool:
    """Return True if a stored ``REPRICE_PAUSED:{pid}`` flag pauses repricing."""
    return bool(raw_value and raw_value.strip().lower() in ("true", "1", "yes", "on"))


def plati_comp_cache_key(xbox_product_id: str) -> str:
    """Return the SystemSetting key storing Option C competitor cache for ``xbox_product_id``."""
    return f"{PLATI_COMP_CACHE_PREFIX}{xbox_product_id.strip().upper()}"


def parse_plati_comp_cache(raw_json: Optional[str]) -> Optional[dict[str, Any]]:
    """Safely deserialize stored ``PLATI_COMP_CACHE:{xbox_product_id}`` JSON payload."""
    if not raw_json or not isinstance(raw_json, str):
        return None
    try:
        data = json.loads(raw_json)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


async def save_plati_comp_cache(
    session: AsyncSession,
    xbox_product_id: str,
    cache_payload: Optional[dict[str, Any]] = None,
    *,
    competitors: Sequence[CompetitorListing] = (),
    game_title: Optional[str] = None,
    edition: Optional[str] = None,
) -> None:
    """
    Persist Option C Plati discovery metadata & top competitor IDs into
    ``SystemSetting('PLATI_COMP_CACHE:{xbox_product_id}')`` without altering locked DB models.
    """
    pid_clean = (xbox_product_id or "").strip().upper()
    if not pid_clean:
        return

    payload: dict[str, Any] = {}
    if isinstance(cache_payload, dict):
        raw_cb = cache_payload.get("id_cb")
        id_cb = int(raw_cb) if isinstance(raw_cb, int) and not isinstance(raw_cb, bool) and raw_cb > 0 else None
        raw_id_cs = cache_payload.get("id_cs")
        id_cs = (
            [int(x) for x in raw_id_cs if isinstance(x, int) and not isinstance(x, bool) and x > 0]
            if isinstance(raw_id_cs, list)
            else []
        )
        raw_q = cache_payload.get("cataloguer_q")
        cataloguer_q = str(raw_q).strip() if isinstance(raw_q, str) and raw_q.strip() else None
        raw_ed = cache_payload.get("edition")
        ed_str = str(raw_ed).strip() if isinstance(raw_ed, str) and raw_ed.strip() else None
        raw_pids = cache_payload.get("competitor_pids")
        comp_pids = (
            [int(x) for x in raw_pids if isinstance(x, int) and not isinstance(x, bool) and x > 0]
            if isinstance(raw_pids, list)
            else []
        )
        payload = {
            "id_cb": id_cb,
            "id_cs": id_cs[:6],
            "cataloguer_q": cataloguer_q,
            "edition": ed_str,
            "competitor_pids": comp_pids[:8],
        }

    if not payload.get("competitor_pids") and competitors:
        payload["competitor_pids"] = [
            int(c.product_id)
            for c in competitors[:8]
            if isinstance(getattr(c, "product_id", None), int) and c.product_id > 0
        ]
    if not payload.get("cataloguer_q") and game_title:
        payload["cataloguer_q"] = _build_search_query(game_title)
    if not payload.get("edition") and edition:
        payload["edition"] = str(edition).strip()

    key = plati_comp_cache_key(pid_clean)
    existing = await session.get(SystemSetting, key)
    existing_parsed = parse_plati_comp_cache(existing.value) if existing is not None else None

    excl_pids: list[int] = []
    if isinstance(cache_payload, dict) and "excluded_pids" in cache_payload:
        excl_pids = _parse_int_list(cache_payload.get("excluded_pids"))[:25]
    elif isinstance(existing_parsed, dict) and "excluded_pids" in existing_parsed:
        excl_pids = _parse_int_list(existing_parsed.get("excluded_pids"))[:25]
    if excl_pids:
        payload["excluded_pids"] = excl_pids

    if not payload.get("competitor_pids") and not payload.get("id_cb") and not payload.get("cataloguer_q"):
        return

    payload["ts"] = datetime.now(tz=timezone.utc).isoformat()
    serialized = json.dumps(payload, separators=(",", ":"))
    if existing is None:
        session.add(SystemSetting(key=key, value=serialized))
    else:
        existing.value = serialized
    await session.flush()


def _d(value: int | float | str | Decimal) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _round2(value: Decimal) -> Decimal:
    return value.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _resolve_xbox_cost(game: XboxGame) -> Decimal:
    raw = (
        game.us_sale_price_usd
        if game.is_on_sale and game.us_sale_price_usd is not None
        else game.us_list_price_usd
    )
    return _round2(_d(raw))


@dataclass(frozen=True, slots=True)
class AnomalyCompetitor:
    """An unpinned competitor ignored due to anomalous pricing."""

    product_id: int
    seller_name: str
    price_usd: Decimal
    reasons: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RepriceDecision:
    """Result of evaluating one listing against the lowest active competitor."""

    current_price_usd: Decimal
    target_price_usd: Decimal
    floor_price_usd: Decimal
    lowest_competitor_usd: Optional[Decimal]
    expected_net_profit_usd: Decimal
    action: RepriceAction
    stop_loss_hit: bool
    should_update: bool
    reason: str


@dataclass(slots=True)
class RepriceListingOutcome:
    """Per-listing execution outcome inside a repricer cycle."""

    listing_id: int
    digiseller_product_id: int
    xbox_product_id: str
    title: str
    xbox_us_price_usd: Decimal
    funding_rate: Decimal
    decision: RepriceDecision
    competitor_product_id: Optional[int] = None
    competitor_seller_name: Optional[str] = None
    applied: bool = False
    custom_floor_active: bool = False
    is_stocked: bool = False
    pinned_count: int = 0
    excluded_count: int = 0
    anomaly_flagged: bool = False
    anomalies: list[AnomalyCompetitor] = field(default_factory=list)
    stale_or_uncertain: bool = False


@dataclass(slots=True)
class RepriceRunResult:
    """Aggregated summary of a ``RepricerService.run_reprice_cycle`` run."""

    panic_stopped: bool = False
    dry_run: bool = False
    checked_count: int = 0
    skipped_paused_count: int = 0
    updated_count: int = 0
    stop_loss_count: int = 0
    anomaly_count: int = 0
    history_recorded_count: int = 0
    history_skipped_count: int = 0
    notification_suppressed: bool = False
    dashboard_edited: bool = False
    outcomes: list[RepriceListingOutcome] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def build_reprice_signature(dry_run: bool, outcome: RepriceListingOutcome) -> str:
    """Build per-listing deduplication signature for repricer notifications."""
    d = outcome.decision
    comp_price = (
        f"{d.lowest_competitor_usd:.2f}"
        if d.lowest_competitor_usd is not None
        else "none"
    )
    base = (
        f"{bool(dry_run)}:{d.action}:{d.current_price_usd:.2f}:"
        f"{d.target_price_usd:.2f}:{comp_price}:{bool(d.stop_loss_hit)}"
    )
    if outcome.anomaly_flagged and outcome.anomalies:
        anom_part = ",".join(
            f"{a.product_id}@{a.price_usd:.2f}" for a in outcome.anomalies
        )
        return f"{base}:anom={anom_part}"
    return base


async def save_reprice_signatures(
    session: AsyncSession,
    result: RepriceRunResult,
) -> None:
    """Persist ``REPRICE_LAST_SIG:{digiseller_product_id}`` and anomaly sigs for checked outcomes."""
    if not result.outcomes:
        return
    keys = [reprice_last_sig_key(item.digiseller_product_id) for item in result.outcomes]
    anom_pairs: list[tuple[str, str]] = []
    for item in result.outcomes:
        for anom in item.anomalies:
            akey = reprice_anomaly_sig_key(item.digiseller_product_id, anom.product_id)
            keys.append(akey)
            anom_pairs.append((akey, f"{anom.price_usd:.2f}"))

    existing_rows = (
        await session.scalars(
            select(SystemSetting).where(SystemSetting.key.in_(keys))
        )
    ).all()
    existing_by_key = {row.key: row for row in existing_rows}

    for item in result.outcomes:
        key = reprice_last_sig_key(item.digiseller_product_id)
        sig = build_reprice_signature(result.dry_run, item)
        row = existing_by_key.get(key)
        if row is None:
            new_row = SystemSetting(key=key, value=sig)
            session.add(new_row)
            existing_by_key[key] = new_row
        else:
            row.value = sig

    for akey, aval in anom_pairs:
        row = existing_by_key.get(akey)
        if row is None:
            new_row = SystemSetting(key=akey, value=aval)
            session.add(new_row)
            existing_by_key[akey] = new_row
        else:
            row.value = aval
    await session.flush()


def calculate_breakeven_sell_price(
    xbox_us_price_usd: int | float | str | Decimal,
    funding_rate: int | float | str | Decimal,
    total_fee_pct: int | float | str | Decimal,
) -> Decimal:
    """
    Compute the mathematical breakeven sell price ``net_cost / (1 - platform_fee_rate)``
    (rounded UP to 2dp) by delegating to ``calculate_min_sell_price(..., min_profit_usd=0)``
    in ``src/core/pricing.py``.
    """
    return calculate_min_sell_price(
        xbox_us_price_usd=xbox_us_price_usd,
        funding_rate=funding_rate,
        min_profit_usd=Decimal("0.00"),
        total_fee_pct=total_fee_pct,
    )


def _extract_sales_count_from_list2(entry: Any) -> Optional[int]:
    """Extract non-hidden sales count from a raw Digiseller ``list2`` entry."""
    if not isinstance(entry, dict):
        return None
    stats = entry.get("statistics") if isinstance(entry.get("statistics"), dict) else {}
    if stats.get("sales_hidden") in (1, "1", True) or entry.get("cnt_sell_hidden") in (1, "1", True):
        return None
    for raw in (
        stats.get("sales"),
        stats.get("sells"),
        entry.get("sales_count"),
        entry.get("cnt_sell"),
        entry.get("sales"),
    ):
        if raw is not None:
            try:
                val = int(raw)
                return val if val >= 0 else None
            except (TypeError, ValueError):
                continue
    return None


def compute_tiered_min_profit_usd(
    reference_price_usd: int | float | str | Decimal,
) -> Decimal:
    """
    Return the automatic price-tiered minimum profit margin:
    - < $20.00 (impulse): $1.00
    - $20.00 to < $50.00 (mid-ticket): $1.50
    - >= $50.00 (standard/AAA): $3.00
    """
    price = _d(reference_price_usd)
    if price < Decimal("20.00"):
        return Decimal("1.00")
    if price < Decimal("50.00"):
        return Decimal("1.50")
    return Decimal("3.00")


def compute_tiered_floor_price(
    xbox_us_price_usd: int | float | str | Decimal,
    funding_rate: int | float | str | Decimal,
    total_fee_pct: int | float | str | Decimal,
    *,
    tier_reference_price_usd: Optional[int | float | str | Decimal] = None,
) -> Decimal:
    """
    Compute the zero-touch repricer floor using the listing's price tier,
    strictly clamped >= mathematical breakeven + tier margin.
    """
    xbox_cost = _d(xbox_us_price_usd)
    rate = _d(funding_rate)
    fee_pct = _d(total_fee_pct)
    ref_price = (
        _d(tier_reference_price_usd)
        if tier_reference_price_usd is not None and _d(tier_reference_price_usd) > Decimal("0")
        else xbox_cost
    )
    tier_profit = compute_tiered_min_profit_usd(ref_price)
    breakeven = calculate_breakeven_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=rate,
        total_fee_pct=fee_pct,
    )
    min_sell_for_profit = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=rate,
        min_profit_usd=tier_profit,
        total_fee_pct=fee_pct,
    )
    return max(min_sell_for_profit, _round2(breakeven + tier_profit))


def compute_launch_undercut(
    competitor_price_usd: int | float | str | Decimal,
    *,
    min_undercut_usd: Optional[int | float | str | Decimal] = None,
    max_undercut_usd: Optional[int | float | str | Decimal] = None,
) -> Decimal:
    """
    Compute the 0-sales launch boost undercut:
    ``clamp(1.5% of competitor_price, REPRICER_LAUNCH_UNDERCUT_MIN_USD, MAX_USD)``.
    """
    lo = _round2(
        _d(
            min_undercut_usd
            if min_undercut_usd is not None
            else settings.repricer_launch_undercut_min_decimal
        )
    )
    hi = _round2(
        _d(
            max_undercut_usd
            if max_undercut_usd is not None
            else settings.repricer_launch_undercut_max_decimal
        )
    )
    pct_cut = _round2(_round2(_d(competitor_price_usd)) * Decimal("0.015"))
    return max(lo, min(hi, pct_cut))


def compute_reprice_decision(
    current_price_usd: int | float | str | Decimal,
    xbox_us_price_usd: int | float | str | Decimal,
    funding_rate: int | float | str | Decimal,
    lowest_active_competitor_usd: Optional[int | float | str | Decimal],
    min_profit_usd: int | float | str | Decimal,
    total_fee_pct: int | float | str | Decimal,
    undercut_usd: int | float | str | Decimal = Decimal("0.02"),
    min_change_usd: int | float | str | Decimal = Decimal("0.02"),
    custom_floor_price_usd: Optional[int | float | str | Decimal] = None,
    *,
    own_sales_count: Optional[int] = None,
    launch_undercut_min_usd: Optional[int | float | str | Decimal] = None,
    launch_undercut_max_usd: Optional[int | float | str | Decimal] = None,
    fail_closed_mode: Optional[Literal["stale", "uncertain", "no_competitor"]] = None,
) -> RepriceDecision:
    """
    Compute the safe repricing decision for one active listing.

    Guarantees ``target_price_usd >= floor_price_usd`` at all times using
    ``calculate_min_sell_price`` from ``src/core/pricing.py`` (or an explicit
    admin ``custom_floor_price_usd`` override clamped >= mathematical breakeven).
    Enforces fail-closed hold semantics when ``lowest_active_competitor_usd`` is None.
    """
    curr = _round2(_d(current_price_usd))
    xbox_cost = _d(xbox_us_price_usd)
    rate = _d(funding_rate)
    min_prof = _d(min_profit_usd)
    fee_pct = _d(total_fee_pct)
    undercut = _round2(_d(undercut_usd))
    min_change = _round2(_d(min_change_usd))

    if curr < Decimal("0"):
        raise ValueError(f"current_price_usd must be >= 0, got {curr}")
    if undercut < Decimal("0"):
        raise ValueError(f"undercut_usd must be >= 0, got {undercut}")
    if min_change < Decimal("0"):
        raise ValueError(f"min_change_usd must be >= 0, got {min_change}")

    breakeven_floor = calculate_breakeven_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=rate,
        total_fee_pct=fee_pct,
    )
    if custom_floor_price_usd is not None:
        custom_floor = _round2(_d(custom_floor_price_usd))
        if custom_floor <= Decimal("0.00"):
            raise ValueError(
                f"custom_floor_price_usd must be > 0, got {custom_floor}"
            )
        floor_price = max(custom_floor, breakeven_floor)
    else:
        floor_price = calculate_min_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=rate,
            min_profit_usd=min_prof,
            total_fee_pct=fee_pct,
        )

    comp_price: Optional[Decimal] = None
    stop_loss_hit = False

    if lowest_active_competitor_usd is None:
        if fail_closed_mode in ("stale", "uncertain"):
            if curr < breakeven_floor:
                target_price = floor_price
                action: RepriceAction = "recover_up"
                should_update = True
                reason = (
                    f"Competitor data {fail_closed_mode}, but current price (${curr:.2f}) "
                    f"< breakeven (${breakeven_floor:.2f}); stepping up to floor (${floor_price:.2f})."
                )
            else:
                target_price = curr
                action = "hold_stale" if fail_closed_mode == "stale" else "hold_uncertain"
                should_update = False
                reason = (
                    "Competitor cache stale and live refresh yielded no verified competitor; holding."
                    if fail_closed_mode == "stale"
                    else "Competitor data unavailable/uncertain; holding current price."
                )
        elif curr < floor_price:
            target_price = floor_price
            action = "recover_up"
            should_update = True
            reason = "No active competitors; raising below-floor price to safe minimum."
        else:
            target_price = curr
            action = "hold_no_competitor" if fail_closed_mode == "no_competitor" else "hold"
            should_update = False
            reason = "No active key competitors; holding current price."
    else:
        comp_price = _round2(_d(lowest_active_competitor_usd))
        is_launch_boost = own_sales_count is not None and int(own_sales_count) < 2
        eff_undercut = (
            compute_launch_undercut(
                comp_price,
                min_undercut_usd=launch_undercut_min_usd,
                max_undercut_usd=launch_undercut_max_usd,
            )
            if is_launch_boost
            else undercut
        )
        raw_candidate = _round2(comp_price - eff_undercut)
        candidate = (
            max(floor_price, raw_candidate)
            if (is_launch_boost and comp_price >= floor_price)
            else raw_candidate
        )
        launch_note = (
            f" [0-sales launch boost, sales={int(own_sales_count)}]"
            if is_launch_boost and own_sales_count is not None
            else ""
        )

        if candidate >= floor_price:
            if curr < floor_price:
                target_price = candidate
                action = "recover_up"
                should_update = True
                reason = "Raising below-floor price to match market safely."
            elif abs(candidate - curr) < min_change:
                target_price = curr
                action = "hold"
                should_update = False
                reason = "Price delta below REPRICER_MIN_CHANGE_USD; holding."
            elif candidate < curr:
                target_price = candidate
                action = "undercut"
                should_update = True
                reason = f"Undercutting competitor (${comp_price:.2f}) by ${eff_undercut:.2f}{launch_note}."
            else:
                target_price = candidate
                action = "recover_up"
                should_update = True
                reason = f"Recovering price upward toward competitor (${comp_price:.2f} - ${eff_undercut:.2f}){launch_note}."
        else:
            # Competitor breached our hard stop-loss floor — never sell at a loss
            stop_loss_hit = True
            target_price = floor_price
            if curr < floor_price:
                action = "recover_up"
                should_update = True
                reason = (
                    f"Competitor (${comp_price:.2f}) below floor (${floor_price:.2f}); "
                    "raising to stop-loss floor."
                )
            elif abs(curr - floor_price) < min_change:
                action = "hold"
                should_update = False
                reason = (
                    f"Competitor (${comp_price:.2f}) breached stop-loss floor (${floor_price:.2f}); "
                    "already pinned at floor."
                )
            else:
                action = "stop_loss"
                should_update = True
                reason = (
                    f"Competitor (${comp_price:.2f}) breached stop-loss floor (${floor_price:.2f}); "
                    "pinning to floor."
                )

    expected_profit = calculate_net_profit(
        sell_price_usd=target_price,
        xbox_us_price_usd=xbox_cost,
        funding_rate=rate,
        total_fee_pct=fee_pct,
    )

    return RepriceDecision(
        current_price_usd=curr,
        target_price_usd=target_price,
        floor_price_usd=floor_price,
        lowest_competitor_usd=comp_price,
        expected_net_profit_usd=expected_profit,
        action=action,
        stop_loss_hit=stop_loss_hit,
        should_update=should_update,
        reason=reason,
    )


def _is_eligible_competitor(
    comp: CompetitorListing,
    *,
    own_product_id: int,
    own_seller_id: int,
    excluded_ids: Optional[set[int]] = None,
) -> bool:
    """Strictly exclude own seller/listing ID, excluded IDs, out-of-stock, and invalid prices."""
    if own_seller_id > 0 and comp.seller_id is not None and comp.seller_id == own_seller_id:
        return False
    if comp.product_id == own_product_id:
        return False
    if excluded_ids and comp.product_id in excluded_ids:
        return False
    if getattr(comp, "is_available", 1) in (0, "0", False):
        return False
    if getattr(comp, "in_stock", 1) in (0, "0", False):
        return False
    if comp.price_usd <= Decimal("0.00"):
        return False
    return True


def _decimal_median(values: Sequence[Decimal]) -> Optional[Decimal]:
    if not values:
        return None
    ordered = sorted(values)
    n = len(ordered)
    mid = n // 2
    if n % 2 == 1:
        return ordered[mid]
    return _round2((ordered[mid - 1] + ordered[mid]) / Decimal("2"))


def evaluate_competitor_anomalies(
    competitors: Sequence[CompetitorListing],
    *,
    pinned_ids: set[int],
    effective_cost_or_us_usd: Decimal,
    anomaly_cost_ratio: Decimal,
    anomaly_peer_ratio: Decimal,
) -> tuple[list[CompetitorListing], list[AnomalyCompetitor]]:
    """
    Separate verified competitors from unpinned anomalous outliers.

    Pinned competitors (``comp.product_id in pinned_ids``) are trusted and never
    rejected by anomaly heuristics. Unpinned competitors are flagged if their
    price is ``< anomaly_cost_ratio`` (45%) of effective cost / Xbox US price OR
    ``< anomaly_peer_ratio`` (60%) of median verified pinned peer price.
    """
    pinned_prices = [
        _round2(_d(comp.price_usd))
        for comp in competitors
        if comp.product_id in pinned_ids and comp.price_usd > Decimal("0.00")
    ]
    pinned_median = _decimal_median(pinned_prices)
    cost_cutoff = (
        _round2(effective_cost_or_us_usd * anomaly_cost_ratio)
        if effective_cost_or_us_usd > Decimal("0.00") and anomaly_cost_ratio > Decimal("0")
        else None
    )
    peer_cutoff = (
        _round2(pinned_median * anomaly_peer_ratio)
        if pinned_median is not None and pinned_median > Decimal("0.00") and anomaly_peer_ratio > Decimal("0")
        else None
    )

    verified: list[CompetitorListing] = []
    anomalies: list[AnomalyCompetitor] = []
    for comp in competitors:
        if comp.product_id in pinned_ids:
            verified.append(comp)
            continue

        price = _round2(_d(comp.price_usd))
        reasons: list[str] = []
        if cost_cutoff is not None and price < cost_cutoff:
            reasons.append(
                f"${price:.2f} < {int((anomaly_cost_ratio * Decimal('100')).to_integral_value())}% of cost/US (${effective_cost_or_us_usd:.2f})"
            )
        if peer_cutoff is not None and pinned_median is not None and price < peer_cutoff:
            reasons.append(
                f"${price:.2f} < {int((anomaly_peer_ratio * Decimal('100')).to_integral_value())}% of pinned median (${pinned_median:.2f})"
            )

        if reasons:
            seller_label = (
                str(comp.seller_name).strip()
                if getattr(comp, "seller_name", None) and str(comp.seller_name).strip()
                else (f"Seller #{comp.seller_id}" if comp.seller_id else f"Product #{comp.product_id}")
            )
            anomalies.append(
                AnomalyCompetitor(
                    product_id=int(comp.product_id),
                    seller_name=seller_label,
                    price_usd=price,
                    reasons=tuple(reasons),
                )
            )
        else:
            verified.append(comp)

    return verified, anomalies


async def record_throttled_competitor_history(
    session: AsyncSession,
    observations: Sequence[tuple[str, Optional[int], CompetitorListing]],
    *,
    now_utc: datetime,
    throttle_minutes: int = HISTORY_THROTTLE_MINUTES,
) -> tuple[int, int]:
    """
    Append observed valid competitors into ``CompetitorPriceHistory`` ONLY when
    no snapshot for that ``plati_product_id`` exists in the trailing
    ``throttle_minutes`` (60m) OR its ``price_usd`` / ``in_stock`` changed.
    """
    if not observations:
        return 0, 0

    deduped: dict[int, tuple[str, Optional[int], CompetitorListing]] = {}
    for xbox_pid, facet_id, comp in observations:
        pid = int(comp.product_id)
        if pid <= 0:
            continue
        if pid not in deduped or comp.price_usd < deduped[pid][2].price_usd:
            deduped[pid] = (xbox_pid, facet_id, comp)

    if not deduped:
        return 0, 0

    observed_pids = list(deduped.keys())
    cutoff = now_utc - timedelta(minutes=max(1, int(throttle_minutes)))
    recent_rows = (
        await session.scalars(
            select(CompetitorPriceHistory)
            .where(
                CompetitorPriceHistory.plati_product_id.in_(observed_pids),
                CompetitorPriceHistory.observed_at >= cutoff,
            )
            .order_by(
                CompetitorPriceHistory.observed_at.desc(),
                CompetitorPriceHistory.id.desc(),
            )
        )
    ).all()

    latest_by_pid: dict[int, CompetitorPriceHistory] = {}
    for row in recent_rows:
        pid = int(row.plati_product_id)
        if pid not in latest_by_pid:
            latest_by_pid[pid] = row

    recorded = 0
    skipped = 0
    for pid, (xbox_pid, facet_id, comp) in deduped.items():
        new_price = _round2(_d(comp.price_usd))
        new_in_stock = True
        latest = latest_by_pid.get(pid)
        if latest is not None:
            latest_obs = _ensure_utc(latest.observed_at)
            within_window = latest_obs is not None and (now_utc - latest_obs) < timedelta(
                minutes=max(1, int(throttle_minutes))
            )
            latest_price = _round2(_d(latest.price_usd))
            if (
                within_window
                and latest_price == new_price
                and bool(latest.in_stock) == new_in_stock
            ):
                skipped += 1
                continue

        raw_sales = int(getattr(comp, "sales_count", 0) or 0)
        session.add(
            CompetitorPriceHistory(
                xbox_product_id=xbox_pid[:32],
                plati_product_id=pid,
                seller_id=int(comp.seller_id) if comp.seller_id else None,
                seller_name=(getattr(comp, "seller_name", "") or "").strip()[:128],
                title=(getattr(comp, "title", "") or f"Product #{pid}").strip()[:512],
                edition=(getattr(comp, "edition", None) or "").strip()[:64] or None,
                delivery_type="key_25digit",
                price_usd=float(new_price),
                sales_count=max(0, raw_sales),
                sales_hidden=(raw_sales < 0),
                recent_reviews_7d=None,
                in_stock=new_in_stock,
                category_facet_id=int(facet_id) if facet_id and facet_id > 0 else None,
                observed_at=now_utc,
            )
        )
        recorded += 1

    if recorded > 0:
        await session.flush()
    return recorded, skipped


def build_reprice_alert_keyboard(
    result: RepriceRunResult,
) -> Optional[InlineKeyboardMarkup]:
    """
    Attach inline ``[⏸️ إيقاف الإعلان مؤقتاً]`` buttons for stop-loss alerts and
    ``[🚫 استبعاد]`` / ``[📌 تثبيت كمنافس]`` buttons for price anomaly alerts.
    """
    rows: list[list[InlineKeyboardButton]] = []
    stop_loss_items = [item for item in result.outcomes if item.decision.stop_loss_hit]
    single_sl = len(stop_loss_items) == 1
    for item in stop_loss_items:
        label = (
            "⏸️ إيقاف الإعلان مؤقتاً"
            if single_sl
            else f"⏸️ إيقاف الإعلان مؤقتاً (#{item.digiseller_product_id})"
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=label,
                    callback_data=f"pause_listing:{item.listing_id}",
                )
            ]
        )

    anomaly_pairs = [
        (item.digiseller_product_id, anom)
        for item in result.outcomes
        if item.anomaly_flagged
        for anom in item.anomalies
    ]
    single_anom = len(anomaly_pairs) == 1
    for listing_pid, anom in anomaly_pairs[:10]:
        excl_text = (
            "🚫 استبعاد" if single_anom else f"🚫 استبعاد #{anom.product_id}"
        )
        pin_text = (
            "📌 تثبيت كمنافس" if single_anom else f"📌 تثبيت كمنافس #{anom.product_id}"
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=excl_text,
                    callback_data=f"reprice_exclude:{listing_pid}:{anom.product_id}",
                ),
                InlineKeyboardButton(
                    text=pin_text,
                    callback_data=f"reprice_pin:{listing_pid}:{anom.product_id}",
                ),
            ]
        )

    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


def format_reprice_summary(result: RepriceRunResult) -> str:
    """Format a concise bilingual Telegram summary of a repricing cycle."""
    if result.panic_stopped:
        return (
            "⛔ PANIC_STOP is active — auto-repricer skipped.\n"
            "الإيقاف الطارئ مفعل — تم إيقاف تحديث الأسعار."
        )

    mode_tag = " [DRY_RUN]" if result.dry_run else ""
    lines = [
        f"⚡ Auto-Repricer Summary{mode_tag} | ملخص تحديث الأسعار\n",
        f"• Active listings checked: {result.checked_count}",
        f"• Price updates {'simulated' if result.dry_run else 'applied'}: {result.updated_count}",
        f"• Stop-loss floor alerts: {result.stop_loss_count}",
    ]
    if result.skipped_paused_count > 0:
        lines.append(
            f"• Repricer-paused (external/manual pricing): {result.skipped_paused_count}"
        )
    if result.anomaly_count > 0:
        lines.append(f"• Anomalous competitors ignored: {result.anomaly_count}")

    changed = [item for item in result.outcomes if item.decision.should_update]
    if changed:
        lines.append("\n💱 Price Changes:")
        for item in changed[:15]:
            d = item.decision
            arrow = "📉" if d.target_price_usd < d.current_price_usd else "📈"
            if d.lowest_competitor_usd is not None:
                comp_label = item.competitor_seller_name or (
                    f"#{item.competitor_product_id}"
                    if item.competitor_product_id is not None
                    else "Competitor"
                )
                comp_str = f"{comp_label} @ ${d.lowest_competitor_usd:.2f}"
            else:
                comp_str = "none"
            floor_tag = " [Custom]" if item.custom_floor_active else ""
            lines.append(
                f"  {arrow} #{item.digiseller_product_id} {item.title}\n"
                f"    • Price: ${d.current_price_usd:.2f} → ${d.target_price_usd:.2f} [{d.action}]\n"
                f"    • Competitor: {comp_str} | Hard Stop-Loss Floor: ${d.floor_price_usd:.2f}{floor_tag} | "
                f"Expected Net Profit: ${d.expected_net_profit_usd:.2f}"
            )

    stop_losses = [item for item in result.outcomes if item.decision.stop_loss_hit]
    if stop_losses:
        lines.append("\n🛑 STOP-LOSS ALERTS (Pinned at Floor) | تنبيه حد الخسارة:")
        for item in stop_losses:
            d = item.decision
            if d.lowest_competitor_usd is not None:
                comp_label = item.competitor_seller_name or (
                    f"#{item.competitor_product_id}"
                    if item.competitor_product_id is not None
                    else "Competitor"
                )
                comp_str = f"{comp_label} @ ${d.lowest_competitor_usd:.2f}"
            else:
                comp_str = "N/A"
            floor_tag = " [Custom]" if item.custom_floor_active else ""
            lines.append(
                f"  • #{item.digiseller_product_id} {item.title}\n"
                f"    • Price: ${d.current_price_usd:.2f} → ${d.target_price_usd:.2f} | "
                f"Competitor {comp_str} < Floor ${d.floor_price_usd:.2f}{floor_tag} | "
                f"Expected Net Profit: ${d.expected_net_profit_usd:.2f}"
            )

    anomaly_items = [item for item in result.outcomes if item.anomaly_flagged and item.anomalies]
    if anomaly_items:
        lines.append(
            "\n🚨 UNPINNED PRICE ANOMALY ALERTS (Ignored) | تنبيه سعر شاذ غير مثبت:"
        )
        for item in anomaly_items:
            for anom in item.anomalies[:5]:
                reason_str = "; ".join(anom.reasons) if anom.reasons else "anomalous_price"
                lines.append(
                    f"  • #{item.digiseller_product_id} {item.title}\n"
                    f"    • Ignored competitor #{anom.product_id} ({anom.seller_name}) @ ${anom.price_usd:.2f} [{reason_str}]\n"
                    f"    • Current action: {item.decision.action} (${item.decision.target_price_usd:.2f})"
                )

    fail_closed_holds = [
        item
        for item in result.outcomes
        if item.decision.action in ("hold_stale", "hold_uncertain", "hold_no_competitor")
    ]
    if fail_closed_holds:
        lines.append("\n🛡️ Fail-Closed Holds | الإبقاء الآمن للسعر:")
        for item in fail_closed_holds[:10]:
            d = item.decision
            lines.append(
                f"  • #{item.digiseller_product_id} {item.title}: "
                f"${d.current_price_usd:.2f} [{d.action}] ({d.reason})"
            )

    if result.errors:
        lines.append("\n⚠️ Errors:")
        for err in result.errors[:5]:
            lines.append(f"  • {err}")

    return "\n".join(lines)


async def _resolve_default_funding_rate(session: AsyncSession) -> Decimal:
    setting = await session.get(SystemSetting, "DEFAULT_FUNDING_RATE")
    if setting is not None:
        try:
            val = float(setting.value.strip())
            if math.isfinite(val) and 0.0 < val <= 1.0:
                return Decimal(str(val))
        except ValueError:
            pass
    return settings.default_funding_rate_decimal


def _hydrate_pinned_from_list2(
    pinned_ids: Sequence[int],
    list2_map: dict[int, dict[str, Any]],
    *,
    target_edition: Optional[str],
    own_product_id: int,
    own_seller_id: int,
    excluded_set: set[int],
) -> list[CompetitorListing]:
    out: list[CompetitorListing] = []
    for pid in pinned_ids:
        if pid in excluded_set or pid == own_product_id:
            continue
        raw_l2 = list2_map.get(pid)
        if raw_l2 is None:
            continue
        parsed = parse_product_data_payload(
            raw_l2,
            target_edition=target_edition,
            match_edition=False,
        )
        if parsed is None:
            continue
        if (
            own_seller_id > 0
            and parsed["seller_id"] is not None
            and int(parsed["seller_id"]) == own_seller_id
        ):
            continue
        out.append(
            CompetitorListing(
                product_id=pid,
                title=parsed["title"],
                price_usd=parsed["price_usd"],
                sales_count=parsed["sales_count"],
                positive_reviews=parsed["positive_reviews"],
                seller_name=parsed["seller_name"],
                seller_id=parsed["seller_id"],
                category_id=parsed["category_id"],
                section_id=parsed["section_id"],
                edition=extract_edition(parsed["title"]) if parsed.get("title") else None,
            )
        )
    return out


class RepricerService:
    """Fail-closed competitive repricer with pinned competitors & hard stop-loss protection."""

    def __init__(
        self,
        *,
        undercut_usd: Optional[Decimal] = None,
        min_change_usd: Optional[Decimal] = None,
        strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    ) -> None:
        self._undercut_usd = undercut_usd
        self._min_change_usd = min_change_usd
        self._strategy = strategy

    async def run_reprice_cycle(
        self,
        session: AsyncSession,
        plati_analyzer: PlatiAnalyzer,
        digiseller_client: DigisellerClient,
        bot: Any = None,
        *,
        admin_id: Optional[int] = None,
        now: Optional[datetime] = None,
        notify_on_no_changes: bool = False,
        digiseller_product_ids: Optional[Sequence[int]] = None,
    ) -> RepriceRunResult:
        """
        Evaluate active ``DigisellerListing`` rows (or only ``digiseller_product_ids``
        when specified) against active Plati key competitors, enforce fail-closed
        staleness/anomaly rules, log throttled price history, push safe bulk price
        updates, and emit deduplicated Telegram alerts.
        """
        result = RepriceRunResult(dry_run=bool(settings.DRY_RUN))

        if await is_panic_stopped(session):
            logger.warning("RepricerService: PANIC_STOP is active — aborting cycle.")
            result.panic_stopped = True
            return result

        now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
        default_rate = await _resolve_default_funding_rate(session)
        accounts = (
            await session.scalars(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).all()

        stmt = (
            select(DigisellerListing, XboxGame, InventoryLot)
            .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .outerjoin(
                InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
            )
            .where(DigisellerListing.is_active.is_(True))
        )
        if digiseller_product_ids is not None:
            target_ids = [int(pid) for pid in digiseller_product_ids]
            if not target_ids:
                return result
            stmt = stmt.where(DigisellerListing.digiseller_product_id.in_(target_ids))

        active_rows = (
            await session.execute(stmt.order_by(DigisellerListing.id.asc()))
        ).all()

        if active_rows:
            pause_keys = [
                reprice_paused_key(listing.digiseller_product_id)
                for listing, _, _ in active_rows
            ]
            pause_rows = (
                await session.scalars(
                    select(SystemSetting).where(SystemSetting.key.in_(pause_keys))
                )
            ).all()
            paused_pid_set = {
                int(row.key[len(REPRICE_PAUSED_PREFIX) :])
                for row in pause_rows
                if row.key.startswith(REPRICE_PAUSED_PREFIX)
                and row.key[len(REPRICE_PAUSED_PREFIX) :].isdigit()
                and is_reprice_paused_value(row.value)
            }
            if paused_pid_set:
                skipped_pids = [
                    listing.digiseller_product_id
                    for listing, _, _ in active_rows
                    if listing.digiseller_product_id in paused_pid_set
                ]
                result.skipped_paused_count = len(skipped_pids)
                logger.info(
                    "RepricerService: skipping {} REPRICE_PAUSED listing(s): {}",
                    len(skipped_pids),
                    skipped_pids,
                )
                active_rows = [
                    row
                    for row in active_rows
                    if row[0].digiseller_product_id not in paused_pid_set
                ]

        result.checked_count = len(active_rows)
        if not active_rows:
            return result

        undercut = (
            self._undercut_usd
            if self._undercut_usd is not None
            else settings.repricer_undercut_decimal
        )
        min_change = (
            self._min_change_usd
            if self._min_change_usd is not None
            else settings.repricer_min_change_decimal
        )
        min_profit = settings.min_net_profit_decimal
        total_fee = settings.total_fee_decimal
        own_seller_id = int(settings.DIGISELLER_SELLER_ID or 0)
        max_cache_age_hours = int(settings.REPRICER_MAX_CACHE_AGE_HOURS)
        cost_ratio = settings.repricer_anomaly_cost_ratio_decimal
        peer_ratio = settings.repricer_anomaly_peer_ratio_decimal

        prices_to_update: dict[int, Decimal] = {}
        listing_by_digi_pid: dict[int, DigisellerListing] = {}
        outcome_by_digi_pid: dict[int, RepriceListingOutcome] = {}

        # Batch-load PLATI_COMP_CACHE:{xbox_product_id} and LISTING_FLOOR:{pid} entries
        cache_keys = [plati_comp_cache_key(game.product_id) for _, game, _ in active_rows]
        cache_rows = (
            await session.scalars(
                select(SystemSetting).where(SystemSetting.key.in_(cache_keys))
            )
        ).all()
        cached_by_xbox_pid: dict[str, dict[str, Any]] = {}
        for row in cache_rows:
            parsed_cache = parse_plati_comp_cache(row.value)
            if parsed_cache is not None and row.key.startswith(PLATI_COMP_CACHE_PREFIX):
                cached_by_xbox_pid[row.key[len(PLATI_COMP_CACHE_PREFIX) :]] = parsed_cache

        floor_keys = [
            listing_floor_key(listing.digiseller_product_id) for listing, _, _ in active_rows
        ]
        floor_rows = (
            await session.scalars(
                select(SystemSetting).where(SystemSetting.key.in_(floor_keys))
            )
        ).all()
        custom_floors_by_digi_pid: dict[int, Decimal] = {}
        for row in floor_rows:
            if row.key.startswith(LISTING_FLOOR_PREFIX):
                raw_pid = row.key[len(LISTING_FLOOR_PREFIX) :]
                if raw_pid.isdigit():
                    parsed_floor = parse_listing_floor(row.value)
                    if parsed_floor is not None:
                        custom_floors_by_digi_pid[int(raw_pid)] = parsed_floor

        # Precompute pinned, excluded & staleness metadata per listing
        row_meta_by_digi_pid: dict[int, dict[str, Any]] = {}
        for listing, game, _ in active_rows:
            pinned_ids = parse_competitor_id_list(getattr(listing, "pinned_competitor_ids", None))
            pinned_set = set(pinned_ids)
            listing_excl_ids = parse_competitor_id_list(
                getattr(listing, "excluded_competitor_ids", None)
            )
            cache_entry = cached_by_xbox_pid.get(game.product_id.upper())
            cache_excl_ids = _parse_int_list((cache_entry or {}).get("excluded_pids"))
            effective_excl_set = (
                set(listing_excl_ids)
                | (set(cache_excl_ids) - pinned_set)
                | {int(listing.digiseller_product_id)}
            )
            cached_comp_pids = _parse_int_list((cache_entry or {}).get("competitor_pids"))
            batch_pids = [
                pid
                for pid in dict.fromkeys([*pinned_ids, *cached_comp_pids])
                if pid not in effective_excl_set
            ]
            cache_stale = is_cache_stale(
                cache_entry, now_utc=now_utc, max_age_hours=max_cache_age_hours
            )
            row_meta_by_digi_pid[listing.digiseller_product_id] = {
                "pinned_ids": pinned_ids,
                "pinned_set": pinned_set,
                "listing_excl_ids": listing_excl_ids,
                "cache_excl_ids": cache_excl_ids,
                "effective_excl_set": effective_excl_set,
                "cache_entry": cache_entry,
                "cached_comp_pids": cached_comp_pids,
                "batch_pids": batch_pids,
                "cache_stale": cache_stale,
            }

        analyzer_dict = getattr(plati_analyzer, "__dict__", {})
        use_fast_hybrid = "find_key_competitors" not in analyzer_dict and (
            type(plati_analyzer) is PlatiAnalyzer
            or "fetch_products_list2" in analyzer_dict
            or "refresh_cached_competitors" in analyzer_dict
        )

        competitors_by_digi_pid: dict[int, list[CompetitorListing]] = {}
        updated_caches: dict[str, dict[str, Any]] = {}
        errors_by_digi_pid: dict[int, Exception] = {}
        uncertain_by_digi_pid: dict[int, str] = {}
        own_sales_by_pid: dict[int, int] = {}

        if use_fast_hybrid:
            all_batch_pids: list[int] = list(
                dict.fromkeys(
                    cpid
                    for listing, _, _ in active_rows
                    for cpid in row_meta_by_digi_pid[listing.digiseller_product_id]["batch_pids"]
                )
            )

            prefetched_list2: dict[int, dict[str, Any]] = {}
            list2_batch_failed = False
            list2_error_detail: Optional[str] = None
            own_pids = [
                int(l.digiseller_product_id)
                for l, _, _ in active_rows
                if int(l.digiseller_product_id or 0) > 0
            ]
            request_list2_pids = (
                list(dict.fromkeys([*all_batch_pids, *own_pids]))
                if all_batch_pids
                else []
            )
            if request_list2_pids:
                try:
                    prefetched_list2 = await plati_analyzer.fetch_products_list2(request_list2_pids)
                    if getattr(plati_analyzer, "last_list2_failed", False):
                        list2_batch_failed = True
                        list2_error_detail = "POST /api/products/list2 failed or timed out"
                except Exception as exc:
                    logger.warning("Repricer shared list2 batch failed: {}", exc)
                    list2_batch_failed = True
                    list2_error_detail = str(exc)

            for opid in own_pids:
                sc = _extract_sales_count_from_list2(prefetched_list2.get(opid))
                if sc is not None:
                    own_sales_by_pid[opid] = sc

            refresh_params = set(
                inspect.signature(plati_analyzer.refresh_cached_competitors).parameters.keys()
            )
            conc_sem = asyncio.Semaphore(5)

            async def _fetch_row_fast(listing: DigisellerListing, game: XboxGame) -> None:
                async with conc_sem:
                    meta = row_meta_by_digi_pid[listing.digiseller_product_id]
                    cache_entry = meta["cache_entry"]
                    pinned_ids: list[int] = meta["pinned_ids"]
                    effective_excl_set: set[int] = meta["effective_excl_set"]
                    batch_pids: list[int] = meta["batch_pids"]

                    if list2_batch_failed and batch_pids:
                        uncertain_by_digi_pid[listing.digiseller_product_id] = (
                            list2_error_detail or "list2_failed"
                        )
                        return

                    pinned_cb = getattr(listing, "pinned_plati_id_cb", None)
                    pinned_c = getattr(listing, "pinned_plati_id_c", None)
                    has_pinned_facets = bool(
                        pinned_cb and pinned_cb > 0 and pinned_c and pinned_c > 0
                    )

                    try:
                        if cache_entry is not None or has_pinned_facets:
                            eff_id_cb = (
                                int(pinned_cb)
                                if pinned_cb and pinned_cb > 0
                                else (cache_entry or {}).get("id_cb")
                            )
                            eff_id_cs = (
                                [int(pinned_c)]
                                if pinned_c and pinned_c > 0
                                else list((cache_entry or {}).get("id_cs") or [])
                            )
                            eff_cache = {
                                "id_cb": eff_id_cb,
                                "id_cs": eff_id_cs,
                                "cataloguer_q": (
                                    (cache_entry or {}).get("cataloguer_q")
                                    or _build_search_query(game.title)
                                ),
                                "edition": (cache_entry or {}).get("edition") or game.edition,
                                "competitor_pids": meta["cached_comp_pids"],
                                "excluded_pids": [
                                    pid
                                    for pid in (
                                        set(meta["listing_excl_ids"]) | set(meta["cache_excl_ids"])
                                    )
                                    if pid not in meta["pinned_set"]
                                ],
                                "ts": (cache_entry or {}).get("ts"),
                            }
                            call_kwargs: dict[str, Any] = {
                                "edition": game.edition,
                                "cache_payload": eff_cache,
                                "prefetched_list2": prefetched_list2,
                            }
                            if "pinned_pids" in refresh_params:
                                call_kwargs["pinned_pids"] = pinned_ids
                            if "excluded_pids" in refresh_params:
                                call_kwargs["excluded_pids"] = list(effective_excl_set)
                            if "prefetched_pids" in refresh_params:
                                call_kwargs["prefetched_pids"] = all_batch_pids
                            comps, new_cache = await plati_analyzer.refresh_cached_competitors(
                                game.title,
                                **call_kwargs,
                            )
                            if getattr(plati_analyzer, "last_list2_failed", False) and not comps:
                                uncertain_by_digi_pid[listing.digiseller_product_id] = (
                                    "POST /api/products/list2 failed or timed out"
                                )
                                return
                        elif pinned_ids and prefetched_list2:
                            pinned_comps = _hydrate_pinned_from_list2(
                                pinned_ids,
                                prefetched_list2,
                                target_edition=game.edition,
                                own_product_id=listing.digiseller_product_id,
                                own_seller_id=own_seller_id,
                                excluded_set=effective_excl_set,
                            )
                            if pinned_comps:
                                comps = pinned_comps
                                new_cache = {
                                    "id_cb": int(pinned_cb) if pinned_cb and pinned_cb > 0 else None,
                                    "id_cs": [int(pinned_c)] if pinned_c and pinned_c > 0 else [],
                                    "cataloguer_q": _build_search_query(game.title),
                                    "edition": game.edition,
                                    "competitor_pids": [int(c.product_id) for c in comps[:8]],
                                }
                            else:
                                comps = await plati_analyzer.find_key_competitors(
                                    game.title,
                                    edition=game.edition,
                                )
                                new_cache = plati_analyzer.get_last_discovery_meta(
                                    game.title,
                                    game.edition,
                                )
                                if getattr(plati_analyzer, "last_list2_failed", False) and not comps:
                                    uncertain_by_digi_pid[listing.digiseller_product_id] = (
                                        "POST /api/products/list2 failed or timed out"
                                    )
                                    return
                        else:
                            comps = await plati_analyzer.find_key_competitors(
                                game.title,
                                edition=game.edition,
                            )
                            new_cache = plati_analyzer.get_last_discovery_meta(
                                game.title,
                                game.edition,
                            )
                            if getattr(plati_analyzer, "last_list2_failed", False) and not comps:
                                uncertain_by_digi_pid[listing.digiseller_product_id] = (
                                    "POST /api/products/list2 failed or timed out"
                                )
                                return

                        competitors_by_digi_pid[listing.digiseller_product_id] = comps
                        if new_cache:
                            updated_caches[game.product_id] = new_cache
                    except Exception as exc:
                        errors_by_digi_pid[listing.digiseller_product_id] = exc

            await asyncio.gather(
                *(_fetch_row_fast(listing, game) for listing, game, _ in active_rows)
            )
        else:
            for listing, game, _ in active_rows:
                try:
                    comps = await plati_analyzer.find_key_competitors(
                        game.title,
                        edition=game.edition,
                    )
                    competitors_by_digi_pid[listing.digiseller_product_id] = comps
                except Exception as exc:
                    errors_by_digi_pid[listing.digiseller_product_id] = exc

        cache_dirty = False
        history_observations: list[tuple[str, Optional[int], CompetitorListing]] = []

        for listing, game, lot in active_rows:
            meta = row_meta_by_digi_pid[listing.digiseller_product_id]
            pinned_set: set[int] = meta["pinned_set"]
            effective_excl_set: set[int] = meta["effective_excl_set"]
            cache_stale: bool = meta["cache_stale"]

            xbox_cost, eff_rate, is_stocked = resolve_listing_cost_and_rate(
                listing,
                game,
                accounts,
                inventory_lot=lot,
                now=now_utc,
                strategy=self._strategy,
                default_rate=default_rate,
            )
            custom_floor = custom_floors_by_digi_pid.get(listing.digiseller_product_id)

            fetch_err = errors_by_digi_pid.get(listing.digiseller_product_id)
            uncertain_err = uncertain_by_digi_pid.get(listing.digiseller_product_id)
            if fetch_err is not None or uncertain_err is not None:
                err_msg = str(fetch_err or uncertain_err)
                logger.error(
                    "Repricer fail-closed hold for listing #{} ({}): {}",
                    listing.digiseller_product_id,
                    game.title,
                    err_msg,
                )
                result.errors.append(
                    f"#{listing.digiseller_product_id} ({game.title}): {err_msg}"
                )
                fail_mode: Literal["stale", "uncertain"] = (
                    "stale" if cache_stale else "uncertain"
                )
                decision = compute_reprice_decision(
                    current_price_usd=listing.current_price_usd,
                    xbox_us_price_usd=xbox_cost,
                    funding_rate=eff_rate,
                    lowest_active_competitor_usd=None,
                    min_profit_usd=min_profit,
                    total_fee_pct=total_fee,
                    undercut_usd=undercut,
                    min_change_usd=min_change,
                    custom_floor_price_usd=custom_floor,
                    own_sales_count=own_sales_by_pid.get(listing.digiseller_product_id),
                    fail_closed_mode=fail_mode,
                )
                outcome = RepriceListingOutcome(
                    listing_id=listing.id,
                    digiseller_product_id=listing.digiseller_product_id,
                    xbox_product_id=game.product_id,
                    title=game.title,
                    xbox_us_price_usd=xbox_cost,
                    funding_rate=eff_rate,
                    decision=decision,
                    custom_floor_active=(custom_floor is not None),
                    is_stocked=is_stocked,
                    pinned_count=len(meta["pinned_ids"]),
                    excluded_count=len(meta["listing_excl_ids"]),
                    stale_or_uncertain=True,
                )
                result.outcomes.append(outcome)
                if decision.should_update:
                    prices_to_update[listing.digiseller_product_id] = decision.target_price_usd
                    listing_by_digi_pid[listing.digiseller_product_id] = listing
                    outcome_by_digi_pid[listing.digiseller_product_id] = outcome
                continue

            raw_competitors = competitors_by_digi_pid.get(listing.digiseller_product_id, [])

            filtered = [
                comp
                for comp in raw_competitors
                if _is_eligible_competitor(
                    comp,
                    own_product_id=listing.digiseller_product_id,
                    own_seller_id=own_seller_id,
                    excluded_ids=effective_excl_set,
                )
            ]
            filtered.sort(key=lambda c: (c.price_usd, -max(0, getattr(c, "sales_count", 0))))

            verified_comps, anomalies = evaluate_competitor_anomalies(
                filtered,
                pinned_ids=pinned_set,
                effective_cost_or_us_usd=xbox_cost,
                anomaly_cost_ratio=cost_ratio,
                anomaly_peer_ratio=peer_ratio,
            )

            if use_fast_hybrid and verified_comps:
                raw_new_cache = updated_caches.get(game.product_id)
                verified_pids = [
                    int(c.product_id)
                    for c in verified_comps[:8]
                    if getattr(c, "product_id", 0) > 0
                ]
                new_cache_payload = (
                    {**raw_new_cache, "competitor_pids": verified_pids}
                    if isinstance(raw_new_cache, dict)
                    else None
                )
                if new_cache_payload is not None or verified_comps:
                    await save_plati_comp_cache(
                        session,
                        game.product_id,
                        new_cache_payload,
                        competitors=verified_comps,
                        game_title=game.title,
                        edition=game.edition,
                    )
                    cache_dirty = True

            facet_hint = getattr(listing, "pinned_plati_id_c", None)
            if not facet_hint:
                c_entry = meta["cache_entry"] or {}
                c_ids = c_entry.get("id_cs") or []
                if c_ids:
                    facet_hint = c_ids[0]
            for v_comp in verified_comps:
                history_observations.append((game.product_id, facet_hint, v_comp))

            cheapest = verified_comps[0] if verified_comps else None
            fail_closed_mode: Optional[Literal["stale", "uncertain", "no_competitor"]] = None
            if cheapest is None:
                fail_closed_mode = "stale" if cache_stale else "no_competitor"

            decision = compute_reprice_decision(
                current_price_usd=listing.current_price_usd,
                xbox_us_price_usd=xbox_cost,
                funding_rate=eff_rate,
                lowest_active_competitor_usd=(
                    cheapest.price_usd if cheapest is not None else None
                ),
                min_profit_usd=min_profit,
                total_fee_pct=total_fee,
                undercut_usd=undercut,
                min_change_usd=min_change,
                custom_floor_price_usd=custom_floor,
                own_sales_count=own_sales_by_pid.get(listing.digiseller_product_id),
                fail_closed_mode=fail_closed_mode,
            )

            comp_name: Optional[str] = None
            if cheapest is not None:
                raw_name = getattr(cheapest, "seller_name", None)
                if raw_name and str(raw_name).strip():
                    comp_name = str(raw_name).strip()
                elif getattr(cheapest, "seller_id", None):
                    comp_name = f"Seller #{cheapest.seller_id}"
                else:
                    comp_name = f"Product #{cheapest.product_id}"

            outcome = RepriceListingOutcome(
                listing_id=listing.id,
                digiseller_product_id=listing.digiseller_product_id,
                xbox_product_id=game.product_id,
                title=game.title,
                xbox_us_price_usd=xbox_cost,
                funding_rate=eff_rate,
                decision=decision,
                competitor_product_id=(
                    cheapest.product_id if cheapest is not None else None
                ),
                competitor_seller_name=comp_name,
                custom_floor_active=(custom_floor is not None),
                is_stocked=is_stocked,
                pinned_count=len(meta["pinned_ids"]),
                excluded_count=len(meta["listing_excl_ids"]),
                anomaly_flagged=bool(anomalies),
                anomalies=anomalies,
                stale_or_uncertain=(fail_closed_mode == "stale"),
            )
            result.outcomes.append(outcome)
            if decision.stop_loss_hit:
                result.stop_loss_count += 1
            if anomalies:
                result.anomaly_count += len(anomalies)

            if decision.should_update:
                prices_to_update[listing.digiseller_product_id] = decision.target_price_usd
                listing_by_digi_pid[listing.digiseller_product_id] = listing
                outcome_by_digi_pid[listing.digiseller_product_id] = outcome

        history_dirty = False
        if history_observations:
            rec_cnt, skip_cnt = await record_throttled_competitor_history(
                session,
                history_observations,
                now_utc=now_utc,
            )
            result.history_recorded_count = rec_cnt
            result.history_skipped_count = skip_cnt
            history_dirty = rec_cnt > 0

        bulk_write_failed = False
        if prices_to_update:
            try:
                await digiseller_client.update_prices_bulk(prices_to_update)
            except PanicStopError:
                result.panic_stopped = True
                return result
            except Exception as exc:
                bulk_write_failed = True
                logger.error("Repricer bulk price update failed: {}", exc)
                result.errors.append(f"Digiseller update_prices_bulk failed: {exc}")
            else:
                result.updated_count = len(prices_to_update)
                for pid, target_price in prices_to_update.items():
                    outcome_by_digi_pid[pid].applied = True
                    if not settings.DRY_RUN:
                        listing_by_digi_pid[pid].current_price_usd = float(target_price)
                if not settings.DRY_RUN or cache_dirty or history_dirty:
                    await session.flush()
        elif cache_dirty or history_dirty:
            await session.flush()

        target_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID
        has_notifiable_event = (
            result.updated_count > 0
            or result.stop_loss_count > 0
            or result.anomaly_count > 0
            or bool(result.errors)
        )

        if has_notifiable_event:
            await record_ops_activity(
                session,
                category="repricer",
                level="ERROR" if bulk_write_failed else "INFO",
                message=(
                    f"Repricer cycle: checked={result.checked_count}, "
                    f"updated={result.updated_count}, stop_loss={result.stop_loss_count}, "
                    f"anomalies={result.anomaly_count}, errors={len(result.errors)}"
                ),
                now=now_utc,
                details={
                    "checked_count": result.checked_count,
                    "updated_count": result.updated_count,
                    "stop_loss_count": result.stop_loss_count,
                    "anomaly_count": result.anomaly_count,
                    "errors": list(result.errors)[:5],
                },
            )

        sig_keys = [
            reprice_last_sig_key(item.digiseller_product_id)
            for item in result.outcomes
        ]
        anom_pairs: list[tuple[str, str]] = [
            (
                reprice_anomaly_sig_key(item.digiseller_product_id, anom.product_id),
                f"{anom.price_usd:.2f}",
            )
            for item in result.outcomes
            for anom in item.anomalies
        ]
        all_sig_keys = list(dict.fromkeys([*sig_keys, *(k for k, _ in anom_pairs)]))
        prev_settings: dict[str, str] = {}
        if all_sig_keys:
            sig_rows = (
                await session.scalars(
                    select(SystemSetting).where(SystemSetting.key.in_(all_sig_keys))
                )
            ).all()
            for row in sig_rows:
                prev_settings[row.key] = row.value

        any_sig_changed = any(
            prev_settings.get(reprice_last_sig_key(item.digiseller_product_id))
            != build_reprice_signature(result.dry_run, item)
            for item in result.outcomes
        )
        any_anom_changed = any(
            prev_settings.get(akey) != aval for akey, aval in anom_pairs
        )
        only_anomaly_event = (
            result.anomaly_count > 0
            and result.updated_count == 0
            and result.stop_loss_count == 0
            and not result.errors
        )

        if bot is not None and target_admin > 0:
            if settings.TELEGRAM_QUIET_MODE and not notify_on_no_changes:
                if bulk_write_failed:
                    from src.modules.telegram_bot._helpers import send_telegram_text

                    err_lines = "\n".join(f"• {e}" for e in result.errors[:5])
                    await send_telegram_text(
                        bot,
                        target_admin,
                        f"🚨 AUTO-REPRICER API ERROR (checked={result.checked_count}):\n{err_lines}",
                    )
                elif has_notifiable_event:
                    result.notification_suppressed = True
                await save_reprice_signatures(session, result)
                return result

            if notify_on_no_changes:
                should_notify = True
            elif not has_notifiable_event:
                should_notify = False
            elif only_anomaly_event:
                should_notify = any_anom_changed
                if not should_notify:
                    result.notification_suppressed = True
            elif any_sig_changed or bool(result.errors):
                should_notify = True
            else:
                should_notify = False
                result.notification_suppressed = True

            if should_notify:
                from src.modules.telegram_bot._helpers import send_telegram_text

                summary_text = format_reprice_summary(result)
                markup = build_reprice_alert_keyboard(result)

                def _real_message_id(sent_obj: Any) -> Optional[int]:
                    mid = getattr(sent_obj, "message_id", None)
                    if isinstance(mid, int) and not isinstance(mid, bool) and mid > 0:
                        return mid
                    return None

                async def _persist_live_msg_id(new_mid: Optional[int]) -> None:
                    if new_mid is None:
                        return
                    live_row = await session.get(SystemSetting, REPRICER_LIVE_MSG_ID_KEY)
                    if live_row is None:
                        session.add(SystemSetting(key=REPRICER_LIVE_MSG_ID_KEY, value=str(new_mid)))
                    else:
                        live_row.value = str(new_mid)
                    await session.flush()

                live_setting = await session.get(SystemSetting, REPRICER_LIVE_MSG_ID_KEY)
                saved_msg_id: Optional[int] = None
                if (
                    live_setting is not None
                    and str(live_setting.value or "").strip().isdigit()
                ):
                    cand_mid = int(str(live_setting.value).strip())
                    if cand_mid > 0:
                        saved_msg_id = cand_mid

                if only_anomaly_event:
                    await send_telegram_text(
                        bot,
                        target_admin,
                        summary_text,
                        reply_markup=markup,
                    )
                elif saved_msg_id is not None:
                    ts_line = f"\n\n🕒 Updated: {now_utc.strftime('%Y-%m-%d %H:%M:%S')} UTC"
                    dash_text = (
                        f"{summary_text}{ts_line}"
                        if len(summary_text) + len(ts_line) <= 3950
                        else summary_text[:3950]
                    )
                    need_fresh_send = False
                    try:
                        edit_fn = getattr(bot, "edit_message_text", None)
                        if callable(edit_fn):
                            try:
                                await edit_fn(
                                    chat_id=target_admin,
                                    message_id=saved_msg_id,
                                    text=dash_text,
                                    disable_web_page_preview=True,
                                    reply_markup=markup,
                                )
                            except TypeError:
                                await edit_fn(
                                    chat_id=target_admin,
                                    message_id=saved_msg_id,
                                    text=dash_text,
                                    disable_web_page_preview=True,
                                )
                        else:
                            await bot(
                                EditMessageText(
                                    chat_id=target_admin,
                                    message_id=saved_msg_id,
                                    text=dash_text,
                                    disable_web_page_preview=True,
                                    reply_markup=markup,
                                )
                            )
                        result.dashboard_edited = True
                    except Exception as edit_exc:
                        err_low = str(edit_exc).lower()
                        if "message is not modified" in err_low:
                            result.dashboard_edited = True
                        elif (
                            "message to edit not found" in err_low
                            or "message can't be edited" in err_low
                            or "message_id_invalid" in err_low
                        ):
                            need_fresh_send = True
                        else:
                            logger.warning(
                                "Failed updating live repricer dashboard msg {}: {}",
                                saved_msg_id,
                                edit_exc,
                            )

                    if need_fresh_send:
                        sent_res = await send_telegram_text(
                            bot,
                            target_admin,
                            dash_text,
                            reply_markup=markup,
                        )
                        await _persist_live_msg_id(_real_message_id(sent_res))
                    elif result.anomaly_count > 0 and any_anom_changed:
                        # Critical anomaly alert with inline exclude/pin buttons still pushes to admin
                        await send_telegram_text(
                            bot,
                            target_admin,
                            summary_text,
                            reply_markup=markup,
                        )
                else:
                    sent_res = await send_telegram_text(
                        bot,
                        target_admin,
                        summary_text,
                        reply_markup=markup,
                    )
                    await _persist_live_msg_id(_real_message_id(sent_res))

                await save_reprice_signatures(session, result)

        return result
