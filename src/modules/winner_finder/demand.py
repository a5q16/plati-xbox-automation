"""
src/modules/winner_finder/demand.py
===================================
Live Demand Velocity & Historical Competitor Tracking:
  - Live Recent Reviews Probe via ``GET https://api.digiseller.ru/api/reviews``
  - Persistence of every evaluated competitor observation to
    ``CompetitorPriceHistory`` (``sales_count >= 0``, ``sales_hidden``,
    ``recent_reviews_7d``, ``delivery_type``, ``in_stock``, ``category_facet_id``)
  - Historical delta & stability queries: ``sales_delta_24h`` (non-hidden &
    monotonic), ``price_7d_min``, ``price_7d_max``, and ``price_stability_score``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional, Sequence

import httpx
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.db.models import CompetitorPriceHistory
from src.modules.market_scanner._http import RateLimitedHttpClient
from src.modules.winner_finder.schemas import DeliveryType, DemandMetrics

DIGISELLER_REVIEWS_URL = "https://api.digiseller.ru/api/reviews"
_TWO_DP = Decimal("0.01")


@dataclass(frozen=True, slots=True)
class CompetitorSnapshotInput:
    """Normalized snapshot payload ready for persistence into ``CompetitorPriceHistory``."""

    xbox_product_id: Optional[str]
    plati_product_id: int
    seller_id: Optional[int]
    seller_name: str
    title: str
    edition: Optional[str]
    delivery_type: DeliveryType
    price_usd: Decimal
    sales_count: int
    sales_hidden: bool
    recent_reviews_7d: Optional[int]
    in_stock: bool
    category_facet_id: Optional[int]


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_digiseller_review_dt(raw_dt: Any, *, is_moscow_local: bool = False) -> Optional[datetime]:
    """
    Parse Digiseller review timestamps (``"02.12.2026 18:03:51"`` or ISO-8601)
    into UTC-aware datetimes.
    """
    if not raw_dt or not isinstance(raw_dt, str):
        return None
    text = raw_dt.strip()
    if not text:
        return None

    dt: Optional[datetime] = None
    for fmt in ("%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(text, fmt)
            break
        except ValueError:
            continue

    if dt is None:
        iso_text = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            dt = datetime.fromisoformat(iso_text)
        except ValueError:
            return None

    if dt.tzinfo is None:
        if is_moscow_local:
            msk = timezone(timedelta(hours=3))
            dt = dt.replace(tzinfo=msk).astimezone(timezone.utc)
        else:
            dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt


async def fetch_product_reviews_7d(
    http_client: RateLimitedHttpClient | httpx.AsyncClient,
    *,
    product_id: int,
    seller_id: Optional[int],
    now: Optional[datetime] = None,
    max_pages: int = 2,
    rows: int = 20,
) -> tuple[int, Optional[datetime]]:
    """
    Query ``GET https://api.digiseller.ru/api/reviews`` for a competitor listing
    and return ``(recent_reviews_7d, latest_review_at)``.

    Note: Digiseller's ``/api/reviews`` endpoint requires ``seller_id`` alongside
    ``product_id``. When ``seller_id`` is absent or the endpoint fails, returns
    ``(0, None)`` gracefully without interrupting discovery.
    """
    if product_id <= 0 or not seller_id or seller_id <= 0:
        return 0, None

    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cutoff_7d = now_utc - timedelta(days=7)

    recent_count = 0
    latest_dt: Optional[datetime] = None

    for page in range(1, max(1, max_pages) + 1):
        params = {
            "seller_id": int(seller_id),
            "product_id": int(product_id),
            "type": "all",
            "page": page,
            "rows": rows,
        }
        try:
            if isinstance(http_client, RateLimitedHttpClient):
                resp = await http_client.get(
                    DIGISELLER_REVIEWS_URL,
                    params=params,
                    headers={"Accept": "application/json"},
                )
            else:
                resp = await http_client.get(
                    DIGISELLER_REVIEWS_URL,
                    params=params,
                    headers={"Accept": "application/json"},
                    timeout=12.0,
                )
                resp.raise_for_status()
            payload = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            logger.debug(
                "Reviews probe failed for product_id={}, seller_id={}: {}",
                product_id,
                seller_id,
                exc,
            )
            break

        if not isinstance(payload, dict):
            break
        retval = payload.get("retval")
        if retval not in (None, 0, "0"):
            break

        reviews = payload.get("review") or payload.get("reviews") or payload.get("items") or []
        if not isinstance(reviews, list) or not reviews:
            break

        oldest_on_page: Optional[datetime] = None
        for rev in reviews:
            if not isinstance(rev, dict):
                continue
            dt = parse_digiseller_review_dt(rev.get("dateUtc"))
            if dt is None:
                dt = parse_digiseller_review_dt(rev.get("date"), is_moscow_local=True)
            if dt is None:
                continue
            if latest_dt is None or dt > latest_dt:
                latest_dt = dt
            if oldest_on_page is None or dt < oldest_on_page:
                oldest_on_page = dt
            if dt >= cutoff_7d:
                recent_count += 1

        if len(reviews) < rows or oldest_on_page is None or oldest_on_page < cutoff_7d:
            break

    return recent_count, latest_dt


async def record_competitor_snapshots(
    session: AsyncSession,
    snapshots: Sequence[CompetitorSnapshotInput],
    *,
    observed_at: Optional[datetime] = None,
) -> list[CompetitorPriceHistory]:
    """
    Persist every evaluated competitor snapshot into ``CompetitorPriceHistory``.

    Enforces ``sales_count >= 0`` and ``price_usd >= 0`` CHECK constraints cleanly.
    """
    if not snapshots:
        return []

    obs_utc = _ensure_utc(observed_at) or datetime.now(tz=timezone.utc)
    created: list[CompetitorPriceHistory] = []
    for snap in snapshots:
        clean_sales = max(0, int(snap.sales_count))
        clean_price = max(0.0, float(snap.price_usd))
        row = CompetitorPriceHistory(
            xbox_product_id=(snap.xbox_product_id or "").strip()[:32] or None,
            plati_product_id=int(snap.plati_product_id),
            seller_id=int(snap.seller_id) if snap.seller_id else None,
            seller_name=(snap.seller_name or "").strip()[:128],
            title=(snap.title or "").strip()[:512] or f"Product #{snap.plati_product_id}",
            edition=(snap.edition or "").strip()[:64] or None,
            delivery_type=str(snap.delivery_type)[:32],
            price_usd=clean_price,
            sales_count=clean_sales,
            sales_hidden=bool(snap.sales_hidden or snap.sales_count < 0),
            recent_reviews_7d=snap.recent_reviews_7d,
            in_stock=bool(snap.in_stock),
            category_facet_id=int(snap.category_facet_id) if snap.category_facet_id else None,
            observed_at=obs_utc,
        )
        session.add(row)
        created.append(row)

    await session.flush()
    return created


async def compute_historical_demand_metrics(
    session: Optional[AsyncSession],
    *,
    xbox_product_id: Optional[str],
    verified_snapshots: Sequence[CompetitorSnapshotInput],
    per_product_reviews_7d: dict[int, int],
    per_product_latest_review_at: dict[int, datetime],
    now: Optional[datetime] = None,
) -> DemandMetrics:
    """
    Compute live + historical demand intelligence for a candidate:
      - ``recent_reviews_7d`` & ``latest_review_at`` from live ``/api/reviews`` probes
      - ``sales_delta_24h`` from ``CompetitorPriceHistory`` (non-hidden & monotonic)
      - ``price_7d_min``, ``price_7d_max``, and ``price_stability_score`` from 7d history
      - ``is_high_velocity`` boolean gating the tiered ``< $50`` profit rule
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    sorted_verified = sorted(verified_snapshots, key=lambda s: s.price_usd)
    top3 = sorted_verified[:3]
    cumulative_top3_sales = sum(
        0 if snap.sales_hidden else max(0, int(snap.sales_count)) for snap in top3
    )
    max_competitor_sales = max(
        (0 if snap.sales_hidden else max(0, int(snap.sales_count)) for snap in sorted_verified),
        default=0,
    )

    verified_pids = [int(snap.plati_product_id) for snap in sorted_verified]
    recent_reviews_7d = sum(per_product_reviews_7d.get(pid, 0) for pid in verified_pids)
    latest_review_at: Optional[datetime] = None
    for pid in verified_pids:
        dt = _ensure_utc(per_product_latest_review_at.get(pid))
        if dt is not None and (latest_review_at is None or dt > latest_review_at):
            latest_review_at = dt

    current_prices = [
        snap.price_usd.quantize(_TWO_DP, rounding=ROUND_HALF_UP)
        for snap in sorted_verified
        if snap.in_stock and snap.price_usd > Decimal("0.00")
    ]

    sales_delta_24h: Optional[int] = None
    hist_prices: list[Decimal] = list(current_prices)

    if session is not None and verified_pids:
        cutoff_7d = now_utc - timedelta(days=7)
        cutoff_36h = now_utc - timedelta(hours=36)
        cutoff_24h = now_utc - timedelta(hours=24)
        prior_before = now_utc - timedelta(seconds=1)

        hist_rows = (
            await session.scalars(
                select(CompetitorPriceHistory)
                .where(
                    CompetitorPriceHistory.plati_product_id.in_(verified_pids),
                    CompetitorPriceHistory.observed_at >= cutoff_7d,
                    CompetitorPriceHistory.observed_at <= prior_before,
                )
                .order_by(CompetitorPriceHistory.observed_at.asc())
            )
        ).all()

        rows_by_pid: dict[int, list[CompetitorPriceHistory]] = {}
        for row in hist_rows:
            rows_by_pid.setdefault(int(row.plati_product_id), []).append(row)
            if (
                row.delivery_type == "key_25digit"
                and row.in_stock
                and row.price_usd is not None
                and row.price_usd > 0
            ):
                hist_prices.append(Decimal(str(row.price_usd)).quantize(_TWO_DP, rounding=ROUND_HALF_UP))

        deltas: list[int] = []
        for snap in sorted_verified:
            if snap.sales_hidden:
                continue
            pid_rows = rows_by_pid.get(int(snap.plati_product_id), [])
            non_hidden_recent = [
                r
                for r in pid_rows
                if not r.sales_hidden and (_ensure_utc(r.observed_at) or now_utc) >= cutoff_36h
            ]
            if not non_hidden_recent:
                continue

            # Prefer earliest snapshot inside the trailing 24h window; fall back to
            # most recent snapshot inside [24h, 36h] for daily cron drift tolerance.
            inside_24h = [
                r
                for r in non_hidden_recent
                if (_ensure_utc(r.observed_at) or now_utc) >= cutoff_24h
            ]
            baseline = inside_24h[0] if inside_24h else non_hidden_recent[-1]
            if snap.sales_count >= baseline.sales_count:
                deltas.append(int(snap.sales_count) - int(baseline.sales_count))

        if deltas:
            sales_delta_24h = sum(deltas)

    price_7d_min: Optional[Decimal] = min(hist_prices) if hist_prices else None
    price_7d_max: Optional[Decimal] = max(hist_prices) if hist_prices else None

    if len(hist_prices) < 2 or price_7d_max is None or price_7d_min is None:
        price_stability_score = 0.75
    elif price_7d_max <= Decimal("0.00"):
        price_stability_score = 0.0
    else:
        spread_ratio = float(price_7d_max - price_7d_min) / float(price_7d_max)
        price_stability_score = round(max(0.0, min(1.0, 1.0 - spread_ratio)), 4)

    demand_proof_passed = (
        recent_reviews_7d >= int(settings.WINNER_LOW_TICKET_REVIEWS_7D)
        or (
            sales_delta_24h is not None
            and sales_delta_24h >= int(settings.WINNER_LOW_TICKET_SALES_DELTA_24H)
        )
        or cumulative_top3_sales >= int(settings.WINNER_DEMAND_PROOF_TOP3_SALES)
        or max_competitor_sales >= int(settings.WINNER_DEMAND_PROOF_MAX_COMP_SALES)
    )
    is_high_velocity = demand_proof_passed

    return DemandMetrics(
        recent_reviews_7d=recent_reviews_7d,
        latest_review_at=latest_review_at,
        sales_delta_24h=sales_delta_24h,
        price_7d_min=price_7d_min,
        price_7d_max=price_7d_max,
        price_stability_score=price_stability_score,
        cumulative_top3_sales=cumulative_top3_sales,
        max_competitor_sales=max_competitor_sales,
        demand_proof_passed=demand_proof_passed,
        is_high_velocity=is_high_velocity,
        per_product_reviews_7d={pid: per_product_reviews_7d.get(pid, 0) for pid in verified_pids},
        per_product_latest_review_at={
            pid: per_product_latest_review_at[pid]
            for pid in verified_pids
            if pid in per_product_latest_review_at
        },
    )
