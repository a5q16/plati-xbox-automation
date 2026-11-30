"""
src/modules/market_scanner/scanner_service.py
=============================================
Module A — Market Scanner orchestrator, Opportunity Evaluator, and Expiry Guard.

Coordinates the 24/7 scan cycle:
  1. Checks PANIC_STOP before scanning.
  2. Upserts Xbox US Store catalog snapshots into ``XboxGame``.
  3. Runs Expiry & Margin Protection across all active ``DigisellerListing``s,
     returning urgent ``listings_to_pause`` alerts.
  4. Determines effective ``funding_rate`` from eligible active ``MSAccount``s
     (conservative max or weighted average, falling back to DEFAULT_FUNDING_RATE).
  5. Evaluates Plati key competitors via ``PlatiAnalyzer``, enforces liquidity
     demand (>= 5 total competitor sales) and minimum profit (>= $3.50 via
     ``src/core/pricing.py``), and creates/updates ``MarketOpportunity`` rows
     with ``status='pending_approval'``.
"""

from __future__ import annotations

import asyncio
from contextlib import AbstractAsyncContextManager
import contextvars
import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Callable, Literal, Optional, Sequence

import httpx
from loguru import logger
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.pricing import calculate_net_profit
from src.core.schemas import (
    CompetitorListing,
    DealScore,
    ListingPauseAlert,
    XboxGameData,
    XboxGameInfo,
)
from src.db.models import (
    DigisellerListing,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

_TWO_DP = Decimal("0.01")
_UNDERCUT_STEP_USD = Decimal("0.10")

SCAN_LOCK_KEY = "SCAN_LOCK_UNTIL"
SCAN_LOCK_BUSY_MESSAGE = "⏳ فحص السوق قيد التشغيل حالياً، حاول بعد دقيقة..."
CATALOG_REFRESHED_AT_KEY = "XBOX_CATALOG_REFRESHED_AT"
DEFAULT_SCAN_LEASE_SECONDS = 90
DEFAULT_SCAN_TIMEOUT_SECONDS = 40.0
DEFAULT_CATALOG_CACHE_HOURS = 6
DEFAULT_MAX_GAMES_PER_CYCLE = 6
DEFAULT_RECHECK_COOLDOWN_HOURS = 2

# Guards only the sub-millisecond local DB read+write of SCAN_LOCK_UNTIL (never external HTTP)
_lease_db_mutex = asyncio.Lock()
_scan_lease_held: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_scan_lease_held", default=False
)


@dataclass
class ScanResult:
    """Structured output from a single market scanner cycle."""

    games_scanned: int = 0
    games_upserted: int = 0
    opportunities: list[MarketOpportunity] = field(default_factory=list)
    deal_scores: list[DealScore] = field(default_factory=list)
    listings_to_pause: list[ListingPauseAlert] = field(default_factory=list)
    panic_stopped: bool = False
    busy: bool = False
    timed_out: bool = False


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize naive datetimes as UTC so datetime comparisons never fail."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _round2(value: Decimal) -> Decimal:
    return value.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _parse_scan_lock_until(raw: Optional[str]) -> Optional[datetime]:
    """Parse SystemSetting('SCAN_LOCK_UNTIL') into a UTC-aware datetime, or None."""
    if not raw or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return _ensure_utc(dt)


def _discount_percentage(game: XboxGameInfo) -> Decimal:
    """Return fractional discount in [0, 1) for prioritizing steepest Xbox US deals."""
    if (
        game.is_on_sale
        and game.us_sale_price_usd is not None
        and game.us_list_price_usd > Decimal("0")
        and game.us_sale_price_usd < game.us_list_price_usd
    ):
        return (game.us_list_price_usd - game.us_sale_price_usd) / game.us_list_price_usd
    return Decimal("0")


async def acquire_scan_lease_on_session(
    session: AsyncSession,
    *,
    now: Optional[datetime] = None,
    lease_seconds: int = DEFAULT_SCAN_LEASE_SECONDS,
) -> bool:
    """
    Check and atomically claim the self-healing ``SCAN_LOCK_UNTIL`` DB lease.

    Commits the lease immediately so concurrent serverless invocations observe it
    before any external HTTP call begins, and automatically reclaims expired leases.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    lease_until = (now_utc + timedelta(seconds=lease_seconds)).isoformat()
    async with _lease_db_mutex:
        try:
            row = await session.scalar(
                select(SystemSetting)
                .where(SystemSetting.key == SCAN_LOCK_KEY)
                .with_for_update()
            )
            if row is not None:
                existing_until = _parse_scan_lock_until(row.value)
                if existing_until is not None and now_utc < existing_until:
                    return False
                row.value = lease_until
            else:
                session.add(SystemSetting(key=SCAN_LOCK_KEY, value=lease_until))
            await session.commit()
            return True
        except IntegrityError:
            await session.rollback()
            return False


async def release_scan_lease_on_session(
    session: AsyncSession,
    *,
    rollback_first: bool = False,
) -> None:
    """Clear ``SCAN_LOCK_UNTIL`` to ``""`` and commit cleanly."""
    async with _lease_db_mutex:
        if rollback_first and session.in_transaction():
            await session.rollback()
        row = await session.get(SystemSetting, SCAN_LOCK_KEY)
        if row is not None and row.value != "":
            row.value = ""
            await session.commit()


async def acquire_scan_lease(
    session_factory: Callable[[], AbstractAsyncContextManager[AsyncSession]],
    *,
    now: Optional[datetime] = None,
    lease_seconds: int = DEFAULT_SCAN_LEASE_SECONDS,
) -> bool:
    """Acquire ``SCAN_LOCK_UNTIL`` using a dedicated short-lived session."""
    async with session_factory() as session:
        return await acquire_scan_lease_on_session(
            session, now=now, lease_seconds=lease_seconds
        )


async def release_scan_lease(
    session_factory: Callable[[], AbstractAsyncContextManager[AsyncSession]],
) -> None:
    """Clear ``SCAN_LOCK_UNTIL`` using a dedicated short-lived session."""
    async with session_factory() as session:
        await release_scan_lease_on_session(session)


async def is_panic_stopped(session: AsyncSession) -> bool:
    """Return True if SystemSetting PANIC_STOP is set to 'true' (CONTRACTS.md §8.3)."""
    setting = await session.get(SystemSetting, "PANIC_STOP")
    return setting is not None and setting.value.strip().lower() == "true"


def compute_effective_funding_rate(
    accounts: Sequence[MSAccount],
    required_amount_usd: Decimal,
    *,
    now: Optional[datetime] = None,
    strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    default_rate: Optional[Decimal] = None,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
    max_balance_usd: Optional[float] = None,
) -> Decimal:
    """
    Determine the effective funding rate across active MSAccounts capable of
    covering ``required_amount_usd``.

    Falls back to ``settings.default_funding_rate_decimal`` if no active account
    satisfies balance and quota constraints.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    fallback = default_rate if default_rate is not None else settings.default_funding_rate_decimal
    cap_24h = max_gifts_24h if max_gifts_24h is not None else settings.MAX_GIFTS_PER_ACCOUNT_24H
    cap_14d = max_gifts_14d if max_gifts_14d is not None else settings.MAX_GIFTS_PER_ACCOUNT_14D
    cap_balance = max_balance_usd if max_balance_usd is not None else settings.MAX_ACCOUNT_BALANCE_USD

    eligible: list[MSAccount] = []
    for acc in accounts:
        if acc.status != MSAccountStatus.active.value:
            continue
        cd = _ensure_utc(acc.cooldown_until)
        if cd is not None and cd > now_utc:
            continue
        bal = Decimal(str(acc.balance_usd))
        if bal < required_amount_usd or acc.balance_usd > cap_balance:
            continue
        if acc.gifts_sent_24h >= cap_24h or acc.gifts_sent_14d >= cap_14d:
            continue
        eligible.append(acc)

    if not eligible:
        return fallback

    if strategy == "weighted_avg":
        total_bal = sum(Decimal(str(acc.balance_usd)) for acc in eligible)
        if total_bal > Decimal("0"):
            weighted = sum(
                Decimal(str(acc.funding_rate)) * Decimal(str(acc.balance_usd))
                for acc in eligible
            ) / total_bal
            return weighted.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)

    # Default: conservative max rate ensures floor profit holds for any chosen account
    return max(Decimal(str(acc.funding_rate)) for acc in eligible)


def score_deal(
    game: XboxGameInfo,
    competitor_price_usd: Decimal,
    competitor_product_id: Optional[str],
    competitor_sales_count: Optional[int],
    funding_rate: Decimal,
    min_profit_usd: Decimal,
    total_fee_pct: Decimal,
) -> DealScore:
    """
    Compute DealScore using target undercut pricing (``competitor_price - $0.10``)
    and ``src/core/pricing.py``.
    """
    xbox_cost = (
        game.us_sale_price_usd
        if game.is_on_sale and game.us_sale_price_usd is not None
        else game.us_list_price_usd
    )

    suggested_sell = _round2(max(Decimal("0.01"), competitor_price_usd - _UNDERCUT_STEP_USD))
    expected_profit = calculate_net_profit(
        sell_price_usd=suggested_sell,
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        total_fee_pct=total_fee_pct,
    )

    is_viable = expected_profit >= min_profit_usd and xbox_cost > Decimal("0")

    if xbox_cost > Decimal("0") and expected_profit > Decimal("0"):
        price_gap_pct = (competitor_price_usd - xbox_cost) / xbox_cost
        volume_signal = math.log10(max(competitor_sales_count or 1, 1) + 1)
        composite_score = float(expected_profit) * max(float(price_gap_pct), 0.0) * volume_signal
    else:
        composite_score = 0.0

    return DealScore(
        xbox_product_id=game.product_id,
        us_sale_price_usd=xbox_cost,
        lowest_competitor_price_usd=_round2(competitor_price_usd),
        competitor_product_id=competitor_product_id,
        competitor_sales_count=competitor_sales_count,
        suggested_sell_price_usd=suggested_sell,
        expected_net_profit_usd=expected_profit,
        effective_funding_rate=funding_rate,
        is_viable=is_viable,
        score=round(composite_score, 4),
    )


async def upsert_xbox_games(
    session: AsyncSession,
    games: Sequence[XboxGameData | XboxGameInfo],
    *,
    now: Optional[datetime] = None,
    checked_product_ids: Optional[set[str]] = None,
) -> int:
    """
    Upsert fetched Xbox US Store snapshots into ``xbox_games``. Returns count upserted.

    When ``checked_product_ids`` is supplied, only games inside that set update
    ``last_checked_at = now`` (new unchecked games store ``None`` and existing
    unchecked games preserve their prior timestamp so consecutive bounded scan
    cycles cover the remaining catalog).
    """
    if not games:
        return 0

    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    pids = [g.product_id for g in games]
    result = await session.execute(select(XboxGame).where(XboxGame.product_id.in_(pids)))
    existing_by_id = {row.product_id: row for row in result.scalars().all()}

    upserted = 0
    unchecked_new_pids: list[str] = []
    for game in games:
        row = existing_by_id.get(game.product_id)
        list_price = float(game.us_list_price_usd)
        sale_price = float(game.us_sale_price_usd) if game.us_sale_price_usd is not None else None
        mark_checked = checked_product_ids is None or game.product_id in checked_product_ids

        if row is None:
            row = XboxGame(
                product_id=game.product_id,
                title=game.title,
                edition=game.edition,
                us_list_price_usd=list_price,
                us_sale_price_usd=sale_price,
                is_on_sale=game.is_on_sale,
                sale_end_at=_ensure_utc(game.sale_end_at),
                cover_image_url=game.cover_image_url,
                last_checked_at=now_utc if mark_checked else None,
            )
            session.add(row)
            existing_by_id[game.product_id] = row
            if not mark_checked:
                unchecked_new_pids.append(game.product_id)
        else:
            row.title = game.title
            row.edition = game.edition
            row.us_list_price_usd = list_price
            row.us_sale_price_usd = sale_price
            row.is_on_sale = game.is_on_sale
            row.sale_end_at = _ensure_utc(game.sale_end_at)
            row.cover_image_url = game.cover_image_url
            if mark_checked:
                row.last_checked_at = now_utc
        upserted += 1

    await session.flush()
    if unchecked_new_pids:
        await session.execute(
            update(XboxGame)
            .where(XboxGame.product_id.in_(unchecked_new_pids))
            .values(last_checked_at=None)
        )
        for pid in unchecked_new_pids:
            existing_by_id[pid].last_checked_at = None
    return upserted


async def check_expiry_and_profit_guard(
    session: AsyncSession,
    accounts: Sequence[MSAccount],
    *,
    now: Optional[datetime] = None,
    shutoff_hours: Optional[int] = None,
    min_profit_usd: Optional[Decimal] = None,
    total_fee_pct: Optional[Decimal] = None,
    funding_rate_strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
) -> list[ListingPauseAlert]:
    """
    Evaluate all active ``DigisellerListing``s for urgent pause triggers:
      - ``sale_end_at`` is within ``SALE_EXPIRY_SHUTOFF_HOURS`` (or already expired)
      - Current Xbox US cost yields net profit < ``MIN_NET_PROFIT_USD``
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    hours = shutoff_hours if shutoff_hours is not None else settings.SALE_EXPIRY_SHUTOFF_HOURS
    min_profit = min_profit_usd if min_profit_usd is not None else settings.min_net_profit_decimal
    fee_pct = total_fee_pct if total_fee_pct is not None else settings.total_fee_decimal
    cutoff = now_utc + timedelta(hours=hours)

    stmt = (
        select(DigisellerListing, XboxGame)
        .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
        .where(DigisellerListing.is_active.is_(True))
    )
    rows = (await session.execute(stmt)).all()

    alerts: list[ListingPauseAlert] = []
    for listing, game in rows:
        xbox_cost = (
            Decimal(str(game.us_sale_price_usd))
            if game.is_on_sale and game.us_sale_price_usd is not None
            else Decimal(str(game.us_list_price_usd))
        )
        sell_price = _round2(Decimal(str(listing.current_price_usd)))
        eff_rate = compute_effective_funding_rate(
            accounts, xbox_cost, now=now_utc, strategy=funding_rate_strategy
        )
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            total_fee_pct=fee_pct,
        )

        sale_end_utc = _ensure_utc(game.sale_end_at)
        expiring = sale_end_utc is not None and sale_end_utc <= cutoff
        low_profit = net_profit < min_profit

        if not expiring and not low_profit:
            continue

        reasons: list[str] = []
        primary_reason = "profit_below_minimum"
        if expiring and sale_end_utc is not None:
            if sale_end_utc <= now_utc:
                primary_reason = "sale_expired"
                reasons.append(f"Sale already expired at {sale_end_utc.isoformat()}")
            else:
                primary_reason = "sale_expiring_soon"
                mins_left = int((sale_end_utc - now_utc).total_seconds() // 60)
                reasons.append(f"Sale ends in {mins_left}m (within {hours}h shutoff window)")
        if low_profit:
            reasons.append(f"Net profit ${net_profit} dropped below minimum ${min_profit}")

        alert = ListingPauseAlert(
            listing_id=listing.id,
            digiseller_product_id=listing.digiseller_product_id,
            xbox_product_id=game.product_id,
            title=game.title,
            reason=primary_reason,
            detail="; ".join(reasons),
            current_listing_price_usd=sell_price,
            current_xbox_cost_usd=_round2(xbox_cost),
            current_net_profit_usd=net_profit,
            sale_end_at=sale_end_utc,
        )
        alerts.append(alert)
        logger.warning(
            "PAUSE ALERT for listing {digi_id} ({title}): {detail}",
            digi_id=listing.digiseller_product_id,
            title=game.title,
            detail=alert.detail,
        )

    return alerts


class ScannerService:
    """Coordinates Xbox catalog fetching, expiry checks, competitor scoring, and DB persistence."""

    def __init__(
        self,
        xbox_catalog: XboxCatalogClient,
        plati_analyzer: PlatiAnalyzer,
        *,
        min_competitor_sales: int = 5,
        funding_rate_strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    ) -> None:
        self._xbox_catalog = xbox_catalog
        self._plati_analyzer = plati_analyzer
        self._min_competitor_sales = max(0, min_competitor_sales)
        self._funding_rate_strategy = funding_rate_strategy

    async def _load_existing_state(
        self,
        session: AsyncSession,
        product_ids: Sequence[str],
    ) -> tuple[dict[str, list[MarketOpportunity]], set[str], dict[str, XboxGame]]:
        """Batch-load existing MarketOpportunity, active DigisellerListing, and XboxGame rows."""
        if not product_ids:
            return {}, set(), {}

        opp_rows = (
            await session.execute(
                select(MarketOpportunity).where(
                    MarketOpportunity.xbox_product_id.in_(product_ids)
                )
            )
        ).scalars().all()
        opps_by_pid: dict[str, list[MarketOpportunity]] = {}
        for opp in opp_rows:
            opps_by_pid.setdefault(opp.xbox_product_id, []).append(opp)

        listing_rows = (
            await session.execute(
                select(DigisellerListing.xbox_product_id).where(
                    DigisellerListing.xbox_product_id.in_(product_ids),
                    DigisellerListing.is_active.is_(True),
                )
            )
        ).scalars().all()
        active_listing_pids = set(listing_rows)

        game_rows = (
            await session.execute(
                select(XboxGame).where(XboxGame.product_id.in_(product_ids))
            )
        ).scalars().all()
        games_by_pid = {row.product_id: row for row in game_rows}

        return opps_by_pid, active_listing_pids, games_by_pid

    @staticmethod
    def _classify_existing_opportunities(
        existing: Sequence[MarketOpportunity],
        now_utc: datetime,
    ) -> tuple[bool, Optional[MarketOpportunity]]:
        """
        Inspect existing opportunities for one game.

        Returns:
            ``(should_skip, pending_opp_to_update)``
        """
        pending_opp: Optional[MarketOpportunity] = None
        for opp in existing:
            if opp.status in (
                OpportunityStatus.published.value,
                OpportunityStatus.approved.value,
            ):
                return True, None
            if opp.status == OpportunityStatus.ignored_until.value:
                ignore_dt = _ensure_utc(opp.ignored_until)
                if ignore_dt is not None and ignore_dt > now_utc:
                    return True, None
            if opp.status == OpportunityStatus.pending_approval.value:
                pending_opp = opp
        return False, pending_opp

    async def _load_cached_sale_games(
        self,
        session: AsyncSession,
        *,
        now_utc: datetime,
        catalog_cache_hours: int,
    ) -> Optional[list[XboxGameData]]:
        """
        Return active sale games from ``XboxGame`` when the DB catalog cache is
        fresh (within ``catalog_cache_hours``), or ``None`` when empty/stale.
        """
        cache_hours = max(0, int(catalog_cache_hours))
        if cache_hours <= 0:
            return None

        cache_cutoff = now_utc - timedelta(hours=cache_hours)

        refreshed_row = await session.get(SystemSetting, CATALOG_REFRESHED_AT_KEY)
        if refreshed_row is not None and refreshed_row.value.strip():
            refreshed_at = _parse_scan_lock_until(refreshed_row.value)
            if refreshed_at is None or refreshed_at < cache_cutoff:
                return None

        fresh_sale_pid = await session.scalar(
            select(XboxGame.product_id)
            .where(
                XboxGame.is_on_sale.is_(True),
                or_(XboxGame.sale_end_at.is_(None), XboxGame.sale_end_at > now_utc),
                XboxGame.last_checked_at.is_not(None),
                XboxGame.last_checked_at >= cache_cutoff,
                XboxGame.last_checked_at <= now_utc + timedelta(minutes=5),
            )
            .limit(1)
        )
        if fresh_sale_pid is None:
            return None

        cached_rows = (
            await session.scalars(
                select(XboxGame).where(
                    XboxGame.is_on_sale.is_(True),
                    or_(XboxGame.sale_end_at.is_(None), XboxGame.sale_end_at > now_utc),
                )
            )
        ).all()
        if not cached_rows:
            return None

        return [
            XboxGameData(
                product_id=row.product_id,
                title=row.title,
                edition=row.edition,
                us_list_price_usd=_round2(Decimal(str(row.us_list_price_usd))),
                us_sale_price_usd=(
                    _round2(Decimal(str(row.us_sale_price_usd)))
                    if row.us_sale_price_usd is not None
                    else None
                ),
                is_on_sale=bool(row.is_on_sale),
                sale_end_at=_ensure_utc(row.sale_end_at),
                cover_image_url=row.cover_image_url,
                is_giftable=True,
            )
            for row in cached_rows
        ]

    async def _run_scan_with_timeout(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int],
        now_utc: datetime,
        max_games_per_cycle: int,
        recheck_cooldown_hours: int,
        catalog_cache_hours: int,
        force_refresh_catalog: bool,
        timeout_seconds: Optional[float],
    ) -> ScanResult:
        soft_budget = (
            max(1.0, float(timeout_seconds) - 5.0)
            if timeout_seconds is not None and timeout_seconds > 5.0
            else None
        )
        coro = self._run_scan_cycle_impl(
            session,
            xbox_category_id=xbox_category_id,
            now=now_utc,
            max_games_per_cycle=max_games_per_cycle,
            recheck_cooldown_hours=recheck_cooldown_hours,
            catalog_cache_hours=catalog_cache_hours,
            force_refresh_catalog=force_refresh_catalog,
            plati_budget_seconds=soft_budget,
        )
        if timeout_seconds is not None and timeout_seconds > 0:
            return await asyncio.wait_for(coro, timeout=float(timeout_seconds))
        return await coro

    async def run_scan_cycle(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int] = None,
        now: Optional[datetime] = None,
        max_games_per_cycle: int = DEFAULT_MAX_GAMES_PER_CYCLE,
        recheck_cooldown_hours: int = DEFAULT_RECHECK_COOLDOWN_HOURS,
        catalog_cache_hours: int = DEFAULT_CATALOG_CACHE_HOURS,
        force_refresh_catalog: bool = False,
        timeout_seconds: Optional[float] = DEFAULT_SCAN_TIMEOUT_SECONDS,
    ) -> ScanResult:
        """
        Execute one bounded market scan cycle guarded by the self-healing DB lease
        ``SCAN_LOCK_UNTIL`` (90s TTL) and a hard 40s ``asyncio.wait_for`` timeout.
        """
        now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)

        if _scan_lease_held.get():
            return await self._run_scan_with_timeout(
                session,
                xbox_category_id=xbox_category_id,
                now_utc=now_utc,
                max_games_per_cycle=max_games_per_cycle,
                recheck_cooldown_hours=recheck_cooldown_hours,
                catalog_cache_hours=catalog_cache_hours,
                force_refresh_catalog=force_refresh_catalog,
                timeout_seconds=timeout_seconds,
            )

        if await is_panic_stopped(session):
            logger.warning("PANIC_STOP is active — aborting market scan cycle")
            return ScanResult(panic_stopped=True)

        acquired = await acquire_scan_lease_on_session(session, now=now_utc)
        if not acquired:
            logger.info("Skipping scan cycle: active SCAN_LOCK_UNTIL lease held.")
            return ScanResult(busy=True)

        scan_failed = False
        token = _scan_lease_held.set(True)
        try:
            return await self._run_scan_with_timeout(
                session,
                xbox_category_id=xbox_category_id,
                now_utc=now_utc,
                max_games_per_cycle=max_games_per_cycle,
                recheck_cooldown_hours=recheck_cooldown_hours,
                catalog_cache_hours=catalog_cache_hours,
                force_refresh_catalog=force_refresh_catalog,
                timeout_seconds=timeout_seconds,
            )
        except BaseException:
            scan_failed = True
            raise
        finally:
            _scan_lease_held.reset(token)
            try:
                await release_scan_lease_on_session(
                    session, rollback_first=scan_failed
                )
            except Exception as exc:
                logger.warning("Failed releasing SCAN_LOCK_UNTIL on session: {}", exc)

    async def _run_scan_cycle_impl(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int] = None,
        now: Optional[datetime] = None,
        max_games_per_cycle: int = DEFAULT_MAX_GAMES_PER_CYCLE,
        recheck_cooldown_hours: int = DEFAULT_RECHECK_COOLDOWN_HOURS,
        catalog_cache_hours: int = DEFAULT_CATALOG_CACHE_HOURS,
        force_refresh_catalog: bool = False,
        plati_budget_seconds: Optional[float] = None,
    ) -> ScanResult:
        """
        Internal scan cycle implementation:
          1. Abort immediately if PANIC_STOP is active.
          2. Reuse fresh 6-hour ``XboxGame`` DB sale cache when available (unless
             ``force_refresh_catalog=True``), otherwise fetch giftable Xbox US games.
          3. Filter out active listings, skipped opportunities, and games recently checked
             within ``recheck_cooldown_hours``, sort remaining candidates by discount %
             descending, and slice to ``max_games_per_cycle``.
          4. Fetch Plati key competitors via HTTP for the bounded slice (zero DB writes).
          5. Persist ``XboxGame`` upserts/timestamps, run Expiry & Margin Guard, and stage
             ``MarketOpportunity`` rows in a single short DB write phase.
        """
        now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)

        if await is_panic_stopped(session):
            logger.warning("PANIC_STOP is active — aborting market scan cycle")
            return ScanResult(panic_stopped=True)

        if settings.DRY_RUN:
            logger.info(
                "DRY_RUN=True: staging pending_approval opportunities in DB only; no live listings altered"
            )

        # Phase 1: Reuse 6h XboxGame DB cache or fetch live Xbox US catalog (zero write lock held)
        games: list[XboxGameData] = []
        used_catalog_cache = False
        if not force_refresh_catalog:
            cached_games = await self._load_cached_sale_games(
                session,
                now_utc=now_utc,
                catalog_cache_hours=catalog_cache_hours,
            )
            if cached_games is not None:
                games = cached_games
                used_catalog_cache = True
                logger.info(
                    "Reusing {count} cached active sale games from XboxGame DB cache (<={hours}h)",
                    count=len(games),
                    hours=catalog_cache_hours,
                )

        if not used_catalog_cache:
            games = await self._xbox_catalog.fetch_deals_and_top_games()

        # Phase 2: Read-only DB queries (SELECT only — zero writes)
        accounts = (
            await session.execute(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).scalars().all()

        giftable_games = [g for g in games if g.is_giftable]
        opps_by_pid, active_listing_pids, existing_games_by_pid = await self._load_existing_state(
            session, [g.product_id for g in giftable_games]
        )

        cooldown_hours = max(0, int(recheck_cooldown_hours))
        cooldown_cutoff = now_utc - timedelta(hours=cooldown_hours)
        eligible_candidates: list[tuple[XboxGameInfo, Optional[MarketOpportunity]]] = []

        for game in giftable_games:
            if game.product_id in active_listing_pids:
                continue

            should_skip, pending_opp = self._classify_existing_opportunities(
                opps_by_pid.get(game.product_id, ()), now_utc
            )
            if should_skip:
                continue

            existing_game = existing_games_by_pid.get(game.product_id)
            if existing_game is not None and cooldown_hours > 0:
                last_checked = _ensure_utc(existing_game.last_checked_at)
                if last_checked is not None and last_checked > cooldown_cutoff:
                    old_cost = _round2(
                        Decimal(
                            str(
                                existing_game.us_sale_price_usd
                                if existing_game.is_on_sale
                                and existing_game.us_sale_price_usd is not None
                                else existing_game.us_list_price_usd
                            )
                        )
                    )
                    new_cost = _round2(
                        game.us_sale_price_usd
                        if game.is_on_sale and game.us_sale_price_usd is not None
                        else game.us_list_price_usd
                    )
                    if old_cost == new_cost and bool(existing_game.is_on_sale) == bool(
                        game.is_on_sale
                    ):
                        continue

            eligible_candidates.append((game, pending_opp))

        # Prioritize steepest discount deals first and slice to bounded batch size
        eligible_candidates.sort(
            key=lambda item: _discount_percentage(item[0]),
            reverse=True,
        )
        batch_limit = max(0, int(max_games_per_cycle))
        selected_candidates = eligible_candidates[:batch_limit]

        # Phase 3: External HTTP fetch #2 (Plati competitors) — still ZERO writes
        fetched_candidates: list[
            tuple[XboxGameInfo, Optional[MarketOpportunity], list[CompetitorListing]]
        ] = []
        plati_checked_pids: set[str] = set()
        plati_deadline = (
            time.monotonic() + plati_budget_seconds
            if plati_budget_seconds is not None and plati_budget_seconds > 0
            else None
        )

        for game, pending_opp in selected_candidates:
            if plati_deadline is not None and time.monotonic() >= plati_deadline:
                logger.warning(
                    "Scan cycle soft Plati budget ({:.1f}s) reached after {} checks; persisting partial results",
                    plati_budget_seconds,
                    len(fetched_candidates),
                )
                break

            competitors: list[CompetitorListing] = await self._plati_analyzer.find_key_competitors(
                game.title,
                edition=game.edition,
                category_id=xbox_category_id,
            )
            plati_checked_pids.add(game.product_id)
            if not competitors:
                continue
            fetched_candidates.append((game, pending_opp, competitors))

        # Phase 4: Short DB write transaction (milliseconds, zero external HTTP calls)
        if used_catalog_cache:
            upserted_count = 0
            for pid in plati_checked_pids:
                cached_game = existing_games_by_pid.get(pid)
                if cached_game is not None:
                    cached_game.last_checked_at = now_utc
        else:
            checked_pids = set(active_listing_pids) | plati_checked_pids
            upserted_count = await upsert_xbox_games(
                session, games, now=now_utc, checked_product_ids=checked_pids
            )
            if games:
                refreshed_row = await session.get(SystemSetting, CATALOG_REFRESHED_AT_KEY)
                if refreshed_row is None:
                    session.add(
                        SystemSetting(
                            key=CATALOG_REFRESHED_AT_KEY, value=now_utc.isoformat()
                        )
                    )
                else:
                    refreshed_row.value = now_utc.isoformat()
        listings_to_pause = await check_expiry_and_profit_guard(
            session,
            accounts,
            now=now_utc,
            funding_rate_strategy=self._funding_rate_strategy,
        )

        min_profit = settings.min_net_profit_decimal
        total_fee = settings.total_fee_decimal
        created_or_updated: list[MarketOpportunity] = []
        deal_scores: list[DealScore] = []

        for game, pending_opp, competitors in fetched_candidates:
            total_competitor_sales = sum(c.sales_count for c in competitors)
            if total_competitor_sales < self._min_competitor_sales:
                logger.debug(
                    "Skipping illiquid game {pid} ({title}): total competitor sales {sales} < {min_sales}",
                    pid=game.product_id,
                    title=game.title,
                    sales=total_competitor_sales,
                    min_sales=self._min_competitor_sales,
                )
                continue

            lowest = competitors[0]
            xbox_cost = (
                game.us_sale_price_usd
                if game.is_on_sale and game.us_sale_price_usd is not None
                else game.us_list_price_usd
            )
            effective_rate = compute_effective_funding_rate(
                accounts, xbox_cost, now=now_utc, strategy=self._funding_rate_strategy
            )
            deal = score_deal(
                game=game,
                competitor_price_usd=lowest.price_usd,
                competitor_product_id=str(lowest.product_id),
                competitor_sales_count=total_competitor_sales,
                funding_rate=effective_rate,
                min_profit_usd=min_profit,
                total_fee_pct=total_fee,
            )
            deal_scores.append(deal)

            if not deal.is_viable:
                logger.debug(
                    "Skipping low-profit game {pid} ({title}): profit ${profit} < ${min_profit}",
                    pid=game.product_id,
                    title=game.title,
                    profit=deal.expected_net_profit_usd,
                    min_profit=min_profit,
                )
                continue

            if pending_opp is None:
                opp = MarketOpportunity(
                    xbox_product_id=game.product_id,
                    lowest_plati_key_price_usd=float(lowest.price_usd),
                    competitor_product_id=str(lowest.product_id),
                    competitor_sales_count=total_competitor_sales,
                    suggested_sell_price_usd=float(deal.suggested_sell_price_usd),
                    expected_net_profit_usd=float(deal.expected_net_profit_usd),
                    effective_funding_rate=float(effective_rate),
                    status=OpportunityStatus.pending_approval.value,
                )
                session.add(opp)
                created_or_updated.append(opp)
            else:
                pending_opp.lowest_plati_key_price_usd = float(lowest.price_usd)
                pending_opp.competitor_product_id = str(lowest.product_id)
                pending_opp.competitor_sales_count = total_competitor_sales
                pending_opp.suggested_sell_price_usd = float(deal.suggested_sell_price_usd)
                pending_opp.expected_net_profit_usd = float(deal.expected_net_profit_usd)
                pending_opp.effective_funding_rate = float(effective_rate)
                created_or_updated.append(pending_opp)

        await session.flush()
        logger.info(
            "Scan cycle complete: scanned={scanned}, upserted={upserted}, "
            "opportunities={opps}, pause_alerts={pauses}",
            scanned=len(games),
            upserted=upserted_count,
            opps=len(created_or_updated),
            pauses=len(listings_to_pause),
        )
        return ScanResult(
            games_scanned=len(games),
            games_upserted=upserted_count,
            opportunities=created_or_updated,
            deal_scores=deal_scores,
            listings_to_pause=listings_to_pause,
            panic_stopped=False,
        )


async def run_scan_cycle(
    session: AsyncSession,
    httpx_client: httpx.AsyncClient,
    xbox_category_id: Optional[int] = None,
    *,
    min_competitor_sales: int = 5,
    max_games_per_cycle: int = DEFAULT_MAX_GAMES_PER_CYCLE,
    recheck_cooldown_hours: int = DEFAULT_RECHECK_COOLDOWN_HOURS,
    catalog_cache_hours: int = DEFAULT_CATALOG_CACHE_HOURS,
    force_refresh_catalog: bool = False,
) -> ScanResult:
    """Convenience entrypoint wiring XboxCatalogClient + PlatiAnalyzer + ScannerService."""
    service = ScannerService(
        xbox_catalog=XboxCatalogClient(httpx_client),
        plati_analyzer=PlatiAnalyzer(httpx_client),
        min_competitor_sales=min_competitor_sales,
    )
    return await service.run_scan_cycle(
        session,
        xbox_category_id=xbox_category_id,
        max_games_per_cycle=max_games_per_cycle,
        recheck_cooldown_hours=recheck_cooldown_hours,
        catalog_cache_hours=catalog_cache_hours,
        force_refresh_catalog=force_refresh_catalog,
    )
