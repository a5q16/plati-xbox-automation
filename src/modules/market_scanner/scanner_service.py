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
import contextvars
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Literal, Optional, Sequence

import httpx
from loguru import logger
from sqlalchemy import select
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

_scan_lock = asyncio.Lock()
_scan_lock_held: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_scan_lock_held", default=False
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


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize naive datetimes as UTC so datetime comparisons never fail."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _round2(value: Decimal) -> Decimal:
    return value.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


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
) -> int:
    """Upsert fetched Xbox US Store snapshots into ``xbox_games``. Returns count upserted."""
    if not games:
        return 0

    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    pids = [g.product_id for g in games]
    result = await session.execute(select(XboxGame).where(XboxGame.product_id.in_(pids)))
    existing_by_id = {row.product_id: row for row in result.scalars().all()}

    upserted = 0
    for game in games:
        row = existing_by_id.get(game.product_id)
        list_price = float(game.us_list_price_usd)
        sale_price = float(game.us_sale_price_usd) if game.us_sale_price_usd is not None else None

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
                last_checked_at=now_utc,
            )
            session.add(row)
            existing_by_id[game.product_id] = row
        else:
            row.title = game.title
            row.edition = game.edition
            row.us_list_price_usd = list_price
            row.us_sale_price_usd = sale_price
            row.is_on_sale = game.is_on_sale
            row.sale_end_at = _ensure_utc(game.sale_end_at)
            row.cover_image_url = game.cover_image_url
            row.last_checked_at = now_utc
        upserted += 1

    await session.flush()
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
    ) -> tuple[dict[str, list[MarketOpportunity]], set[str]]:
        """Batch-load existing MarketOpportunity rows and active/known DigisellerListing IDs."""
        if not product_ids:
            return {}, set()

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
        return opps_by_pid, active_listing_pids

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

    async def run_scan_cycle(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int] = None,
        now: Optional[datetime] = None,
    ) -> ScanResult:
        """
        Execute one complete market scan cycle serialized by ``_scan_lock``.

        All external HTTP fetches (``xbox_catalog`` and ``plati_analyzer``)
        complete before any DB writes/flush execute so SQLite write locks are
        only held for milliseconds.
        """
        if _scan_lock_held.get():
            return await self._run_scan_cycle_impl(
                session,
                xbox_category_id=xbox_category_id,
                now=now,
            )

        async with _scan_lock:
            token = _scan_lock_held.set(True)
            try:
                return await self._run_scan_cycle_impl(
                    session,
                    xbox_category_id=xbox_category_id,
                    now=now,
                )
            finally:
                _scan_lock_held.reset(token)

    async def _run_scan_cycle_impl(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int] = None,
        now: Optional[datetime] = None,
    ) -> ScanResult:
        """
        Internal scan cycle implementation:
          1. Abort immediately if PANIC_STOP is active.
          2. Fetch giftable Xbox US games and load read-only account/state snapshots.
          3. Fetch all Plati key competitors via HTTP (still zero DB writes).
          4. Persist ``XboxGame`` upserts, run Expiry & Margin Guard, and stage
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

        # Phase 1: External HTTP fetch #1 (Xbox US catalog) — no write lock held
        games = await self._xbox_catalog.fetch_deals_and_top_games()

        # Phase 2: Read-only DB queries (SELECT only — zero writes)
        accounts = (
            await session.execute(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).scalars().all()

        giftable_games = [g for g in games if g.is_giftable]
        opps_by_pid, active_listing_pids = await self._load_existing_state(
            session, [g.product_id for g in giftable_games]
        )

        # Phase 3: External HTTP fetch #2 (Plati competitors) — still ZERO writes
        fetched_candidates: list[
            tuple[XboxGameInfo, Optional[MarketOpportunity], list[CompetitorListing]]
        ] = []
        for game in giftable_games:
            if game.product_id in active_listing_pids:
                continue

            should_skip, pending_opp = self._classify_existing_opportunities(
                opps_by_pid.get(game.product_id, ()), now_utc
            )
            if should_skip:
                continue

            competitors: list[CompetitorListing] = await self._plati_analyzer.find_key_competitors(
                game.title,
                edition=game.edition,
                category_id=xbox_category_id,
            )
            if not competitors:
                continue
            fetched_candidates.append((game, pending_opp, competitors))

        # Phase 4: Short DB write transaction (milliseconds, zero external HTTP calls)
        upserted_count = await upsert_xbox_games(session, games, now=now_utc)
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
) -> ScanResult:
    """Convenience entrypoint wiring XboxCatalogClient + PlatiAnalyzer + ScannerService."""
    service = ScannerService(
        xbox_catalog=XboxCatalogClient(httpx_client),
        plati_analyzer=PlatiAnalyzer(httpx_client),
        min_competitor_sales=min_competitor_sales,
    )
    return await service.run_scan_cycle(session, xbox_category_id=xbox_category_id)
