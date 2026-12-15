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
import inspect
import json
import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from types import SimpleNamespace
from typing import Any, Callable, Literal, Optional, Sequence

import httpx
from loguru import logger
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.pricing import (
    calculate_min_sell_price,
    calculate_net_profit,
    select_best_ms_account,
)
from src.core.schemas import (
    CompetitorListing,
    DealScore,
    ListingPauseAlert,
    XboxGameData,
    XboxGameInfo,
)
from src.db.models import (
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.store_inventory import (
    StoreOwnedIndex,
    canonical_store_key,
    load_live_store_owned_index,
)
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

_TWO_DP = Decimal("0.01")
_UNDERCUT_STEP_USD = Decimal("0.10")

SCAN_LOCK_KEY = "SCAN_LOCK_UNTIL"
SCAN_LOCK_BUSY_MESSAGE = "⏳ فحص السوق قيد التشغيل حالياً، حاول بعد دقيقة..."
CATALOG_REFRESHED_AT_KEY = "XBOX_CATALOG_REFRESHED_AT"
LISTING_PAUSE_REASON_PREFIX = "LISTING_PAUSE_REASON:"
LAST_REACTIVATION_CHECK_KEY = "LAST_REACTIVATION_CHECK"
AUTO_REACTIVATE_REASONS = frozenset(
    {"sale_expiring_soon", "sale_expired", "low_balance", "quota_exhausted"}
)
BULK_STATUS_PACE_THRESHOLD = 5
BULK_STATUS_PACE_DELAY_SECONDS = 0.5
REACTIVATION_CHECK_INTERVAL_MINUTES = 30
REACTIVATION_MIN_RUNWAY_HOURS = 6
REACTIVATION_MIN_NET_PROFIT_USD = Decimal("1.50")
DEFAULT_SCAN_LEASE_SECONDS = 90
DEFAULT_SCAN_TIMEOUT_SECONDS = 40.0
DEFAULT_CATALOG_CACHE_HOURS = 6
DEFAULT_MAX_GAMES_PER_CYCLE = 3
DEFAULT_RECHECK_COOLDOWN_HOURS = 4

# Guards only the sub-millisecond local DB read+write of SCAN_LOCK_UNTIL (never external HTTP)
_lease_db_mutex = asyncio.Lock()
_scan_lease_held: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_scan_lease_held", default=False
)


@dataclass
class ScanProgress:
    """Live step and per-step timing telemetry for a running scan cycle."""

    current_step: str = "initializing"
    started_at: float = field(default_factory=time.monotonic)
    step_started_at: float = field(default_factory=time.monotonic)
    step_timings: dict[str, float] = field(default_factory=dict)

    def start_step(self, step: str) -> None:
        """Close the previous step timing and transition to ``step``."""
        now_mono = time.monotonic()
        if self.current_step and self.current_step != "initializing":
            elapsed = round(max(0.0, now_mono - self.step_started_at), 2)
            self.step_timings[self.current_step] = round(
                self.step_timings.get(self.current_step, 0.0) + elapsed, 2
            )
        self.current_step = step
        self.step_started_at = now_mono

    def finish_current_step(self) -> None:
        """Record elapsed seconds for the active step without starting a new one."""
        now_mono = time.monotonic()
        if self.current_step and self.current_step != "initializing":
            elapsed = round(max(0.0, now_mono - self.step_started_at), 2)
            self.step_timings[self.current_step] = round(
                self.step_timings.get(self.current_step, 0.0) + elapsed, 2
            )
            self.step_started_at = now_mono

    @property
    def total_elapsed_seconds(self) -> float:
        return round(max(0.0, time.monotonic() - self.started_at), 2)

    @property
    def current_step_elapsed_seconds(self) -> float:
        return round(max(0.0, time.monotonic() - self.step_started_at), 2)

    def format_timeout_detail(self) -> str:
        """Format exact active step, step elapsed, total elapsed, and completed steps."""
        completed = ", ".join(
            f"{step}={sec:.2f}s" for step, sec in self.step_timings.items()
        )
        base = (
            f"step={self.current_step} "
            f"(step_elapsed={self.current_step_elapsed_seconds:.2f}s, "
            f"total_elapsed={self.total_elapsed_seconds:.2f}s)"
        )
        return f"{base}; completed=[{completed}]" if completed else base


class ScanTimeoutError(asyncio.TimeoutError):
    """TimeoutError enriched with exact active scan step and elapsed time telemetry."""

    def __init__(self, message: str, *, progress: Optional[ScanProgress] = None) -> None:
        super().__init__(message)
        self.progress = progress
        self.current_step = progress.current_step if progress is not None else "unknown"
        self.step_elapsed_seconds = (
            progress.current_step_elapsed_seconds if progress is not None else 0.0
        )
        self.total_elapsed_seconds = (
            progress.total_elapsed_seconds if progress is not None else 0.0
        )
        self.step_timings = dict(progress.step_timings) if progress is not None else {}


@dataclass
class ScanResult:
    """Structured output from a single market scanner cycle."""

    games_scanned: int = 0
    games_upserted: int = 0
    games_evaluated: int = 0
    opportunities: list[MarketOpportunity] = field(default_factory=list)
    deal_scores: list[DealScore] = field(default_factory=list)
    listings_to_pause: list[ListingPauseAlert] = field(default_factory=list)
    panic_stopped: bool = False
    busy: bool = False
    timed_out: bool = False
    elapsed_seconds: float = 0.0
    current_step: str = ""
    step_timings: dict[str, float] = field(default_factory=dict)
    # Maps xbox_product_id -> top-3 CompetitorListing list (cheapest first)
    # so callers can pass live competitor data to format_deal_card / send_deal_card.
    top_competitors_by_pid: dict[str, list[CompetitorListing]] = field(default_factory=dict)
    store_owned_excluded_count: int = 0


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


def _discount_usd(game: XboxGameInfo) -> Decimal:
    """Return absolute USD discount amount for prioritizing highest dollar savings."""
    if (
        game.is_on_sale
        and game.us_sale_price_usd is not None
        and game.us_list_price_usd > Decimal("0")
        and game.us_sale_price_usd < game.us_list_price_usd
    ):
        return game.us_list_price_usd - game.us_sale_price_usd
    return Decimal("0")


def _parse_optional_decimal(value: Optional[Decimal | float | int | str]) -> Optional[Decimal]:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


async def _emit_progress(
    on_progress: Optional[Callable[[dict[str, Any]], Any]],
    payload: dict[str, Any],
) -> None:
    if on_progress is None:
        return
    res = on_progress(payload)
    if inspect.isawaitable(res):
        await res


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


@dataclass(frozen=True)
class AccountCoverageDiagnosis:
    """Result of evaluating MS account coverage and the exact blocking cause."""

    eligible_account: Optional[Any]
    failure_reason: Optional[Literal["quota_exhausted", "low_balance"]]


def accounts_with_rolled_over_24h_quota(
    accounts: Sequence[MSAccount],
    *,
    now: Optional[datetime] = None,
) -> list[Any]:
    """
    Build a read-only effective account view where rolled-over 24h windows
    (``last_gift_at < now - 24h``) and ``cooldown_until`` vs ``now`` are
    evaluated accurately without mutating SQLAlchemy ORM instances.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cutoff_24h = now_utc - timedelta(hours=24)
    effective: list[Any] = []
    for acc in accounts:
        last_gift = _ensure_utc(getattr(acc, "last_gift_at", None))
        cd = _ensure_utc(getattr(acc, "cooldown_until", None))
        rolled_24h = (
            last_gift is not None
            and last_gift < cutoff_24h
            and int(getattr(acc, "gifts_sent_24h", 0)) > 0
        )
        cd_expired = cd is not None and cd <= now_utc
        cd_active = cd is not None and cd > now_utc
        if rolled_24h or cd_expired or cd_active:
            effective.append(
                SimpleNamespace(
                    id=getattr(acc, "id", None),
                    status=acc.status,
                    cooldown_until=(
                        None
                        if cd_expired
                        else (
                            datetime.now(tz=timezone.utc) + timedelta(days=3650)
                            if cd_active
                            else acc.cooldown_until
                        )
                    ),
                    balance_usd=acc.balance_usd,
                    gifts_sent_24h=0 if rolled_24h else acc.gifts_sent_24h,
                    gifts_sent_14d=acc.gifts_sent_14d,
                    funding_rate=acc.funding_rate,
                )
            )
        else:
            effective.append(acc)
    return effective


def diagnose_account_coverage(
    accounts: Sequence[Any],
    required_amount_usd: Decimal,
    *,
    now: Optional[datetime] = None,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
    max_balance_usd: Optional[float] = None,
) -> AccountCoverageDiagnosis:
    """
    Determine whether an active MSAccount can fulfill ``required_amount_usd``.

    When none is eligible, distinguishes:
      - ``"quota_exhausted"``: at least one active account has sufficient
        ``balance_usd >= required_amount_usd`` (<= ``max_balance_usd``),
        but all such accounts are blocked by 24h/14d gift limits or cooldown.
      - ``"low_balance"``: no active account can cover ``required_amount_usd``.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cap_24h = max_gifts_24h if max_gifts_24h is not None else settings.MAX_GIFTS_PER_ACCOUNT_24H
    cap_14d = max_gifts_14d if max_gifts_14d is not None else settings.MAX_GIFTS_PER_ACCOUNT_14D
    cap_balance = max_balance_usd if max_balance_usd is not None else settings.MAX_ACCOUNT_BALANCE_USD

    eval_accounts = accounts_with_rolled_over_24h_quota(accounts, now=now_utc)
    eligible = select_best_ms_account(
        eval_accounts,
        required_amount_usd=required_amount_usd,
        max_gifts_24h=cap_24h,
        max_gifts_14d=cap_14d,
        max_balance_usd=cap_balance,
    )
    if eligible is not None:
        return AccountCoverageDiagnosis(eligible_account=eligible, failure_reason=None)

    for acc in eval_accounts:
        if getattr(acc, "status", None) != MSAccountStatus.active.value:
            continue
        bal = Decimal(str(getattr(acc, "balance_usd", 0.0)))
        if bal < required_amount_usd or float(bal) > cap_balance:
            continue
        cd = _ensure_utc(getattr(acc, "cooldown_until", None))
        if (
            int(getattr(acc, "gifts_sent_24h", 0)) >= cap_24h
            or int(getattr(acc, "gifts_sent_14d", 0)) >= cap_14d
            or (cd is not None and cd > now_utc)
        ):
            return AccountCoverageDiagnosis(
                eligible_account=None,
                failure_reason="quota_exhausted",
            )

    return AccountCoverageDiagnosis(
        eligible_account=None,
        failure_reason="low_balance",
    )


def format_quota_guard_alert(
    paused_count: int,
    accounts: Sequence[MSAccount],
    *,
    now: Optional[datetime] = None,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
    dry_run: bool = False,
) -> str:
    """Format one concise grouped Telegram alert for gift-quota / cooldown pauses."""
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cap_24h = max_gifts_24h if max_gifts_24h is not None else settings.MAX_GIFTS_PER_ACCOUNT_24H
    cap_14d = max_gifts_14d if max_gifts_14d is not None else settings.MAX_GIFTS_PER_ACCOUNT_14D

    active_accounts = sorted(
        (acc for acc in accounts if acc.status == MSAccountStatus.active.value),
        key=lambda a: int(getattr(a, "id", 0) or 0),
    )
    acc_parts: list[str] = []
    low_bal_ids: list[int] = []
    for acc in active_accounts:
        acc_id = int(getattr(acc, "id", 0) or 0)
        cd = _ensure_utc(getattr(acc, "cooldown_until", None))
        hit_24h = int(acc.gifts_sent_24h) >= cap_24h
        hit_14d = int(acc.gifts_sent_14d) >= cap_14d
        on_cd = cd is not None and cd > now_utc
        if hit_24h or hit_14d or on_cd:
            limits: list[str] = []
            if hit_24h:
                limits.append(f"24h/14d gift limit ({acc.gifts_sent_24h}/{cap_24h})")
            elif hit_14d:
                limits.append(f"14d gift limit ({acc.gifts_sent_14d}/{cap_14d})")
            if on_cd and cd is not None:
                limits.append(f"cooldown until {cd.strftime('%H:%M UTC')}")
            acc_parts.append(
                f"Account #{acc_id} has ${acc.balance_usd:.2f} but hit {' & '.join(limits)}"
            )
        else:
            acc_parts.append(f"Account #{acc_id} has ${acc.balance_usd:.2f}")
            low_bal_ids.append(acc_id)

    accounts_summary = "; ".join(acc_parts) if acc_parts else "No active MS accounts available"
    if low_bal_ids:
        targets = ", ".join(f"#{aid}" for aid in low_bal_ids)
        action_hint = f"Top up {targets} or wait for 24h window reset."
    else:
        action_hint = "Add/top up another account or wait for 24h window reset."

    noun = "listing" if paused_count == 1 else "listings"
    dry_tag = " [DRY_RUN]" if dry_run else ""
    return (
        f"⏸️ GIFT QUOTA GUARD{dry_tag}: Paused {paused_count} {noun} — "
        f"{accounts_summary}. {action_hint}"
    )


async def pace_bulk_status_call(
    index: int,
    total: int,
    *,
    threshold: int = BULK_STATUS_PACE_THRESHOLD,
    delay_seconds: float = BULK_STATUS_PACE_DELAY_SECONDS,
) -> None:
    """Add a short pacing delay between Digiseller status calls when batch size > 5."""
    if total > threshold and index > 0 and not settings.DRY_RUN:
        await asyncio.sleep(delay_seconds)


def resolve_listing_cost_and_rate(
    listing: DigisellerListing,
    game: XboxGame,
    accounts: Sequence[MSAccount],
    *,
    inventory_lot: Optional[InventoryLot] = None,
    now: Optional[datetime] = None,
    strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    default_rate: Optional[Decimal] = None,
) -> tuple[Decimal, Decimal, bool]:
    """
    Resolve effective ``(cost_base_usd, funding_rate, is_stocked)`` for a listing.

    When ``listing.fulfillment_mode == "stocked"``, uses ``listing.cost_basis_usd``
    (falling back to ``inventory_lot.unit_cost_usd``) with ``funding_rate = 1.0``
    so margins and floors reflect already-purchased stock rather than live Xbox US
    Store prices.
    """
    is_stocked = (
        (getattr(listing, "fulfillment_mode", "on_demand") or "on_demand")
        .strip()
        .lower()
        == "stocked"
    )
    if is_stocked:
        raw_basis = getattr(listing, "cost_basis_usd", None)
        if raw_basis is None and inventory_lot is not None:
            raw_basis = getattr(inventory_lot, "unit_cost_usd", None)
        if raw_basis is not None:
            return Decimal(str(raw_basis)), Decimal("1.0"), True

    xbox_cost = (
        Decimal(str(game.us_sale_price_usd))
        if game.is_on_sale and game.us_sale_price_usd is not None
        else Decimal(str(game.us_list_price_usd))
    )
    eff_rate = compute_effective_funding_rate(
        accounts,
        xbox_cost,
        now=now,
        strategy=strategy,
        default_rate=default_rate,
    )
    return xbox_cost, eff_rate, is_stocked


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
    accounts: Optional[Sequence[MSAccount]] = None,
    *,
    now: Optional[datetime] = None,
    shutoff_hours: Optional[int] = None,
    min_profit_usd: Optional[Decimal] = None,
    total_fee_pct: Optional[Decimal] = None,
    funding_rate_strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    check_profit_floor: bool = True,
    stats_out: Optional[dict[str, int]] = None,
) -> list[ListingPauseAlert]:
    """
    Evaluate all active ``DigisellerListing``s for urgent pause triggers:
      - ``sale_end_at`` is within ``SALE_EXPIRY_SHUTOFF_HOURS`` (or already expired)
      - Current Xbox US cost yields net profit < ``MIN_NET_PROFIT_USD``
        (when ``check_profit_floor=True``)
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    hours = shutoff_hours if shutoff_hours is not None else settings.SALE_EXPIRY_SHUTOFF_HOURS
    min_profit = min_profit_usd if min_profit_usd is not None else settings.min_net_profit_decimal
    fee_pct = total_fee_pct if total_fee_pct is not None else settings.total_fee_decimal
    cutoff = now_utc + timedelta(hours=hours)

    stmt = (
        select(DigisellerListing, XboxGame, InventoryLot)
        .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
        .outerjoin(InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id)
        .where(DigisellerListing.is_active.is_(True))
        .order_by(DigisellerListing.id.asc())
    )
    rows = (await session.execute(stmt)).all()
    if stats_out is not None:
        stats_out["checked_listings"] = len(rows)

    resolved_accounts: Optional[Sequence[MSAccount]] = accounts
    alerts: list[ListingPauseAlert] = []
    for listing, game, lot in rows:
        is_stocked = (
            (getattr(listing, "fulfillment_mode", "on_demand") or "on_demand")
            .strip()
            .lower()
            == "stocked"
        )
        sale_end_utc = _ensure_utc(game.sale_end_at)
        # Stocked keys are already purchased — ending an Xbox US sale never raises
        # their cost basis and must NEVER trigger sale_expiring_soon / sale_expired.
        expiring = (
            False
            if is_stocked
            else (sale_end_utc is not None and sale_end_utc <= cutoff)
        )
        if not check_profit_floor and not expiring:
            continue

        if resolved_accounts is None and not is_stocked:
            resolved_accounts = (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()

        xbox_cost, eff_rate, _ = resolve_listing_cost_and_rate(
            listing,
            game,
            resolved_accounts or (),
            inventory_lot=lot,
            now=now_utc,
            strategy=funding_rate_strategy,
        )
        sell_price = _round2(Decimal(str(listing.current_price_usd)))
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            total_fee_pct=fee_pct,
        )

        low_profit = check_profit_floor and net_profit < min_profit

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


def listing_pause_reason_key(digiseller_product_id: int) -> str:
    """Return the SystemSetting key persisting an automatic pause reason."""
    return f"{LISTING_PAUSE_REASON_PREFIX}{int(digiseller_product_id)}"


def normalize_auto_pause_reason(raw_reason: str) -> str:
    """Map alert reasons onto canonical LISTING_PAUSE_REASON values."""
    cleaned = (raw_reason or "").strip().lower()
    if cleaned in (
        "sale_expiring_soon",
        "sale_expired",
        "low_balance",
        "quota_exhausted",
        "negative_margin",
    ):
        return cleaned
    if cleaned == "profit_below_minimum":
        return "negative_margin"
    return cleaned or "negative_margin"


def parse_listing_pause_reason(raw_value: Optional[str]) -> Optional[dict[str, Any]]:
    """Deserialize JSON stored under ``LISTING_PAUSE_REASON:{pid}``, or return None."""
    if not raw_value or not isinstance(raw_value, str):
        return None
    try:
        loaded = json.loads(raw_value)
    except ValueError:
        return None
    return loaded if isinstance(loaded, dict) else None


async def save_listing_pause_reason(
    session: AsyncSession,
    digiseller_product_id: int,
    *,
    reason: str,
    xbox_product_id: str,
    paused_at: Optional[datetime] = None,
) -> SystemSetting:
    """Persist automatic pause reason metadata so expired/low-balance listings can auto-reactivate."""
    now_utc = _ensure_utc(paused_at) or datetime.now(tz=timezone.utc)
    key = listing_pause_reason_key(digiseller_product_id)
    payload = json.dumps(
        {
            "reason": normalize_auto_pause_reason(reason),
            "paused_at": now_utc.isoformat(),
            "xbox_product_id": str(xbox_product_id or "").strip().upper(),
        },
        separators=(",", ":"),
    )
    row = await session.get(SystemSetting, key)
    if row is None:
        row = SystemSetting(key=key, value=payload)
        session.add(row)
    else:
        row.value = payload
    await session.flush()
    return row


async def clear_listing_pause_reason(
    session: AsyncSession,
    digiseller_product_id: int,
) -> bool:
    """Delete any stored ``LISTING_PAUSE_REASON:{pid}`` entry. Returns True if removed."""
    row = await session.get(SystemSetting, listing_pause_reason_key(digiseller_product_id))
    if row is None:
        return False
    await session.delete(row)
    await session.flush()
    return True


async def check_and_reactivate_paused_listings(
    session: AsyncSession,
    digiseller_client: Any,
    xbox_client: XboxCatalogClient,
    bot: Any = None,
    *,
    now: Optional[datetime] = None,
    admin_id: Optional[int] = None,
    force: bool = False,
) -> dict[str, Any]:
    """
    Re-evaluate inactive ``on_demand`` listings paused automatically for
    ``sale_expiring_soon``, ``sale_expired``, ``low_balance``, or ``quota_exhausted``
    (rate-limited to once every 30 minutes via ``SystemSetting('LAST_REACTIVATION_CHECK')``).

    Reactivates a listing ONLY when ALL 3 safety gates pass:
      1. Sale Runway Gate: either not on a temporary sale (``is_on_sale=False``)
         OR ``sale_end_at`` is strictly > 6 hours in the future.
      2. Account Coverage Gate: at least one active eligible ``MSAccount`` covers
         the live Xbox US price via ``diagnose_account_coverage``.
      3. Profitability Gate: current listing price >= breakeven AND yields
         ``net_profit >= $1.50`` via locked ``src/core/pricing.py``.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    result: dict[str, Any] = {
        "skipped_panic": False,
        "skipped_rate_limited": False,
        "checked_count": 0,
        "reactivated_product_ids": [],
        "skipped_reasons": {},
        "errors": [],
    }

    if await is_panic_stopped(session):
        result["skipped_panic"] = True
        return result

    if not force:
        last_row = await session.get(SystemSetting, LAST_REACTIVATION_CHECK_KEY)
        if last_row is not None and last_row.value.strip():
            last_dt = _parse_scan_lock_until(last_row.value)
            if (
                last_dt is not None
                and last_dt <= now_utc
                and (now_utc - last_dt) < timedelta(minutes=REACTIVATION_CHECK_INTERVAL_MINUTES)
            ):
                result["skipped_rate_limited"] = True
                return result

    stamp_row = await session.get(SystemSetting, LAST_REACTIVATION_CHECK_KEY)
    if stamp_row is None:
        session.add(SystemSetting(key=LAST_REACTIVATION_CHECK_KEY, value=now_utc.isoformat()))
    else:
        stamp_row.value = now_utc.isoformat()
    await session.flush()

    inactive_rows = (
        await session.execute(
            select(DigisellerListing, XboxGame)
            .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .where(DigisellerListing.is_active.is_(False))
            .order_by(DigisellerListing.id.asc())
        )
    ).all()

    on_demand_rows = [
        (listing, game)
        for listing, game in inactive_rows
        if (getattr(listing, "fulfillment_mode", "on_demand") or "on_demand").strip().lower()
        == "on_demand"
    ]
    if not on_demand_rows:
        return result

    reason_keys = [listing_pause_reason_key(l.digiseller_product_id) for l, _ in on_demand_rows]
    ignore_keys = [f"AUTO_SYNC_IGNORED:{l.digiseller_product_id}" for l, _ in on_demand_rows]
    setting_rows = (
        await session.scalars(
            select(SystemSetting).where(
                SystemSetting.key.in_([*reason_keys, *ignore_keys, "DEFAULT_FUNDING_RATE"])
            )
        )
    ).all()
    settings_by_key = {row.key: row for row in setting_rows}

    default_rate = settings.default_funding_rate_decimal
    rate_row = settings_by_key.get("DEFAULT_FUNDING_RATE")
    if rate_row is not None and rate_row.value.strip():
        try:
            parsed_rate = float(rate_row.value.strip())
            if math.isfinite(parsed_rate) and 0.0 < parsed_rate <= 1.0:
                default_rate = Decimal(str(parsed_rate))
        except ValueError:
            pass

    accounts = (
        await session.scalars(
            select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
        )
    ).all()
    effective_accounts = accounts_with_rolled_over_24h_quota(accounts, now=now_utc)

    target_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID
    runway_cutoff = now_utc + timedelta(hours=REACTIVATION_MIN_RUNWAY_HOURS)
    eligible_to_activate: list[tuple[DigisellerListing, Optional[SystemSetting], int, XboxGameData, Optional[datetime], Decimal, Decimal]] = []

    for listing, game in on_demand_rows:
        digi_pid = int(listing.digiseller_product_id)
        if f"AUTO_SYNC_IGNORED:{digi_pid}" in settings_by_key:
            result["skipped_reasons"][digi_pid] = "auto_sync_ignored"
            continue

        reason_row = settings_by_key.get(listing_pause_reason_key(digi_pid))
        pause_meta = parse_listing_pause_reason(reason_row.value) if reason_row is not None else None
        if not pause_meta:
            continue
        pause_reason = str(pause_meta.get("reason") or "").strip().lower()
        if pause_reason not in AUTO_REACTIVATE_REASONS:
            result["skipped_reasons"][digi_pid] = f"ineligible_reason:{pause_reason}"
            continue

        result["checked_count"] += 1
        target_xbox_id = str(
            pause_meta.get("xbox_product_id") or listing.xbox_product_id or ""
        ).strip().upper()
        if not target_xbox_id:
            result["skipped_reasons"][digi_pid] = "missing_xbox_product_id"
            continue

        try:
            live_game = await xbox_client.fetch_product_metadata_relaxed(target_xbox_id)
        except Exception as exc:
            logger.warning(
                "Auto-reactivation Xbox metadata fetch failed for #{} ({}): {}",
                digi_pid,
                target_xbox_id,
                exc,
            )
            result["errors"].append(f"#{digi_pid}: {exc}")
            result["skipped_reasons"][digi_pid] = "xbox_fetch_error"
            continue

        if live_game is None:
            result["skipped_reasons"][digi_pid] = "xbox_not_found"
            continue

        # Update DB XboxGame with latest live US price & sale_end_at
        game.title = live_game.title
        game.edition = live_game.edition
        game.us_list_price_usd = float(live_game.us_list_price_usd)
        game.us_sale_price_usd = (
            float(live_game.us_sale_price_usd)
            if live_game.us_sale_price_usd is not None
            else None
        )
        game.is_on_sale = bool(live_game.is_on_sale)
        game.sale_end_at = _ensure_utc(live_game.sale_end_at)
        if live_game.cover_image_url:
            game.cover_image_url = live_game.cover_image_url
        game.last_checked_at = now_utc
        await session.flush()

        live_cost = _round2(
            live_game.us_sale_price_usd
            if live_game.is_on_sale and live_game.us_sale_price_usd is not None
            else live_game.us_list_price_usd
        )
        if live_cost <= Decimal("0.00"):
            result["skipped_reasons"][digi_pid] = "invalid_live_cost"
            continue

        # Gate 1: Sale Runway Gate (> 6 hours if on temporary sale, or not on temporary sale)
        sale_end_utc = _ensure_utc(live_game.sale_end_at)
        if live_game.is_on_sale:
            if sale_end_utc is None or sale_end_utc <= runway_cutoff:
                result["skipped_reasons"][digi_pid] = "sale_runway_under_6h"
                continue

        # Gate 2: Account Coverage Gate
        coverage = diagnose_account_coverage(
            effective_accounts,
            live_cost,
            now=now_utc,
            max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
            max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
            max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
        )
        if coverage.eligible_account is None:
            result["skipped_reasons"][digi_pid] = (
                coverage.failure_reason or "no_account_coverage"
            )
            continue

        # Gate 3: Profitability Gate via locked src/core/pricing.py
        eff_rate = compute_effective_funding_rate(
            effective_accounts,
            live_cost,
            now=now_utc,
            default_rate=default_rate,
        )
        sell_price = _round2(Decimal(str(listing.current_price_usd)))
        breakeven_price = calculate_min_sell_price(
            xbox_us_price_usd=live_cost,
            funding_rate=eff_rate,
            min_profit_usd=Decimal("0.00"),
            total_fee_pct=settings.total_fee_decimal,
        )
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=live_cost,
            funding_rate=eff_rate,
            total_fee_pct=settings.total_fee_decimal,
        )
        if sell_price < breakeven_price or net_profit < REACTIVATION_MIN_NET_PROFIT_USD:
            result["skipped_reasons"][digi_pid] = (
                f"profit_below_min (${net_profit:.2f} < ${REACTIVATION_MIN_NET_PROFIT_USD:.2f})"
            )
            continue

        eligible_to_activate.append(
            (listing, reason_row, digi_pid, live_game, sale_end_utc, live_cost, net_profit)
        )

    # All 3 safety gates passed -> re-enable eligible listings with queue-safe pacing
    total_to_activate = len(eligible_to_activate)
    for idx, (
        listing,
        reason_row,
        digi_pid,
        live_game,
        sale_end_utc,
        live_cost,
        net_profit,
    ) in enumerate(eligible_to_activate):
        await pace_bulk_status_call(idx, total_to_activate)
        try:
            await digiseller_client.set_product_active(digi_pid, True)
        except Exception as exc:
            logger.error(
                "Auto-reactivation failed calling set_product_active({}, True): {}",
                digi_pid,
                exc,
            )
            result["errors"].append(f"#{digi_pid}: {exc}")
            result["skipped_reasons"][digi_pid] = "digiseller_enable_failed"
            continue

        listing.is_active = True
        if reason_row is not None:
            await session.delete(reason_row)
        await session.flush()
        result["reactivated_product_ids"].append(digi_pid)

        if live_game.is_on_sale and sale_end_utc is not None:
            window_str = f"Xbox sale renewed until {sale_end_utc.strftime('%Y-%m-%d %H:%M UTC')}"
        else:
            window_str = "Xbox regular US price active (Evergreen)"
        dry_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
        notice = (
            f"▶️ Auto-Reactivated Listing #{digi_pid}{dry_tag} — "
            f"{window_str} | Live Cost: ${live_cost:.2f} | Net Profit: +${net_profit:.2f}"
        )
        logger.info(notice)
        if bot is not None and target_admin > 0:
            try:
                from src.modules.telegram_bot._helpers import send_telegram_text

                await send_telegram_text(bot, target_admin, notice)
            except Exception as exc:
                logger.warning(
                    "Auto-reactivation Telegram notify failed for #{}: {}",
                    digi_pid,
                    exc,
                )

    return result


class ScannerService:
    """Coordinates Xbox catalog fetching, expiry checks, competitor scoring, and DB persistence."""

    def __init__(
        self,
        xbox_catalog: XboxCatalogClient,
        plati_analyzer: PlatiAnalyzer,
        *,
        min_competitor_sales: int = 5,
        funding_rate_strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
        max_games_per_cycle: int = DEFAULT_MAX_GAMES_PER_CYCLE,
        recheck_cooldown_hours: int = DEFAULT_RECHECK_COOLDOWN_HOURS,
        catalog_deals_only: bool = True,
        catalog_max_items: int = 60,
        min_list_price_usd: Optional[Decimal | float | int | str] = None,
        sort_by: Literal["discount_pct", "discount_usd"] = "discount_pct",
        digiseller_client: Optional[Any] = None,
        fetch_live_store: bool = False,
    ) -> None:
        self._xbox_catalog = xbox_catalog
        self._plati_analyzer = plati_analyzer
        self._digiseller_client = digiseller_client
        self._fetch_live_store = bool(fetch_live_store)
        self._min_competitor_sales = max(0, min_competitor_sales)
        self._funding_rate_strategy = funding_rate_strategy
        self._max_games_per_cycle = max(0, int(max_games_per_cycle))
        self._recheck_cooldown_hours = max(0, int(recheck_cooldown_hours))
        self._catalog_deals_only = bool(catalog_deals_only)
        self._catalog_max_items = max(1, int(catalog_max_items))
        self._min_list_price_usd = _parse_optional_decimal(min_list_price_usd)
        self._sort_by: Literal["discount_pct", "discount_usd"] = sort_by
        self.last_progress: Optional[ScanProgress] = None

    async def _fetch_catalog_games(
        self,
        *,
        deals_only: bool,
        max_items: int,
    ) -> list[XboxGameData]:
        """Call ``fetch_deals_and_top_games`` while tolerating minimal test doubles."""
        fn = self._xbox_catalog.fetch_deals_and_top_games
        try:
            params = inspect.signature(fn).parameters
            accepts_kwargs = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            )
            if accepts_kwargs or ("deals_only" in params and "max_items" in params):
                return await fn(deals_only=deals_only, max_items=max_items)
        except (TypeError, ValueError):
            pass
        return await fn()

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
        has_fresh_catalog_stamp = False
        if refreshed_row is not None and refreshed_row.value.strip():
            refreshed_at = _parse_scan_lock_until(refreshed_row.value)
            if (
                refreshed_at is None
                or refreshed_at < cache_cutoff
                or refreshed_at > now_utc + timedelta(minutes=5)
            ):
                return None
            has_fresh_catalog_stamp = True

        if not has_fresh_catalog_stamp:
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
        deals_only: bool,
        catalog_max_items: int,
        min_list_price_usd: Optional[Decimal],
        sort_by: Literal["discount_pct", "discount_usd"],
        progress: ScanProgress,
        on_progress: Optional[Callable[[dict[str, Any]], Any]] = None,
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
            deals_only=deals_only,
            catalog_max_items=catalog_max_items,
            min_list_price_usd=min_list_price_usd,
            sort_by=sort_by,
            progress=progress,
            on_progress=on_progress,
        )
        try:
            if timeout_seconds is not None and timeout_seconds > 0:
                return await asyncio.wait_for(coro, timeout=float(timeout_seconds))
            return await coro
        except asyncio.TimeoutError as exc:
            progress.finish_current_step()
            detail = progress.format_timeout_detail()
            logger.warning(
                "Market scan cycle timed out after {}s ({})",
                timeout_seconds,
                detail,
            )
            raise ScanTimeoutError(
                f"Scan timed out after {timeout_seconds}s at {detail}",
                progress=progress,
            ) from exc

    async def run_scan_cycle(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int] = None,
        now: Optional[datetime] = None,
        max_games_per_cycle: Optional[int] = None,
        recheck_cooldown_hours: Optional[int] = None,
        catalog_cache_hours: int = DEFAULT_CATALOG_CACHE_HOURS,
        force_refresh_catalog: bool = False,
        timeout_seconds: Optional[float] = DEFAULT_SCAN_TIMEOUT_SECONDS,
        deals_only: Optional[bool] = None,
        catalog_max_items: Optional[int] = None,
        min_list_price_usd: Optional[Decimal | float | int | str] = None,
        sort_by: Optional[Literal["discount_pct", "discount_usd"]] = None,
        lease_seconds: int = DEFAULT_SCAN_LEASE_SECONDS,
        progress: Optional[ScanProgress] = None,
        on_progress: Optional[Callable[[dict[str, Any]], Any]] = None,
    ) -> ScanResult:
        """
        Execute one bounded market scan cycle guarded by the self-healing DB lease
        ``SCAN_LOCK_UNTIL`` (90s TTL by default) and optional ``asyncio.wait_for`` timeout.
        """
        now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
        resolved_max_games = (
            self._max_games_per_cycle
            if max_games_per_cycle is None
            else max(0, int(max_games_per_cycle))
        )
        resolved_cooldown = (
            self._recheck_cooldown_hours
            if recheck_cooldown_hours is None
            else max(0, int(recheck_cooldown_hours))
        )
        resolved_deals_only = (
            self._catalog_deals_only if deals_only is None else bool(deals_only)
        )
        resolved_max_items = (
            self._catalog_max_items
            if catalog_max_items is None
            else max(1, int(catalog_max_items))
        )
        resolved_min_list_price = (
            _parse_optional_decimal(min_list_price_usd)
            if min_list_price_usd is not None
            else self._min_list_price_usd
        )
        resolved_sort_by: Literal["discount_pct", "discount_usd"] = (
            sort_by if sort_by is not None else self._sort_by
        )
        active_progress = progress if progress is not None else ScanProgress()
        self.last_progress = active_progress

        if _scan_lease_held.get():
            return await self._run_scan_with_timeout(
                session,
                xbox_category_id=xbox_category_id,
                now_utc=now_utc,
                max_games_per_cycle=resolved_max_games,
                recheck_cooldown_hours=resolved_cooldown,
                catalog_cache_hours=catalog_cache_hours,
                force_refresh_catalog=force_refresh_catalog,
                timeout_seconds=timeout_seconds,
                deals_only=resolved_deals_only,
                catalog_max_items=resolved_max_items,
                min_list_price_usd=resolved_min_list_price,
                sort_by=resolved_sort_by,
                progress=active_progress,
                on_progress=on_progress,
            )

        if await is_panic_stopped(session):
            logger.warning("PANIC_STOP is active — aborting market scan cycle")
            return ScanResult(panic_stopped=True)

        acquired = await acquire_scan_lease_on_session(
            session, now=now_utc, lease_seconds=lease_seconds
        )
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
                max_games_per_cycle=resolved_max_games,
                recheck_cooldown_hours=resolved_cooldown,
                catalog_cache_hours=catalog_cache_hours,
                force_refresh_catalog=force_refresh_catalog,
                timeout_seconds=timeout_seconds,
                deals_only=resolved_deals_only,
                catalog_max_items=resolved_max_items,
                min_list_price_usd=resolved_min_list_price,
                sort_by=resolved_sort_by,
                progress=active_progress,
                on_progress=on_progress,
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
        deals_only: bool = True,
        catalog_max_items: int = 60,
        min_list_price_usd: Optional[Decimal] = None,
        sort_by: Literal["discount_pct", "discount_usd"] = "discount_pct",
        progress: Optional[ScanProgress] = None,
        on_progress: Optional[Callable[[dict[str, Any]], Any]] = None,
    ) -> ScanResult:
        """
        Internal scan cycle implementation:
          1. Abort immediately if PANIC_STOP is active.
          2. Reuse fresh 6-hour ``XboxGame`` DB sale cache when available (unless
             ``force_refresh_catalog=True``), otherwise fetch bounded Xbox US deals
             and COMMIT ``XboxGame`` rows to DB immediately BEFORE any Plati lookups.
          3. Run Expiry & Margin Guard on active ``DigisellerListing`` rows.
          4. Filter out active listings, skipped opportunities, non-sale games, and
             games checked within ``recheck_cooldown_hours`` (default 4h), sort by
             discount % descending, and slice to ``max_games_per_cycle`` (default 3).
          5. Evaluate the 3 games ONE BY ONE: fetch Plati competitors (no DB lock held),
             then immediately update ``XboxGame.last_checked_at`` + stage/commit any new
             or updated ``MarketOpportunity`` after EACH game finishes.
        """
        now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
        active_progress = progress if progress is not None else ScanProgress()
        self.last_progress = active_progress

        active_progress.start_step("checking_panic_stop")
        if await is_panic_stopped(session):
            logger.warning("PANIC_STOP is active — aborting market scan cycle")
            active_progress.finish_current_step()
            return ScanResult(
                panic_stopped=True,
                elapsed_seconds=active_progress.total_elapsed_seconds,
                current_step=active_progress.current_step,
                step_timings=dict(active_progress.step_timings),
            )

        if settings.DRY_RUN:
            logger.info(
                "DRY_RUN=True: staging pending_approval opportunities in DB only; no live listings altered"
            )

        # Phase 1: Reuse 6h XboxGame DB cache or fetch bounded Xbox US deals & commit immediately
        active_progress.start_step("loading_catalog_cache")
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
            active_progress.start_step("fetching_xbox_catalog")
            games = await self._fetch_catalog_games(
                deals_only=deals_only,
                max_items=catalog_max_items,
            )

        giftable_games = [g for g in games if g.is_giftable]
        opps_by_pid, active_listing_pids, existing_games_by_pid = await self._load_existing_state(
            session, [g.product_id for g in giftable_games]
        )

        # Snapshot prior DB pricing/timestamps BEFORE catalog upsert so cooldown & price-change bypass remain accurate
        prior_game_state: dict[str, tuple[Decimal, bool, Optional[datetime]]] = {}
        for pid, row in existing_games_by_pid.items():
            old_cost = _round2(
                Decimal(
                    str(
                        row.us_sale_price_usd
                        if row.is_on_sale and row.us_sale_price_usd is not None
                        else row.us_list_price_usd
                    )
                )
            )
            prior_game_state[pid] = (
                old_cost,
                bool(row.is_on_sale),
                _ensure_utc(row.last_checked_at),
            )

        upserted_count = 0
        if not used_catalog_cache:
            active_progress.start_step("persisting_xbox_catalog")
            upserted_count = await upsert_xbox_games(
                session,
                games,
                now=now_utc,
                checked_product_ids=set(active_listing_pids),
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
            # Commit Xbox catalog IMMEDIATELY before starting any Plati competitor lookups
            await session.commit()

        await _emit_progress(
            on_progress,
            {
                "event": "catalog_ready",
                "games_count": len(games),
                "giftable_count": len(giftable_games),
                "upserted_count": upserted_count,
                "used_cache": used_catalog_cache,
            },
        )

        # Phase 2: Load active MS accounts & run Expiry/Margin Guard against fresh DB catalog
        active_progress.start_step("checking_expiry_and_margin_guard")
        accounts = (
            await session.execute(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).scalars().all()
        listings_to_pause = await check_expiry_and_profit_guard(
            session,
            accounts,
            now=now_utc,
            funding_rate_strategy=self._funding_rate_strategy,
        )
        await _emit_progress(
            on_progress,
            {
                "event": "expiry_guard",
                "pause_alerts_count": len(listings_to_pause),
            },
        )

        # Phase 3: Select up to `max_games_per_cycle` uninspected sale games sorted by discount
        active_progress.start_step("selecting_candidates")
        scan_http_client = getattr(self._plati_analyzer, "_raw_http", None) or getattr(
            getattr(self._xbox_catalog, "_http", None), "_client", None
        )
        store_index: StoreOwnedIndex = await load_live_store_owned_index(
            session,
            http_client=scan_http_client,
            digiseller_client=self._digiseller_client,
            allow_mock_http=self._fetch_live_store,
        )
        excluded_store_count = 0

        cooldown_hours = max(0, int(recheck_cooldown_hours))
        cooldown_cutoff = now_utc - timedelta(hours=cooldown_hours)
        eligible_candidates: list[tuple[XboxGameInfo, Optional[MarketOpportunity]]] = []

        for game in giftable_games:
            if game.product_id in active_listing_pids or game.product_id in store_index.active_xbox_pids:
                excluded_store_count += 1
                continue
            game_store_key = canonical_store_key(game.title, game.edition)
            if game_store_key and game_store_key in store_index.owned_title_keys:
                excluded_store_count += 1
                continue
            if not game.is_on_sale:
                continue
            if min_list_price_usd is not None and game.us_list_price_usd < min_list_price_usd:
                continue

            should_skip, pending_opp = self._classify_existing_opportunities(
                opps_by_pid.get(game.product_id, ()), now_utc
            )
            if should_skip:
                continue

            prior = prior_game_state.get(game.product_id)
            if prior is not None and cooldown_hours > 0:
                old_cost, old_on_sale, last_checked = prior
                if last_checked is not None and last_checked > cooldown_cutoff:
                    new_cost = _round2(
                        game.us_sale_price_usd
                        if game.is_on_sale and game.us_sale_price_usd is not None
                        else game.us_list_price_usd
                    )
                    if old_cost == new_cost and old_on_sale == bool(game.is_on_sale):
                        continue

            eligible_candidates.append((game, pending_opp))

        if excluded_store_count > 0:
            logger.info(
                "ScannerService excluded {} game(s) already owned in live Digiseller store / DB (live_store_items={}, db_listings={}).",
                excluded_store_count,
                store_index.live_store_count,
                store_index.db_listing_count,
            )

        if sort_by == "discount_usd":
            eligible_candidates.sort(
                key=lambda item: (_discount_usd(item[0]), _discount_percentage(item[0])),
                reverse=True,
            )
        else:
            eligible_candidates.sort(
                key=lambda item: _discount_percentage(item[0]),
                reverse=True,
            )
        batch_limit = max(0, int(max_games_per_cycle))
        selected_candidates = eligible_candidates[:batch_limit]
        await _emit_progress(
            on_progress,
            {
                "event": "candidates_selected",
                "eligible_count": len(eligible_candidates),
                "selected_count": len(selected_candidates),
                "store_owned_excluded_count": excluded_store_count,
            },
        )

        # Phase 4: Process selected games ONE BY ONE and commit progress after EACH game
        min_profit = settings.min_net_profit_decimal
        total_fee = settings.total_fee_decimal
        created_or_updated: list[MarketOpportunity] = []
        deal_scores: list[DealScore] = []
        games_evaluated = 0
        top_competitors_by_pid: dict[str, list[CompetitorListing]] = {}
        plati_deadline = (
            active_progress.started_at + plati_budget_seconds
            if plati_budget_seconds is not None and plati_budget_seconds > 0
            else None
        )
        total_selected = len(selected_candidates)

        for idx, (game, pending_opp) in enumerate(selected_candidates, start=1):
            if plati_deadline is not None and time.monotonic() >= plati_deadline:
                logger.warning(
                    "Scan cycle soft Plati budget ({:.1f}s) reached after {} checks; stopping batch cleanly",
                    plati_budget_seconds,
                    games_evaluated,
                )
                break

            active_progress.start_step(f"checking_plati:{game.title}")
            await _emit_progress(
                on_progress,
                {
                    "event": "checking_game",
                    "index": idx,
                    "total": total_selected,
                    "game": game,
                },
            )
            try:
                competitors: list[CompetitorListing] = await self._plati_analyzer.find_key_competitors(
                    game.title,
                    edition=game.edition,
                    category_id=xbox_category_id,
                )
            except (httpx.HTTPError, ValueError) as exc:
                logger.warning(
                    "Plati competitor check failed for {pid} ({title}): {err}",
                    pid=game.product_id,
                    title=game.title,
                    err=str(exc),
                )
                await _emit_progress(
                    on_progress,
                    {
                        "event": "game_checked",
                        "index": idx,
                        "total": total_selected,
                        "game": game,
                        "status": "error",
                        "error": str(exc),
                    },
                )
                continue

            games_evaluated += 1
            staged_opp: Optional[MarketOpportunity] = None
            deal: Optional[DealScore] = None
            total_competitor_sales = 0
            game_status = "no_competitors"

            if competitors:
                total_competitor_sales = sum(max(0, c.sales_count) for c in competitors)
                if total_competitor_sales < self._min_competitor_sales:
                    game_status = "illiquid"
                    logger.debug(
                        "Skipping illiquid game {pid} ({title}): total competitor sales {sales} < {min_sales}",
                        pid=game.product_id,
                        title=game.title,
                        sales=total_competitor_sales,
                        min_sales=self._min_competitor_sales,
                    )
                else:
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
                        game_status = "below_min_profit"
                        logger.debug(
                            "Skipping low-profit game {pid} ({title}): profit ${profit} < ${min_profit}",
                            pid=game.product_id,
                            title=game.title,
                            profit=deal.expected_net_profit_usd,
                            min_profit=min_profit,
                        )
                    else:
                        game_status = "opportunity"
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
                            staged_opp = opp
                        else:
                            pending_opp.lowest_plati_key_price_usd = float(lowest.price_usd)
                            pending_opp.competitor_product_id = str(lowest.product_id)
                            pending_opp.competitor_sales_count = total_competitor_sales
                            pending_opp.suggested_sell_price_usd = float(deal.suggested_sell_price_usd)
                            pending_opp.expected_net_profit_usd = float(deal.expected_net_profit_usd)
                            pending_opp.effective_funding_rate = float(effective_rate)
                            staged_opp = pending_opp
                        # Store top-3 competitors for deal card display (both on ScanResult & transient opp attr)
                        top3 = competitors[:3]
                        top_competitors_by_pid[game.product_id] = top3
                        setattr(staged_opp, "_top_competitors", top3)

            active_progress.start_step(f"committing_game:{game.title}")
            get_meta = getattr(self._plati_analyzer, "get_last_discovery_meta", None)
            last_meta = get_meta(game.title, game.edition) if callable(get_meta) else None
            if isinstance(last_meta, dict) or competitors:
                from src.modules.market_scanner.repricer import save_plati_comp_cache

                await save_plati_comp_cache(
                    session,
                    game.product_id,
                    last_meta if isinstance(last_meta, dict) else None,
                    competitors=competitors,
                    game_title=game.title,
                    edition=game.edition,
                )
            db_game = await session.get(XboxGame, game.product_id)
            if db_game is not None:
                db_game.last_checked_at = now_utc
            await session.commit()

            if staged_opp is not None:
                created_or_updated.append(staged_opp)

            await _emit_progress(
                on_progress,
                {
                    "event": "game_checked",
                    "index": idx,
                    "total": total_selected,
                    "game": game,
                    "status": game_status,
                    "competitors_count": len(competitors),
                    "top_competitors": competitors[:3],
                    "lowest_competitor_price_usd": competitors[0].price_usd if competitors else None,
                    "total_sales": total_competitor_sales,
                    "deal": deal,
                    "opportunity": staged_opp,
                },
            )

        active_progress.finish_current_step()
        total_elapsed = active_progress.total_elapsed_seconds
        logger.info(
            "Scan cycle complete in {elapsed:.2f}s: scanned={scanned}, upserted={upserted}, "
            "evaluated={evaluated}, opportunities={opps}, pause_alerts={pauses}",
            elapsed=total_elapsed,
            scanned=len(games),
            upserted=upserted_count,
            evaluated=games_evaluated,
            opps=len(created_or_updated),
            pauses=len(listings_to_pause),
        )
        return ScanResult(
            games_scanned=len(games),
            games_upserted=upserted_count,
            games_evaluated=games_evaluated,
            opportunities=created_or_updated,
            deal_scores=deal_scores,
            listings_to_pause=listings_to_pause,
            panic_stopped=False,
            elapsed_seconds=total_elapsed,
            current_step="completed",
            step_timings=dict(active_progress.step_timings),
            top_competitors_by_pid=top_competitors_by_pid,
            store_owned_excluded_count=excluded_store_count,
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
    deals_only: bool = True,
    catalog_max_items: int = 60,
) -> ScanResult:
    """Convenience entrypoint wiring XboxCatalogClient + PlatiAnalyzer + ScannerService."""
    service = ScannerService(
        xbox_catalog=XboxCatalogClient(httpx_client),
        plati_analyzer=PlatiAnalyzer(httpx_client),
        min_competitor_sales=min_competitor_sales,
        max_games_per_cycle=max_games_per_cycle,
        recheck_cooldown_hours=recheck_cooldown_hours,
        catalog_deals_only=deals_only,
        catalog_max_items=catalog_max_items,
    )
    return await service.run_scan_cycle(
        session,
        xbox_category_id=xbox_category_id,
        max_games_per_cycle=max_games_per_cycle,
        recheck_cooldown_hours=recheck_cooldown_hours,
        catalog_cache_hours=catalog_cache_hours,
        force_refresh_catalog=force_refresh_catalog,
        deals_only=deals_only,
        catalog_max_items=catalog_max_items,
    )
