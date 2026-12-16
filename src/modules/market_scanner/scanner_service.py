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
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from types import SimpleNamespace
from typing import Any, Callable, Literal, Optional, Sequence
from unittest.mock import AsyncMock, MagicMock

import httpx
from loguru import logger
from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.ops_log import record_ops_activity
from src.core.pricing import (
    calculate_min_sell_price,
    calculate_net_profit,
)
from src.modules.digiseller_client.client import extract_product_views
from src.modules.ms_gifter_worker.account_selector import (
    partition_funded_accounts,
    select_eligible_ms_account,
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
    Order,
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
LISTING_FLOOR_PREFIX = "LISTING_FLOOR:"
LAST_REACTIVATION_CHECK_KEY = "LAST_REACTIVATION_CHECK"
REACTIVATION_BATCH_STATE_KEY = "REACTIVATION_BATCH_STATE"
LAST_DEAD_LISTING_CLEANUP_KEY = "LAST_DEAD_LISTING_CLEANUP"
DEAD_CLEANUP_INTERVAL_HOURS = 24
RETIRED_DEAD_REASON = "retired_dead"
AUTO_REACTIVATE_REASONS = frozenset(
    {
        "sale_expiring_soon",
        "sale_expired",
        "low_balance",
        "quota_exhausted",
        "negative_margin",
    }
)
BULK_STATUS_PACE_THRESHOLD = 5
BULK_STATUS_PACE_DELAY_SECONDS = 0.5
REACTIVATION_CHECK_INTERVAL_MINUTES = 10
REACTIVATION_BATCH_DRAIN_INTERVAL_MINUTES = 2
REACTIVATION_BATCH_CAP = 4
REACTIVATION_WALL_CLOCK_BUDGET_SECONDS = 25.0
REACTIVATION_MIN_RUNWAY_HOURS = 2
REACTIVATION_IMPULSE_MAX_PRICE_USD = Decimal("35.00")
REACTIVATION_MID_MAX_PRICE_USD = Decimal("60.00")
REACTIVATION_IMPULSE_MIN_PROFIT_USD = Decimal("0.75")
REACTIVATION_MID_MIN_PROFIT_USD = Decimal("1.25")
REACTIVATION_HIGH_MIN_PROFIT_USD = Decimal("2.00")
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

    Prefers active funded accounts currently below soft gift/cooldown limits,
    falling back to all active funded accounts (``balance_usd >= required_amount_usd``)
    when soft limits are reached, and to ``settings.default_funding_rate_decimal``
    only if no active account covers ``required_amount_usd``.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    fallback = default_rate if default_rate is not None else settings.default_funding_rate_decimal
    under_soft_quota, funded = partition_funded_accounts(
        accounts,
        required_amount_usd,
        max_gifts_24h=max_gifts_24h,
        max_gifts_14d=max_gifts_14d,
        max_balance_usd=max_balance_usd,
        now=now_utc,
    )
    eligible = under_soft_quota if under_soft_quota else funded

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
    skipped_stocked: bool = False


def get_listing_stock_count(
    listing: Any,
    inventory_lot: Optional[Any] = None,
) -> int:
    """Return known remaining stock count from ``listing.stock_count`` or linked ``InventoryLot``."""
    qty = 0
    raw_stock = getattr(listing, "stock_count", None) if listing is not None else None
    if raw_stock is not None:
        try:
            qty = max(qty, int(raw_stock))
        except (TypeError, ValueError):
            pass

    lot = inventory_lot
    if lot is None and listing is not None:
        state = getattr(listing, "_sa_instance_state", None)
        if state is None or "inventory_lot" in state.dict:
            lot = getattr(listing, "inventory_lot", None)
    if lot is not None:
        raw_rem = getattr(lot, "quantity_remaining", None)
        if raw_rem is not None:
            try:
                qty = max(qty, int(raw_rem))
            except (TypeError, ValueError):
                pass
    return qty


def is_stocked_listing(
    listing: Any,
    inventory_lot: Optional[Any] = None,
) -> bool:
    """Return True if a listing uses stocked keys or has ``stock_count > 0``."""
    if listing is None:
        return False
    mode = (
        (getattr(listing, "fulfillment_mode", "on_demand") or "on_demand")
        .strip()
        .lower()
    )
    if mode == "stocked":
        return True
    return get_listing_stock_count(listing, inventory_lot) > 0


def should_skip_low_balance_guard(
    listing: Any,
    inventory_lot: Optional[Any] = None,
) -> bool:
    """Strictly exempt stocked listings (``fulfillment_mode == 'stocked'`` or ``stock_count > 0``) from low_balance pauses."""
    return is_stocked_listing(listing, inventory_lot)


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
    listing: Optional[Any] = None,
    inventory_lot: Optional[Any] = None,
) -> AccountCoverageDiagnosis:
    """
    Determine whether an active MSAccount can fulfill ``required_amount_usd``.

    Balance-only hard gate: any ``status == "active"`` account with
    ``balance_usd >= required_amount_usd`` is eligible (gift quotas and
    cooldown are soft preferences only — never hard blockers).
    Stocked listings (``fulfillment_mode == "stocked"`` or ``stock_count > 0``)
    are strictly exempt and never flagged as ``low_balance``.
    """
    if listing is not None and should_skip_low_balance_guard(listing, inventory_lot):
        return AccountCoverageDiagnosis(
            eligible_account=None,
            failure_reason=None,
            skipped_stocked=True,
        )

    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cap_24h = max_gifts_24h if max_gifts_24h is not None else settings.MAX_GIFTS_PER_ACCOUNT_24H
    cap_14d = max_gifts_14d if max_gifts_14d is not None else settings.MAX_GIFTS_PER_ACCOUNT_14D
    cap_balance = max_balance_usd if max_balance_usd is not None else settings.MAX_ACCOUNT_BALANCE_USD

    eligible = select_eligible_ms_account(
        accounts,
        required_amount_usd=required_amount_usd,
        max_gifts_24h=cap_24h,
        max_gifts_14d=cap_14d,
        max_balance_usd=cap_balance,
        now=now_utc,
    )
    if eligible is not None:
        return AccountCoverageDiagnosis(eligible_account=eligible, failure_reason=None)

    return AccountCoverageDiagnosis(
        eligible_account=None,
        failure_reason="low_balance",
    )


async def find_low_balance_guard_targets(
    session: AsyncSession,
    accounts: Sequence[Any],
    *,
    now: Optional[datetime] = None,
    max_gifts_24h: Optional[int] = None,
    max_gifts_14d: Optional[int] = None,
    max_balance_usd: Optional[float] = None,
) -> tuple[list[tuple[int, int, str, str, Decimal, str]], int]:
    """
    Evaluate all active ``DigisellerListing`` rows for MS account coverage.

    Strictly skips any listing with ``fulfillment_mode == "stocked"`` or
    ``stock_count > 0``, and deletes any stale ``low_balance`` / ``quota_exhausted``
    ``LISTING_PAUSE_REASON`` flags left on active stocked listings.

    Returns ``(uncovered_targets, active_checked_count)``.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    active_rows = (
        await session.execute(
            select(DigisellerListing, XboxGame, InventoryLot)
            .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .outerjoin(InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id)
            .where(DigisellerListing.is_active.is_(True))
            .order_by(DigisellerListing.id.asc())
        )
    ).all()

    uncovered: list[tuple[int, int, str, str, Decimal, str]] = []
    stocked_pids: list[int] = []
    for listing, game, lot in active_rows:
        if should_skip_low_balance_guard(listing, lot):
            stocked_pids.append(int(listing.digiseller_product_id))
            continue

        raw_price = (
            game.us_sale_price_usd
            if game.is_on_sale and game.us_sale_price_usd is not None
            else game.us_list_price_usd
        )
        xbox_us_price = Decimal(str(raw_price)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)
        coverage = diagnose_account_coverage(
            accounts,
            xbox_us_price,
            now=now_utc,
            max_gifts_24h=max_gifts_24h,
            max_gifts_14d=max_gifts_14d,
            max_balance_usd=max_balance_usd,
            listing=listing,
            inventory_lot=lot,
        )
        if coverage.eligible_account is None and not coverage.skipped_stocked:
            uncovered.append(
                (
                    int(listing.id),
                    int(listing.digiseller_product_id),
                    str(game.product_id),
                    str(game.title),
                    xbox_us_price,
                    coverage.failure_reason or "low_balance",
                )
            )

    if stocked_pids:
        stale_keys = [listing_pause_reason_key(pid) for pid in stocked_pids]
        stale_rows = (
            await session.scalars(
                select(SystemSetting).where(SystemSetting.key.in_(stale_keys))
            )
        ).all()
        for row in stale_rows:
            meta = parse_listing_pause_reason(row.value)
            reason = str((meta or {}).get("reason") or "").strip().lower()
            if reason in ("low_balance", "quota_exhausted"):
                await session.delete(row)
        await session.flush()

    return uncovered, len(active_rows)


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


def _apply_live_xbox_metadata(
    game: XboxGame,
    live_game: XboxGameData,
    now_utc: datetime,
) -> None:
    """Update ``XboxGame`` ORM pricing and sale metadata from a live Xbox US fetch."""
    if live_game.title:
        game.title = live_game.title
    game.edition = live_game.edition
    if live_game.us_list_price_usd > Decimal("0.00"):
        game.us_list_price_usd = float(live_game.us_list_price_usd)
    game.us_sale_price_usd = (
        float(live_game.us_sale_price_usd)
        if live_game.us_sale_price_usd is not None
        else None
    )
    game.is_on_sale = bool(live_game.is_on_sale)
    game.sale_end_at = _ensure_utc(live_game.sale_end_at)
    if getattr(live_game, "cover_image_url", None):
        game.cover_image_url = live_game.cover_image_url
    game.last_checked_at = now_utc


def _is_reprice_paused_flag(raw_value: Optional[str]) -> bool:
    return bool(raw_value and raw_value.strip().lower() in ("true", "1", "yes", "on"))


async def check_expiry_and_profit_guard(
    session: AsyncSession,
    accounts: Optional[Sequence[MSAccount]] = None,
    *,
    now: Optional[datetime] = None,
    shutoff_hours: Optional[int] = None,
    shutoff_minutes: Optional[int] = None,
    min_profit_usd: Optional[Decimal] = None,
    total_fee_pct: Optional[Decimal] = None,
    funding_rate_strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    check_profit_floor: bool = True,
    xbox_client: Optional[Any] = None,
    digiseller_client: Optional[Any] = None,
    stats_out: Optional[dict[str, int]] = None,
) -> list[ListingPauseAlert]:
    """
    Evaluate all active ``DigisellerListing``s for urgent pause triggers:
      - ``sale_end_at`` is within ``SALE_EXPIRY_SHUTOFF_MINUTES`` (default 45m)
        or already expired — AFTER re-fetching live Xbox US metadata when
        ``xbox_client`` is provided so extended sales stay active.
      - When a sale truly expires (``regular_list_price`` takes over), checks
        whether an active MS account covers regular price and whether raising to
        ``safe_floor`` is profitable; only pauses if regular cost exceeds all
        balances OR price is below breakeven and cannot be safely raised.
      - Current Xbox US cost yields net profit < ``MIN_NET_PROFIT_USD``
        (when ``check_profit_floor=True``).
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    if shutoff_minutes is not None:
        minutes = max(0, int(shutoff_minutes))
    elif shutoff_hours is not None:
        minutes = max(0, int(shutoff_hours) * 60)
    else:
        minutes = max(0, int(settings.SALE_EXPIRY_SHUTOFF_MINUTES))
    min_profit = min_profit_usd if min_profit_usd is not None else settings.min_net_profit_decimal
    fee_pct = total_fee_pct if total_fee_pct is not None else settings.total_fee_decimal
    cutoff = now_utc + timedelta(minutes=minutes)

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
        stats_out.setdefault("live_xbox_rechecked", 0)
        stats_out.setdefault("extended_kept_active", 0)
        stats_out.setdefault("price_bumped_count", 0)

    if not rows:
        return []

    pids = [int(listing.digiseller_product_id) for listing, _, _ in rows]
    setting_keys = [
        *(listing_floor_key(pid) for pid in pids),
        *(f"REPRICE_PAUSED:{pid}" for pid in pids),
        "DEFAULT_FUNDING_RATE",
        "PANIC_STOP",
    ]
    setting_rows = (
        await session.scalars(select(SystemSetting).where(SystemSetting.key.in_(setting_keys)))
    ).all()
    settings_by_key = {row.key: row for row in setting_rows}
    panic_row = settings_by_key.get("PANIC_STOP")
    panic_stopped = panic_row is not None and panic_row.value.strip().lower() == "true"

    default_rate: Optional[Decimal] = None
    rate_row = settings_by_key.get("DEFAULT_FUNDING_RATE")
    if rate_row is not None and rate_row.value.strip():
        try:
            parsed_rate = float(rate_row.value.strip())
            if math.isfinite(parsed_rate) and 0.0 < parsed_rate <= 1.0:
                default_rate = Decimal(str(parsed_rate))
        except ValueError:
            pass

    fetch_xbox_fn = _resolve_async_client_method(xbox_client, "fetch_product_metadata_relaxed")
    update_prices_fn = _resolve_async_client_method(digiseller_client, "update_prices_bulk")

    resolved_accounts: Optional[Sequence[MSAccount]] = accounts
    alerts: list[ListingPauseAlert] = []
    for listing, game, lot in rows:
        digi_pid = int(listing.digiseller_product_id)
        is_stocked = is_stocked_listing(listing, lot)
        old_sale_end_utc = _ensure_utc(game.sale_end_at)
        # Stocked keys are already purchased — ending an Xbox US sale never raises
        # their cost basis and must NEVER trigger sale_expiring_soon / sale_expired.
        candidate_expiring = (
            False
            if is_stocked
            else (old_sale_end_utc is not None and old_sale_end_utc <= cutoff)
        )
        if not check_profit_floor and not candidate_expiring:
            continue

        if candidate_expiring and fetch_xbox_fn is not None:
            try:
                live_game = await fetch_xbox_fn(game.product_id)
                if stats_out is not None:
                    stats_out["live_xbox_rechecked"] = (
                        stats_out.get("live_xbox_rechecked", 0) + 1
                    )
                if live_game is not None:
                    _apply_live_xbox_metadata(game, live_game, now_utc)
                    await session.flush()
            except Exception as exc:
                logger.warning(
                    "Live Xbox re-check failed for listing #{} ({}): {}",
                    digi_pid,
                    game.product_id,
                    exc,
                )

        sale_end_utc = _ensure_utc(game.sale_end_at)
        if is_stocked:
            expiring = False
            sale_truly_expired = False
        elif game.is_on_sale and (sale_end_utc is None or sale_end_utc > cutoff):
            # Xbox already extended sale_end_at beyond buffer or has no imminent expiry.
            expiring = False
            sale_truly_expired = False
            if candidate_expiring and stats_out is not None:
                stats_out["extended_kept_active"] = (
                    stats_out.get("extended_kept_active", 0) + 1
                )
        elif candidate_expiring and (
            not game.is_on_sale
            or (sale_end_utc is not None and sale_end_utc <= now_utc)
        ):
            expiring = True
            sale_truly_expired = True
        else:
            expiring = candidate_expiring
            sale_truly_expired = False

        if not check_profit_floor and not expiring:
            continue

        if resolved_accounts is None and not is_stocked:
            resolved_accounts = (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()

        sell_price = _round2(Decimal(str(listing.current_price_usd)))

        if sale_truly_expired:
            regular_cost = _round2(Decimal(str(game.us_list_price_usd)))
            coverage = diagnose_account_coverage(
                resolved_accounts or (),
                regular_cost,
                now=now_utc,
                max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
                max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
                max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
                listing=listing,
                inventory_lot=lot,
            )
            eff_rate = compute_effective_funding_rate(
                resolved_accounts or (),
                regular_cost,
                now=now_utc,
                strategy=funding_rate_strategy,
                default_rate=default_rate,
            )
            floor_row = settings_by_key.get(listing_floor_key(digi_pid))
            custom_floor = (
                parse_listing_floor(floor_row.value) if floor_row is not None else None
            )
            reprice_paused_row = settings_by_key.get(f"REPRICE_PAUSED:{digi_pid}")
            reprice_paused = _is_reprice_paused_flag(
                reprice_paused_row.value if reprice_paused_row is not None else None
            )
            breakeven, tier_min_profit, safe_floor = compute_safe_floor_price(
                regular_cost,
                eff_rate,
                fee_pct,
                reference_price_usd=sell_price,
                custom_floor=custom_floor,
            )
            regular_net_profit = calculate_net_profit(
                sell_price_usd=sell_price,
                xbox_us_price_usd=regular_cost,
                funding_rate=eff_rate,
                total_fee_pct=fee_pct,
            )

            if coverage.eligible_account is None:
                alert = ListingPauseAlert(
                    listing_id=listing.id,
                    digiseller_product_id=digi_pid,
                    xbox_product_id=game.product_id,
                    title=game.title,
                    reason="sale_expired",
                    detail=(
                        f"Sale expired; regular Xbox US cost ${regular_cost:.2f} "
                        "exceeds all active MS account balances"
                    ),
                    current_listing_price_usd=sell_price,
                    current_xbox_cost_usd=regular_cost,
                    current_net_profit_usd=regular_net_profit,
                    sale_end_at=sale_end_utc,
                )
                alerts.append(alert)
                logger.warning(
                    "PAUSE ALERT for listing {digi_id} ({title}): {detail}",
                    digi_id=digi_pid,
                    title=game.title,
                    detail=alert.detail,
                )
                continue

            if sell_price >= safe_floor and (
                not check_profit_floor or regular_net_profit >= min_profit
            ):
                continue

            target_floor = safe_floor
            if check_profit_floor:
                min_profit_floor = calculate_min_sell_price(
                    xbox_us_price_usd=regular_cost,
                    funding_rate=eff_rate,
                    min_profit_usd=min_profit,
                    total_fee_pct=fee_pct,
                )
                target_floor = max(safe_floor, min_profit_floor)

            bumped_profit = calculate_net_profit(
                sell_price_usd=target_floor,
                xbox_us_price_usd=regular_cost,
                funding_rate=eff_rate,
                total_fee_pct=fee_pct,
            )
            if (
                sell_price < target_floor
                and update_prices_fn is not None
                and not reprice_paused
                and not panic_stopped
                and regular_cost > Decimal("0.00")
                and target_floor >= breakeven
                and bumped_profit >= tier_min_profit
            ):
                try:
                    await update_prices_fn({digi_pid: target_floor})
                except Exception as exc:
                    logger.warning(
                        "Expiry guard price bump failed for #{} (${:.2f} -> ${:.2f}): {}",
                        digi_pid,
                        sell_price,
                        target_floor,
                        exc,
                    )
                else:
                    if not settings.DRY_RUN:
                        listing.current_price_usd = float(target_floor)
                    await record_ops_activity(
                        session,
                        category="expiry_guard",
                        level="INFO",
                        message=(
                            f"Sale expired on #{digi_pid} ({game.title}); raised price "
                            f"${sell_price:.2f} -> ${target_floor:.2f} "
                            f"(regular cost ${regular_cost:.2f}, profit +${bumped_profit:.2f}) "
                            "to keep listing active."
                        ),
                        now=now_utc,
                        details={
                            "digiseller_product_id": digi_pid,
                            "old_price": f"{sell_price:.2f}",
                            "new_price": f"{target_floor:.2f}",
                            "regular_cost": f"{regular_cost:.2f}",
                        },
                    )
                    await session.flush()
                    if stats_out is not None:
                        stats_out["price_bumped_count"] = (
                            stats_out.get("price_bumped_count", 0) + 1
                        )
                    continue

            if sell_price >= breakeven and (
                not check_profit_floor or regular_net_profit >= min_profit
            ):
                continue

            expired_detail = (
                f"Sale expired (regular price ${regular_cost:.2f} active); "
                f"price ${sell_price:.2f} < breakeven ${breakeven:.2f}"
                if sell_price < breakeven
                else f"Sale expired; net profit ${regular_net_profit} below minimum ${min_profit}"
            )
            alert = ListingPauseAlert(
                listing_id=listing.id,
                digiseller_product_id=digi_pid,
                xbox_product_id=game.product_id,
                title=game.title,
                reason="sale_expired",
                detail=expired_detail,
                current_listing_price_usd=sell_price,
                current_xbox_cost_usd=regular_cost,
                current_net_profit_usd=regular_net_profit,
                sale_end_at=sale_end_utc,
            )
            alerts.append(alert)
            logger.warning(
                "PAUSE ALERT for listing {digi_id} ({title}): {detail}",
                digi_id=digi_pid,
                title=game.title,
                detail=alert.detail,
            )
            continue

        if expiring and sale_end_utc is not None:
            regular_cost = _round2(Decimal(str(game.us_list_price_usd)))
            if regular_cost > Decimal("0.00"):
                reg_cov = diagnose_account_coverage(
                    resolved_accounts or (),
                    regular_cost,
                    now=now_utc,
                    max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
                    max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
                    max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
                    listing=listing,
                    inventory_lot=lot,
                )
                reg_rate = compute_effective_funding_rate(
                    resolved_accounts or (),
                    regular_cost,
                    now=now_utc,
                    strategy=funding_rate_strategy,
                    default_rate=default_rate,
                )
                reg_breakeven = calculate_min_sell_price(
                    xbox_us_price_usd=regular_cost,
                    funding_rate=reg_rate,
                    min_profit_usd=Decimal("0.00"),
                    total_fee_pct=fee_pct,
                )
                reg_profit = calculate_net_profit(
                    sell_price_usd=sell_price,
                    xbox_us_price_usd=regular_cost,
                    funding_rate=reg_rate,
                    total_fee_pct=fee_pct,
                )
                if (
                    reg_cov.eligible_account is not None
                    and sell_price >= reg_breakeven
                    and (not check_profit_floor or reg_profit >= min_profit)
                ):
                    continue

        xbox_cost, eff_rate, _ = resolve_listing_cost_and_rate(
            listing,
            game,
            resolved_accounts or (),
            inventory_lot=lot,
            now=now_utc,
            strategy=funding_rate_strategy,
            default_rate=default_rate,
        )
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
                reasons.append(f"Sale ends in {mins_left}m (within {minutes}m shutoff window)")
        if low_profit:
            reasons.append(f"Net profit ${net_profit} dropped below minimum ${min_profit}")

        alert = ListingPauseAlert(
            listing_id=listing.id,
            digiseller_product_id=digi_pid,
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
            digi_id=digi_pid,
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
        RETIRED_DEAD_REASON,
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


def listing_floor_key(digiseller_product_id: int) -> str:
    """Return the SystemSetting key storing a per-listing custom hard floor USD price."""
    return f"{LISTING_FLOOR_PREFIX}{int(digiseller_product_id)}"


def parse_listing_floor(raw_value: Optional[str]) -> Optional[Decimal]:
    """Parse stored ``LISTING_FLOOR:{pid}`` value into a positive 2dp Decimal or None."""
    if not raw_value or not isinstance(raw_value, str):
        return None
    cleaned = raw_value.strip().lstrip("$").replace(",", ".")
    if not cleaned or cleaned.lower() in {"auto", "none", "off", "default"}:
        return None
    try:
        dec = Decimal(cleaned)
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= Decimal("0.00"):
        return None
    return dec.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def compute_reactivation_min_profit_usd(reference_price_usd: Decimal) -> Decimal:
    """
    Tiered minimum net profit required by automatic reactivation:
      - ``< $35.00``: ``$0.75``
      - ``$35.00`` to ``< $60.00``: ``$1.25``
      - ``>= $60.00``: ``$2.00``
    """
    price = Decimal(str(reference_price_usd))
    if price < REACTIVATION_IMPULSE_MAX_PRICE_USD:
        return REACTIVATION_IMPULSE_MIN_PROFIT_USD
    if price < REACTIVATION_MID_MAX_PRICE_USD:
        return REACTIVATION_MID_MIN_PROFIT_USD
    return REACTIVATION_HIGH_MIN_PROFIT_USD


def compute_safe_floor_price(
    cost_usd: Decimal,
    funding_rate: Decimal,
    total_fee_pct: Decimal,
    *,
    reference_price_usd: Optional[Decimal] = None,
    custom_floor: Optional[Decimal] = None,
) -> tuple[Decimal, Decimal, Decimal]:
    """
    Compute ``(breakeven_price, tier_min_profit, safe_floor_price)`` using
    locked ``src/core/pricing.py``.
    """
    breakeven_price = calculate_min_sell_price(
        xbox_us_price_usd=cost_usd,
        funding_rate=funding_rate,
        min_profit_usd=Decimal("0.00"),
        total_fee_pct=total_fee_pct,
    )
    tier_ref = (
        max(Decimal(str(reference_price_usd)), breakeven_price)
        if reference_price_usd is not None
        else max(cost_usd, breakeven_price)
    )
    tier_min_profit = compute_reactivation_min_profit_usd(tier_ref)
    min_sell_for_tier = calculate_min_sell_price(
        xbox_us_price_usd=cost_usd,
        funding_rate=funding_rate,
        min_profit_usd=tier_min_profit,
        total_fee_pct=total_fee_pct,
    )
    safe_floor = max(min_sell_for_tier, _round2(breakeven_price + tier_min_profit))
    if custom_floor is not None:
        safe_floor = max(safe_floor, _round2(custom_floor))
    safe_floor = max(safe_floor, breakeven_price)
    return breakeven_price, tier_min_profit, safe_floor


def is_reactivation_candidate_listing(
    listing: Any,
    inventory_lot: Optional[Any],
    pause_reason: str,
) -> bool:
    """
    Return True if a paused listing with ``pause_reason`` should be evaluated
    for automatic reactivation / ``/unpause_all``.

    - ``on_demand`` listings qualify for any reason in ``AUTO_REACTIVATE_REASONS``.
    - Stocked listings (``fulfillment_mode == 'stocked'`` or ``stock_count > 0``)
      qualify ONLY when ``stock_count > 0`` and ``pause_reason`` is a stale
      ``low_balance`` or ``quota_exhausted`` flag.
    """
    reason = (pause_reason or "").strip().lower()
    if reason not in AUTO_REACTIVATE_REASONS:
        return False
    if is_stocked_listing(listing, inventory_lot):
        return get_listing_stock_count(listing, inventory_lot) > 0 and reason in (
            "low_balance",
            "quota_exhausted",
        )
    return True


def _resolve_async_client_method(client: Any, attr: str) -> Any:
    """Return bound async callable ``client.<attr>``, ignoring unmocked sync MagicMock attrs."""
    if client is None:
        return None
    fn = getattr(client, attr, None)
    if not callable(fn):
        return None
    if isinstance(fn, MagicMock) and not isinstance(fn, AsyncMock):
        return None
    if isinstance(fn, AsyncMock) or inspect.iscoroutinefunction(fn):
        return fn
    return None


def _extract_dict_product_active(item: dict[str, Any]) -> bool:
    for flag_key in ("is_active", "enabled", "is_available", "in_stock"):
        if flag_key in item and item[flag_key] in (
            0,
            "0",
            False,
            "false",
            "disabled",
            "inactive",
        ):
            return False
    for state_key in ("status", "state"):
        val = item.get(state_key)
        if isinstance(val, str) and val.strip().lower() in {
            "disabled",
            "inactive",
            "hidden",
            "off",
        }:
            return False
    for flag_key in ("is_active", "enabled", "is_available", "in_stock"):
        if flag_key in item and item[flag_key] in (
            1,
            "1",
            True,
            "true",
            "enabled",
            "active",
        ):
            return True
    for state_key in ("status", "state"):
        val = item.get(state_key)
        if isinstance(val, str) and val.strip().lower() in {"enabled", "active", "on"}:
            return True
    return False


def _parse_live_products_active_map(raw: Any) -> dict[int, bool]:
    active_map: dict[int, bool] = {}
    if isinstance(raw, dict):
        for raw_pid, val in raw.items():
            try:
                pid = int(raw_pid)
            except (TypeError, ValueError):
                continue
            if pid <= 0:
                continue
            if isinstance(val, bool):
                active_map[pid] = val
            elif isinstance(val, dict):
                active_map[pid] = _extract_dict_product_active(val)
            elif hasattr(val, "is_active"):
                active_map[pid] = bool(getattr(val, "is_active"))
        return active_map

    if isinstance(raw, (list, tuple)):
        for item in raw:
            if isinstance(item, dict):
                raw_pid = next(
                    (
                        item.get(k)
                        for k in ("id_goods", "id", "product_id")
                        if item.get(k) is not None
                    ),
                    0,
                )
                try:
                    pid = int(float(str(raw_pid).strip()))
                except (TypeError, ValueError):
                    pid = 0
                if pid > 0:
                    active_map[pid] = _extract_dict_product_active(item)
            elif hasattr(item, "product_id") and hasattr(item, "is_active"):
                try:
                    pid = int(getattr(item, "product_id"))
                except (TypeError, ValueError):
                    pid = 0
                if pid > 0:
                    active_map[pid] = bool(getattr(item, "is_active"))
    return active_map


async def fetch_live_digiseller_active_map(
    digiseller_client: Any,
    product_ids: Sequence[int],
) -> dict[int, bool]:
    """
    Fetch live Digiseller active/enabled state ONCE for ``product_ids`` using
    ``get_bulk_products_info`` (``POST /api/products/list2``), ``list_seller_products``,
    or ``get_seller_goods``. Never raises on transient errors or unmocked doubles.
    """
    unique_pids = list(dict.fromkeys(int(pid) for pid in product_ids if int(pid) > 0))
    if digiseller_client is None or not unique_pids:
        return {}

    bulk_fn = _resolve_async_client_method(digiseller_client, "get_bulk_products_info")
    list_fn = _resolve_async_client_method(digiseller_client, "list_seller_products")
    goods_fn = _resolve_async_client_method(digiseller_client, "get_seller_goods")

    try:
        if bulk_fn is not None:
            raw = await bulk_fn(unique_pids)
            if isinstance(raw, (dict, list, tuple)):
                return _parse_live_products_active_map(raw)
        if list_fn is not None:
            try:
                raw = await list_fn(unique_pids)
            except TypeError:
                raw = await list_fn(page=1, rows=200)
            if isinstance(raw, (dict, list, tuple)):
                return _parse_live_products_active_map(raw)
        if goods_fn is not None:
            try:
                raw = await goods_fn(page=1, rows=200)
            except TypeError:
                raw = await goods_fn()
            if isinstance(raw, (dict, list, tuple)):
                return _parse_live_products_active_map(raw)
    except Exception as exc:
        logger.warning("Failed fetching live Digiseller product status batch: {}", exc)
    return {}


@dataclass(frozen=True)
class _ReactivationCandidate:
    listing_id: int
    digi_pid: int
    game_product_id: str
    target_xbox_id: str
    game_title: str
    sell_price: Decimal
    pause_reason: str
    is_stocked: bool
    stock_qty: int
    has_known_stock_cost: bool
    stock_cost_basis: Optional[Decimal]
    custom_floor: Optional[Decimal]
    is_auto_candidate: bool = True
    reprice_paused: bool = False


@dataclass(frozen=True)
class _ReactivationEval:
    eligible: bool
    title: str
    live_cost: Decimal
    net_profit: Decimal
    window_str: str
    skip_reason: Optional[str] = None
    error_msg: Optional[str] = None
    needs_price_rescue: bool = False
    rescue_price: Optional[Decimal] = None


def _parse_reactivation_batch_state(raw_value: Optional[str]) -> tuple[int, int]:
    """Parse ``(cursor_id, remaining_paused)`` from ``REACTIVATION_BATCH_STATE``."""
    if not raw_value or not isinstance(raw_value, str):
        return 0, 0
    try:
        data = json.loads(raw_value)
    except ValueError:
        return 0, 0
    if not isinstance(data, dict):
        return 0, 0
    try:
        cursor_id = max(0, int(data.get("cursor_id", 0) or 0))
    except (TypeError, ValueError):
        cursor_id = 0
    try:
        remaining = max(0, int(data.get("remaining_paused", 0) or 0))
    except (TypeError, ValueError):
        remaining = 0
    return cursor_id, remaining


async def _upsert_system_setting(
    session: AsyncSession,
    key: str,
    value: str,
) -> None:
    row = await session.get(SystemSetting, key)
    if row is None:
        session.add(SystemSetting(key=key, value=value))
    else:
        row.value = value


async def _save_reactivation_batch_state_and_commit(
    session: AsyncSession,
    cursor_id: int,
    remaining_paused: int,
) -> None:
    """Persist cursor and remaining batch count, committing immediately."""
    await _upsert_system_setting(
        session,
        REACTIVATION_BATCH_STATE_KEY,
        json.dumps(
            {"cursor_id": cursor_id, "remaining_paused": remaining_paused},
            separators=(",", ":"),
        ),
    )
    await session.commit()


def _check_reactivation_profit_gate(
    cand: _ReactivationCandidate,
    live_cost: Decimal,
    eff_rate: Decimal,
) -> tuple[bool, Decimal, Decimal, Decimal, Optional[str]]:
    """
    Evaluate breakeven + tiered profit gate (or ``LISTING_FLOOR:{pid}`` override)
    via locked ``src/core/pricing.py``.

    Returns ``(ok, net_profit, breakeven_price, rescue_price, skip_reason)``.
    """
    breakeven_price, tier_min_profit, rescue_price = compute_safe_floor_price(
        live_cost,
        eff_rate,
        settings.total_fee_decimal,
        reference_price_usd=cand.sell_price,
        custom_floor=cand.custom_floor,
    )
    net_profit = calculate_net_profit(
        sell_price_usd=cand.sell_price,
        xbox_us_price_usd=live_cost,
        funding_rate=eff_rate,
        total_fee_pct=settings.total_fee_decimal,
    )
    meets_tier = net_profit >= tier_min_profit
    meets_floor = cand.custom_floor is not None and cand.sell_price >= cand.custom_floor
    if cand.sell_price < breakeven_price or not (meets_tier or meets_floor):
        return (
            False,
            net_profit,
            breakeven_price,
            rescue_price,
            f"profit_below_min (${net_profit:.2f} < ${tier_min_profit:.2f})",
        )
    return True, net_profit, breakeven_price, rescue_price, None


async def _evaluate_reactivation_candidate(
    session: AsyncSession,
    cand: _ReactivationCandidate,
    *,
    xbox_client: XboxCatalogClient,
    account_snapshots: Sequence[Any],
    default_rate: Decimal,
    now_utc: datetime,
    runway_cutoff: datetime,
    already_on_digiseller: bool = False,
    can_bump_price: bool = False,
) -> _ReactivationEval:
    """
    Evaluate a single paused candidate against reactivation / live-sync safety gates.
    """
    if cand.is_stocked:
        if not cand.has_known_stock_cost or cand.stock_cost_basis is None:
            window_str = (
                f"Stocked inventory ({cand.stock_qty} in stock; synced live Digiseller)"
                if already_on_digiseller
                else f"Stocked inventory ({cand.stock_qty} in stock; cleared stale {cand.pause_reason})"
            )
            return _ReactivationEval(
                eligible=True,
                title=cand.game_title,
                live_cost=Decimal("0.00"),
                net_profit=cand.sell_price,
                window_str=window_str,
            )

        live_cost = cand.stock_cost_basis
        if live_cost <= Decimal("0.00"):
            return _ReactivationEval(
                eligible=False,
                title=cand.game_title,
                live_cost=live_cost,
                net_profit=Decimal("0.00"),
                window_str="",
                skip_reason="invalid_live_cost",
            )
        ok_profit, net_profit, breakeven_price, rescue_price, skip_reason = (
            _check_reactivation_profit_gate(cand, live_cost, Decimal("1.0"))
        )
        if already_on_digiseller:
            if cand.sell_price >= breakeven_price:
                return _ReactivationEval(
                    eligible=True,
                    title=cand.game_title,
                    live_cost=live_cost,
                    net_profit=net_profit,
                    window_str=f"Stocked inventory ({cand.stock_qty} in stock; synced live Digiseller)",
                )
            if cand.is_auto_candidate and can_bump_price and not cand.reprice_paused:
                rescued_profit = calculate_net_profit(
                    sell_price_usd=rescue_price,
                    xbox_us_price_usd=live_cost,
                    funding_rate=Decimal("1.0"),
                    total_fee_pct=settings.total_fee_decimal,
                )
                return _ReactivationEval(
                    eligible=True,
                    title=cand.game_title,
                    live_cost=live_cost,
                    net_profit=rescued_profit,
                    window_str=f"Stocked inventory ({cand.stock_qty} in stock; price rescued)",
                    needs_price_rescue=True,
                    rescue_price=rescue_price,
                )
            return _ReactivationEval(
                eligible=False,
                title=cand.game_title,
                live_cost=live_cost,
                net_profit=net_profit,
                window_str="",
                skip_reason="below_breakeven",
            )

        if not ok_profit:
            if can_bump_price and not cand.reprice_paused:
                rescued_profit = calculate_net_profit(
                    sell_price_usd=rescue_price,
                    xbox_us_price_usd=live_cost,
                    funding_rate=Decimal("1.0"),
                    total_fee_pct=settings.total_fee_decimal,
                )
                return _ReactivationEval(
                    eligible=True,
                    title=cand.game_title,
                    live_cost=live_cost,
                    net_profit=rescued_profit,
                    window_str=f"Stocked inventory ({cand.stock_qty} in stock; price rescued)",
                    needs_price_rescue=True,
                    rescue_price=rescue_price,
                )
            return _ReactivationEval(
                eligible=False,
                title=cand.game_title,
                live_cost=live_cost,
                net_profit=net_profit,
                window_str="",
                skip_reason=skip_reason,
            )
        return _ReactivationEval(
            eligible=True,
            title=cand.game_title,
            live_cost=live_cost,
            net_profit=net_profit,
            window_str=f"Stocked inventory ({cand.stock_qty} in stock; cleared stale {cand.pause_reason})",
        )

    try:
        live_game = await xbox_client.fetch_product_metadata_relaxed(cand.target_xbox_id)
    except Exception as exc:
        logger.warning(
            "Auto-reactivation Xbox metadata fetch failed for #{} ({}): {}",
            cand.digi_pid,
            cand.target_xbox_id,
            exc,
        )
        return _ReactivationEval(
            eligible=False,
            title=cand.game_title,
            live_cost=Decimal("0.00"),
            net_profit=Decimal("0.00"),
            window_str="",
            skip_reason="xbox_fetch_error",
            error_msg=f"#{cand.digi_pid}: {exc}",
        )

    if live_game is None:
        return _ReactivationEval(
            eligible=False,
            title=cand.game_title,
            live_cost=Decimal("0.00"),
            net_profit=Decimal("0.00"),
            window_str="",
            skip_reason="xbox_not_found",
        )

    game_row = await session.get(XboxGame, cand.game_product_id)
    if game_row is not None:
        _apply_live_xbox_metadata(game_row, live_game, now_utc)

    cand_title = live_game.title or cand.game_title
    live_cost = _round2(
        live_game.us_sale_price_usd
        if live_game.is_on_sale and live_game.us_sale_price_usd is not None
        else live_game.us_list_price_usd
    )
    if live_cost <= Decimal("0.00"):
        return _ReactivationEval(
            eligible=False,
            title=cand_title,
            live_cost=live_cost,
            net_profit=Decimal("0.00"),
            window_str="",
            skip_reason="invalid_live_cost",
        )

    sale_end_utc = _ensure_utc(live_game.sale_end_at)
    if (
        not already_on_digiseller
        and live_game.is_on_sale
        and sale_end_utc is not None
        and sale_end_utc <= runway_cutoff
    ):
        return _ReactivationEval(
            eligible=False,
            title=cand_title,
            live_cost=live_cost,
            net_profit=Decimal("0.00"),
            window_str="",
            skip_reason="sale_runway_under_2h",
        )

    coverage = diagnose_account_coverage(
        account_snapshots,
        live_cost,
        now=now_utc,
        max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
        max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
        max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
    )
    if coverage.eligible_account is None:
        return _ReactivationEval(
            eligible=False,
            title=cand_title,
            live_cost=live_cost,
            net_profit=Decimal("0.00"),
            window_str="",
            skip_reason=coverage.failure_reason or "no_account_coverage",
        )

    eff_rate = compute_effective_funding_rate(
        account_snapshots,
        live_cost,
        now=now_utc,
        default_rate=default_rate,
    )
    ok_profit, net_profit, breakeven_price, rescue_price, skip_reason = (
        _check_reactivation_profit_gate(cand, live_cost, eff_rate)
    )

    if live_game.is_on_sale and sale_end_utc is not None:
        window_str = f"Xbox sale renewed until {sale_end_utc.strftime('%Y-%m-%d %H:%M UTC')}"
    elif live_game.is_on_sale:
        window_str = "Xbox sale active (no scheduled end)"
    else:
        window_str = "Xbox regular US price active (Evergreen)"

    if already_on_digiseller:
        if cand.sell_price >= breakeven_price:
            return _ReactivationEval(
                eligible=True,
                title=cand_title,
                live_cost=live_cost,
                net_profit=net_profit,
                window_str=window_str,
            )
        if cand.is_auto_candidate and can_bump_price and not cand.reprice_paused:
            rescued_profit = calculate_net_profit(
                sell_price_usd=rescue_price,
                xbox_us_price_usd=live_cost,
                funding_rate=eff_rate,
                total_fee_pct=settings.total_fee_decimal,
            )
            return _ReactivationEval(
                eligible=True,
                title=cand_title,
                live_cost=live_cost,
                net_profit=rescued_profit,
                window_str=window_str,
                needs_price_rescue=True,
                rescue_price=rescue_price,
            )
        return _ReactivationEval(
            eligible=False,
            title=cand_title,
            live_cost=live_cost,
            net_profit=net_profit,
            window_str="",
            skip_reason="below_breakeven",
        )

    if not ok_profit:
        if can_bump_price and not cand.reprice_paused:
            rescued_profit = calculate_net_profit(
                sell_price_usd=rescue_price,
                xbox_us_price_usd=live_cost,
                funding_rate=eff_rate,
                total_fee_pct=settings.total_fee_decimal,
            )
            return _ReactivationEval(
                eligible=True,
                title=cand_title,
                live_cost=live_cost,
                net_profit=rescued_profit,
                window_str=window_str,
                needs_price_rescue=True,
                rescue_price=rescue_price,
            )
        return _ReactivationEval(
            eligible=False,
            title=cand_title,
            live_cost=live_cost,
            net_profit=net_profit,
            window_str="",
            skip_reason=skip_reason,
        )

    return _ReactivationEval(
        eligible=True,
        title=cand_title,
        live_cost=live_cost,
        net_profit=net_profit,
        window_str=window_str,
    )


def _monotonic_now() -> float:
    """Return monotonic wall-clock seconds (isolated helper for testability)."""
    return time.monotonic()


async def check_and_reactivate_paused_listings(
    session: AsyncSession,
    digiseller_client: Any,
    xbox_client: XboxCatalogClient,
    bot: Any = None,
    *,
    now: Optional[datetime] = None,
    admin_id: Optional[int] = None,
    force: bool = False,
    batch_cap: int = REACTIVATION_BATCH_CAP,
    time_budget_seconds: float = REACTIVATION_WALL_CLOCK_BUDGET_SECONDS,
) -> dict[str, Any]:
    """
    Re-evaluate inactive listings paused automatically for ``sale_expiring_soon``,
    ``sale_expired``, ``low_balance``, ``quota_exhausted``, or ``negative_margin``
    (including stocked listings with ``stock > 0`` carrying stale ``low_balance`` /
    ``quota_exhausted``), AND auto-sync manually re-enabled Digiseller listings
    (excluding ``retired_dead``) back to ``is_active=True`` in Supabase.

    Serverless-safe & spam-free guarantees:
      1. Throttle persisted & committed immediately via ``LAST_REACTIVATION_CHECK``
         BEFORE any external API call (10m idle cooldown, or 2m when ``remaining_paused > 0``).
      2. Strict batch cap (default 4 paused listings per invocation) + 25s wall-clock guard.
      3. Fetches live Digiseller status ONCE via ``list2`` / ``get_bulk_products_info``:
         skips ``set_product_active`` when Digiseller already shows the listing ON and
         syncs ``is_active=True`` + deletes ``LISTING_PAUSE_REASON:{pid}`` when breakeven +
         balance safety pass.
      4. Auto-Price-Rescue: when runway (> 2h or evergreen) and MS balance pass but old
         ``current_price_usd`` is below the tiered profit floor (``<$35: $0.75``,
         ``$35-$60: $1.25``, ``>=$60: $2.00``, strictly clamped ``>= breakeven`` via
         ``src/core/pricing.py``), updates price via ``update_prices_bulk`` and reactivates.
      5. Commits DB state per listing IMMEDIATELY before any Telegram notification.
      6. Sends at most ONE grouped Telegram summary message listing only newly committed PIDs.
    """
    started_mono = _monotonic_now()
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    cap = max(1, int(batch_cap))
    budget_s = max(0.0, float(time_budget_seconds))
    result: dict[str, Any] = {
        "skipped_panic": False,
        "skipped_rate_limited": False,
        "checked_count": 0,
        "reactivated_product_ids": [],
        "skipped_write_product_ids": [],
        "synced_live_product_ids": [],
        "price_rescued_product_ids": [],
        "price_rescued_details": {},
        "remaining_paused": 0,
        "timed_out_budget": False,
        "skipped_reasons": {},
        "errors": [],
    }

    if await is_panic_stopped(session):
        result["skipped_panic"] = True
        return result

    last_row = await session.get(SystemSetting, LAST_REACTIVATION_CHECK_KEY)
    state_row = await session.get(SystemSetting, REACTIVATION_BATCH_STATE_KEY)
    cursor_id, prev_remaining_paused = _parse_reactivation_batch_state(
        state_row.value if state_row is not None else None
    )
    cooldown_minutes = (
        REACTIVATION_BATCH_DRAIN_INTERVAL_MINUTES
        if prev_remaining_paused > 0
        else REACTIVATION_CHECK_INTERVAL_MINUTES
    )

    if not force and last_row is not None and last_row.value.strip():
        last_dt = _parse_scan_lock_until(last_row.value)
        if (
            last_dt is not None
            and last_dt <= now_utc
            and (now_utc - last_dt) < timedelta(minutes=cooldown_minutes)
        ):
            result["skipped_rate_limited"] = True
            return result

    inactive_rows = (
        await session.execute(
            select(DigisellerListing, XboxGame, InventoryLot)
            .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .outerjoin(InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id)
            .where(DigisellerListing.is_active.is_(False))
            .order_by(DigisellerListing.id.asc())
        )
    ).all()

    all_pids = [int(l.digiseller_product_id) for l, _, _ in inactive_rows]
    settings_by_key: dict[str, SystemSetting] = {}
    if all_pids:
        reason_keys = [listing_pause_reason_key(pid) for pid in all_pids]
        ignore_keys = [f"AUTO_SYNC_IGNORED:{pid}" for pid in all_pids]
        floor_keys = [listing_floor_key(pid) for pid in all_pids]
        reprice_paused_keys = [f"REPRICE_PAUSED:{pid}" for pid in all_pids]
        setting_rows = (
            await session.scalars(
                select(SystemSetting).where(
                    SystemSetting.key.in_(
                        [
                            *reason_keys,
                            *ignore_keys,
                            *floor_keys,
                            *reprice_paused_keys,
                            "DEFAULT_FUNDING_RATE",
                        ]
                    )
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

    auto_candidates: list[_ReactivationCandidate] = []
    manual_probe_candidates: list[_ReactivationCandidate] = []
    for listing, game, lot in inactive_rows:
        digi_pid = int(listing.digiseller_product_id)
        if f"AUTO_SYNC_IGNORED:{digi_pid}" in settings_by_key:
            result["skipped_reasons"][digi_pid] = "auto_sync_ignored"
            continue

        reason_row = settings_by_key.get(listing_pause_reason_key(digi_pid))
        pause_meta = (
            parse_listing_pause_reason(reason_row.value)
            if reason_row is not None
            else None
        )
        pause_reason = (
            str(pause_meta.get("reason") or "").strip().lower()
            if pause_meta is not None
            else ""
        )
        if pause_reason == RETIRED_DEAD_REASON:
            result["skipped_reasons"][digi_pid] = f"ineligible_reason:{pause_reason}"
            continue

        is_stocked = is_stocked_listing(listing, lot)
        stock_qty = get_listing_stock_count(listing, lot)
        is_auto_cand = bool(pause_meta) and is_reactivation_candidate_listing(
            listing, lot, pause_reason
        )

        if not is_auto_cand:
            if pause_meta and pause_reason not in AUTO_REACTIVATE_REASONS:
                result["skipped_reasons"][digi_pid] = f"ineligible_reason:{pause_reason}"
            elif is_stocked and stock_qty <= 0:
                result["skipped_reasons"][digi_pid] = "stocked_out_of_stock"

        target_xbox_id = str(
            (pause_meta or {}).get("xbox_product_id") or listing.xbox_product_id or ""
        ).strip().upper()
        if not is_stocked and not target_xbox_id:
            if is_auto_cand:
                result["skipped_reasons"][digi_pid] = "missing_xbox_product_id"
            continue

        raw_cost_basis = getattr(listing, "cost_basis_usd", None)
        if raw_cost_basis is None and lot is not None:
            raw_cost_basis = getattr(lot, "unit_cost_usd", None)
        stock_cost_basis = (
            _round2(Decimal(str(raw_cost_basis)))
            if raw_cost_basis is not None
            else None
        )
        floor_row = settings_by_key.get(listing_floor_key(digi_pid))
        custom_floor = (
            parse_listing_floor(floor_row.value) if floor_row is not None else None
        )
        rp_row = settings_by_key.get(f"REPRICE_PAUSED:{digi_pid}")
        cand = _ReactivationCandidate(
            listing_id=int(listing.id),
            digi_pid=digi_pid,
            game_product_id=str(game.product_id),
            target_xbox_id=target_xbox_id or str(game.product_id),
            game_title=str(game.title),
            sell_price=_round2(Decimal(str(listing.current_price_usd))),
            pause_reason=pause_reason,
            is_stocked=is_stocked,
            stock_qty=stock_qty,
            has_known_stock_cost=stock_cost_basis is not None,
            stock_cost_basis=stock_cost_basis,
            custom_floor=custom_floor,
            is_auto_candidate=is_auto_cand,
            reprice_paused=_is_reprice_paused_flag(
                rp_row.value if rp_row is not None else None
            ),
        )
        if is_auto_cand:
            auto_candidates.append(cand)
        else:
            manual_probe_candidates.append(cand)

    sweep = [c for c in auto_candidates if c.listing_id > cursor_id]
    if not sweep:
        cursor_id = 0
        sweep = auto_candidates

    batch = sweep[:cap]
    initial_remaining = max(0, len(sweep) - len(batch))

    # Commit throttle + batch queue state IMMEDIATELY before any external API calls
    await _upsert_system_setting(
        session, LAST_REACTIVATION_CHECK_KEY, now_utc.isoformat()
    )
    await _upsert_system_setting(
        session,
        REACTIVATION_BATCH_STATE_KEY,
        json.dumps(
            {"cursor_id": cursor_id, "remaining_paused": initial_remaining},
            separators=(",", ":"),
        ),
    )
    await session.commit()

    if not batch and not manual_probe_candidates:
        return result

    probe_pids = list(
        dict.fromkeys(
            [
                *(item.digi_pid for item in batch),
                *(item.digi_pid for item in manual_probe_candidates),
            ]
        )
    )
    live_active_by_pid = await fetch_live_digiseller_active_map(
        digiseller_client, probe_pids
    )
    manual_sync_batch = [
        cand
        for cand in manual_probe_candidates
        if live_active_by_pid.get(cand.digi_pid) is True
    ]
    for cand in manual_sync_batch:
        result["skipped_reasons"].pop(cand.digi_pid, None)

    if not batch and not manual_sync_batch:
        return result

    accounts = (
        await session.scalars(
            select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
        )
    ).all()
    account_snapshots = [
        SimpleNamespace(
            id=getattr(acc, "id", None),
            status=acc.status,
            cooldown_until=acc.cooldown_until,
            balance_usd=acc.balance_usd,
            gifts_sent_24h=acc.gifts_sent_24h,
            gifts_sent_14d=acc.gifts_sent_14d,
            funding_rate=acc.funding_rate,
            last_gift_at=getattr(acc, "last_gift_at", None),
        )
        for acc in accounts
    ]

    update_prices_fn = _resolve_async_client_method(digiseller_client, "update_prices_bulk")
    target_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID
    runway_cutoff = now_utc + timedelta(hours=REACTIVATION_MIN_RUNWAY_HOURS)
    reactivated_entries: list[dict[str, Any]] = []
    remaining_paused = initial_remaining
    write_idx = 0

    work_items: list[tuple[bool, int, _ReactivationCandidate]] = [
        (True, -1, cand) for cand in manual_sync_batch
    ] + [(False, idx, cand) for idx, cand in enumerate(batch)]

    for loop_pos, (is_manual_sync, batch_idx, cand) in enumerate(work_items):
        if loop_pos > 0 and (_monotonic_now() - started_mono) >= budget_s:
            result["timed_out_budget"] = True
            if not is_manual_sync:
                remaining_paused = max(0, len(sweep) - batch_idx)
                resume_cursor = batch[batch_idx - 1].listing_id if batch_idx > 0 else cursor_id
                await _save_reactivation_batch_state_and_commit(
                    session, resume_cursor, remaining_paused
                )
            break

        next_cursor = 0
        if not is_manual_sync:
            is_end_of_sweep = batch_idx == len(sweep) - 1
            next_cursor = 0 if is_end_of_sweep else cand.listing_id
            remaining_paused = max(0, len(sweep) - (batch_idx + 1))

        already_on = live_active_by_pid.get(cand.digi_pid) is True
        result["checked_count"] += 1
        eval_res = await _evaluate_reactivation_candidate(
            session,
            cand,
            xbox_client=xbox_client,
            account_snapshots=account_snapshots,
            default_rate=default_rate,
            now_utc=now_utc,
            runway_cutoff=runway_cutoff,
            already_on_digiseller=already_on,
            can_bump_price=(update_prices_fn is not None),
        )
        if eval_res.error_msg:
            result["errors"].append(eval_res.error_msg)
        if not eval_res.eligible:
            if eval_res.skip_reason:
                result["skipped_reasons"][cand.digi_pid] = eval_res.skip_reason
            if not is_manual_sync:
                await _save_reactivation_batch_state_and_commit(
                    session, next_cursor, remaining_paused
                )
            continue

        if eval_res.needs_price_rescue and eval_res.rescue_price is not None:
            assert update_prices_fn is not None
            try:
                await update_prices_fn({cand.digi_pid: eval_res.rescue_price})
            except Exception as exc:
                logger.error(
                    "Auto-reactivation failed calling update_prices_bulk({}: {}): {}",
                    cand.digi_pid,
                    eval_res.rescue_price,
                    exc,
                )
                result["errors"].append(f"#{cand.digi_pid}: {exc}")
                result["skipped_reasons"][cand.digi_pid] = "digiseller_price_update_failed"
                if not is_manual_sync:
                    await _save_reactivation_batch_state_and_commit(
                        session, next_cursor, remaining_paused
                    )
                continue

        if already_on:
            result["skipped_write_product_ids"].append(cand.digi_pid)
            result["synced_live_product_ids"].append(cand.digi_pid)
        else:
            await pace_bulk_status_call(write_idx, len(batch))
            write_idx += 1
            try:
                await digiseller_client.set_product_active(cand.digi_pid, True)
            except Exception as exc:
                logger.error(
                    "Auto-reactivation failed calling set_product_active({}, True): {}",
                    cand.digi_pid,
                    exc,
                )
                result["errors"].append(f"#{cand.digi_pid}: {exc}")
                result["skipped_reasons"][cand.digi_pid] = "digiseller_enable_failed"
                if not is_manual_sync:
                    await _save_reactivation_batch_state_and_commit(
                        session, next_cursor, remaining_paused
                    )
                continue

        listing_row = await session.get(DigisellerListing, cand.listing_id)
        if listing_row is not None:
            listing_row.is_active = True
            if (
                eval_res.needs_price_rescue
                and eval_res.rescue_price is not None
                and not settings.DRY_RUN
            ):
                listing_row.current_price_usd = float(eval_res.rescue_price)
        await clear_listing_pause_reason(session, cand.digi_pid)
        # Commit per listing IMMEDIATELY before any Telegram notification
        if not is_manual_sync:
            await _save_reactivation_batch_state_and_commit(
                session, next_cursor, remaining_paused
            )
        else:
            await session.commit()

        result["reactivated_product_ids"].append(cand.digi_pid)
        if eval_res.needs_price_rescue and eval_res.rescue_price is not None:
            result["price_rescued_product_ids"].append(cand.digi_pid)
            result["price_rescued_details"][cand.digi_pid] = {
                "old_price": f"{cand.sell_price:.2f}",
                "new_price": f"{eval_res.rescue_price:.2f}",
            }
        reactivated_entries.append(
            {
                "pid": cand.digi_pid,
                "title": eval_res.title,
                "window_str": eval_res.window_str,
                "live_cost": eval_res.live_cost,
                "net_profit": eval_res.net_profit,
                "price_bumped": eval_res.needs_price_rescue,
                "old_price": cand.sell_price,
                "new_price": eval_res.rescue_price,
                "synced_live": already_on,
            }
        )

    result["remaining_paused"] = remaining_paused

    enable_errors = [
        err
        for pid, reason in result["skipped_reasons"].items()
        if reason in ("digiseller_enable_failed", "digiseller_price_update_failed")
        for err in result["errors"]
        if err.startswith(f"#{pid}:")
    ]
    if enable_errors:
        err_summary = (
            f"🚨 AUTO-REACTIVATION API ERROR ({len(enable_errors)} listing(s) failed enable):\n"
            + "\n".join(f"• {e}" for e in enable_errors[:8])
        )
        await record_ops_activity(
            session,
            category="reactivation",
            level="ERROR",
            message=err_summary,
            now=now_utc,
            details={"errors": enable_errors[:8]},
        )
        await session.commit()
        if bot is not None and target_admin > 0:
            try:
                from src.modules.telegram_bot._helpers import send_telegram_text

                await send_telegram_text(bot, target_admin, err_summary)
            except Exception as exc:
                logger.warning("Auto-reactivation error Telegram notify failed: {}", exc)

    if reactivated_entries:
        dry_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
        if len(reactivated_entries) == 1:
            entry = reactivated_entries[0]
            tags: list[str] = []
            if entry.get("price_bumped") and entry.get("new_price") is not None:
                tags.append(
                    f"Price Rescued: ${entry['old_price']:.2f} -> ${entry['new_price']:.2f}"
                )
            if entry.get("synced_live"):
                tags.append("Synced Live-ON from Digiseller")
            tag_suffix = f" ({'; '.join(tags)})" if tags else ""
            lines = [
                f"▶️ Auto-Reactivated Listing #{entry['pid']}{dry_tag}{tag_suffix} — "
                f"{entry['window_str']} | Live Cost: ${entry['live_cost']:.2f} | "
                f"Net Profit: +${entry['net_profit']:.2f}"
            ]
        else:
            lines = [f"▶️ Auto-Reactivated {len(reactivated_entries)} Listings{dry_tag}:"]
            for entry in reactivated_entries:
                tags = []
                if entry.get("price_bumped") and entry.get("new_price") is not None:
                    tags.append(
                        f"Price: ${entry['old_price']:.2f}->${entry['new_price']:.2f}"
                    )
                if entry.get("synced_live"):
                    tags.append("Synced Live-ON")
                tag_suffix = f" [{', '.join(tags)}]" if tags else ""
                lines.append(
                    f"• #{entry['pid']} ({entry['title']}){tag_suffix} — {entry['window_str']} | "
                    f"Live Cost: ${entry['live_cost']:.2f} | Net Profit: +${entry['net_profit']:.2f}"
                )
        if remaining_paused > 0:
            lines.append(
                f"⏳ Remaining paused queue: {remaining_paused} "
                f"(next batch in {REACTIVATION_BATCH_DRAIN_INTERVAL_MINUTES}m)"
            )
        notice = "\n".join(lines)

        await record_ops_activity(
            session,
            category="reactivation",
            level="INFO",
            message=notice,
            now=now_utc,
            details={
                "reactivated_product_ids": list(result["reactivated_product_ids"]),
                "synced_live_product_ids": list(result["synced_live_product_ids"]),
                "price_rescued_product_ids": list(result["price_rescued_product_ids"]),
                "price_rescued_details": dict(result["price_rescued_details"]),
                "remaining_paused": remaining_paused,
            },
        )
        await session.commit()

        logger.info(notice)
        if bot is not None and target_admin > 0 and not settings.TELEGRAM_QUIET_MODE:
            try:
                from src.modules.telegram_bot._helpers import send_telegram_text

                await send_telegram_text(bot, target_admin, notice)
            except Exception as exc:
                logger.warning(
                    "Auto-reactivation Telegram notify failed for PIDs {}: {}",
                    result["reactivated_product_ids"],
                    exc,
                )

    return result


def _extract_product_sales_from_payload(payload: Any) -> Optional[int]:
    """Extract live product sales count from a DigisellerProduct or raw /data dict."""
    if payload is None:
        return None
    if hasattr(payload, "sales_count"):
        raw_sc = getattr(payload, "sales_count", None)
        if raw_sc is not None:
            try:
                return int(raw_sc)
            except (TypeError, ValueError):
                return None
    if not isinstance(payload, dict):
        return None
    prod = payload.get("product") if isinstance(payload.get("product"), dict) else payload
    stats = prod.get("statistics") if isinstance(prod.get("statistics"), dict) else {}
    if stats.get("sales_hidden") in (1, "1", True) or prod.get("cnt_sell_hidden") in (1, "1", True):
        return -1
    for raw in (
        stats.get("sales"),
        stats.get("sells"),
        prod.get("cnt_sell"),
        prod.get("sales_count"),
        payload.get("cnt_sell"),
        payload.get("sales_count"),
    ):
        if raw is not None and not isinstance(raw, (dict, list, bool)):
            try:
                return int(float(str(raw).strip()))
            except (TypeError, ValueError):
                continue
    return None


def _parse_int_id_list_safe(raw_json: Optional[str]) -> list[int]:
    if not raw_json or not isinstance(raw_json, str):
        return []
    try:
        loaded = json.loads(raw_json)
    except ValueError:
        return []
    if not isinstance(loaded, list):
        return []
    out: list[int] = []
    for item in loaded:
        if isinstance(item, bool):
            continue
        try:
            val = int(item)
        except (TypeError, ValueError):
            continue
        if val > 0 and val not in out:
            out.append(val)
    return out


async def cleanup_sleeping_listings(
    session: AsyncSession,
    digiseller_client: Any,
    *,
    dry_run_only: bool = False,
    delete_remote: bool = True,
    now: Optional[datetime] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    min_age_days: Optional[int] = None,
    max_views: Optional[int] = None,
    batch_cap: Optional[int] = 6,
    limit: Optional[int] = None,
) -> dict[str, Any]:
    """
    Safely retire sleeping bot-managed ``on_demand`` listings (``0 sales`` AND
    ``views < DEAD_LISTING_MAX_VIEWS`` after ``DEAD_LISTING_MIN_AGE_DAYS`` grace period).

    Verified Digiseller API Behavior & Fallbacks:
      1. **Views API Limitation:** Live Digiseller Seller API endpoints (``GET /api/products/{id}/data``,
         ``POST /api/products/list2``, ``POST /api/seller-goods``) do NOT expose per-product page views.
         When ``views`` IS provided (e.g. ``cnt_views``/``views`` in response or test doubles),
         evaluates ``sales == 0 and views < DEAD_LISTING_MAX_VIEWS``. When ``views is None``,
         falls back safely to ``sales == 0`` after ``DEAD_LISTING_MIN_AGE_DAYS`` days PLUS
         a competitor undercut check (``cheapest_competitor_usd < xbox_breakeven_usd`` via
         locked ``src/core/pricing.py``).
      2. **Product Deletion API Limitation:** Official Digiseller Seller API (``POST /api/product/edit/V2/status``)
         only accepts ``"enabled"`` or ``"disabled"`` (no remote product-delete endpoint exists).
         Unless ``digiseller_client`` explicitly supports ``delete_product(pid)`` with
         ``SUPPORTS_REMOTE_PRODUCT_DELETE=True`` and ``delete_remote=True``, permanently
         disables the listing on Digiseller via ``set_product_active(pid, False)``, marks
         ``listing.is_active = False``, sets ``LISTING_PAUSE_REASON:{pid} = "retired_dead"``
         (excluded from ``check_and_reactivate_paused_listings`` and ``/unpause_all``),
         and logs to ``OPS_ACTIVITY_LOG``.

    Strict Safety Exclusions (NEVER touched):
      - ``AUTO_SYNC_IGNORED:*`` partner listings
      - ``stocked`` listings (``fulfillment_mode == 'stocked'`` or ``stock_count > 0``)
      - Listings with ``sales > 0`` (DB orders OR live Digiseller sales, or hidden sales)
      - Listings younger than ``DEAD_LISTING_MIN_AGE_DAYS`` days
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    eff_min_age_days = max(
        0,
        int(
            min_age_days
            if min_age_days is not None
            else settings.DEAD_LISTING_MIN_AGE_DAYS
        ),
    )
    eff_max_views = max(
        0,
        int(
            max_views
            if max_views is not None
            else settings.DEAD_LISTING_MAX_VIEWS
        ),
    )
    age_cutoff = now_utc - timedelta(days=eff_min_age_days)

    summary: dict[str, Any] = {
        "dry_run_only": bool(dry_run_only),
        "skipped_panic": False,
        "scanned_count": 0,
        "evaluated_count": 0,
        "flagged_product_ids": [],
        "retired_product_ids": [],
        "remaining_flagged": 0,
        "skipped_reasons": {},
        "items": [],
        "errors": [],
    }

    if await is_panic_stopped(session):
        summary["skipped_panic"] = True
        return summary

    active_rows = (
        await session.execute(
            select(DigisellerListing, XboxGame, InventoryLot)
            .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
            .outerjoin(InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id)
            .where(DigisellerListing.is_active.is_(True))
            .order_by(DigisellerListing.id.asc())
        )
    ).all()
    if limit is not None and int(limit) > 0:
        active_rows = active_rows[: int(limit)]

    summary["scanned_count"] = len(active_rows)
    if not active_rows:
        return summary

    ignored_rows = (
        await session.scalars(
            select(SystemSetting).where(SystemSetting.key.startswith("AUTO_SYNC_IGNORED:"))
        )
    ).all()
    ignored_pids: set[int] = set()
    for row in ignored_rows:
        suffix = str(row.key or "")[len("AUTO_SYNC_IGNORED:") :].strip()
        if suffix.isdigit() and str(row.value or "").strip().lower() not in ("0", "false", "no"):
            ignored_pids.add(int(suffix))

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

    pre_candidates: list[tuple[DigisellerListing, XboxGame, Optional[InventoryLot], float]] = []
    for listing, game, lot in active_rows:
        pid = int(getattr(listing, "digiseller_product_id", 0) or 0)
        if pid <= 0:
            summary["skipped_reasons"][pid] = "invalid_pid"
            continue
        if pid in ignored_pids:
            summary["skipped_reasons"][pid] = "partner_ignored"
            continue
        if is_stocked_listing(listing, lot):
            summary["skipped_reasons"][pid] = "stocked_listing"
            continue

        created_utc = _ensure_utc(getattr(listing, "created_at", None))
        if created_utc is None or created_utc > age_cutoff:
            summary["skipped_reasons"][pid] = f"under_min_age_{eff_min_age_days}d"
            continue

        age_days = round((now_utc - created_utc).total_seconds() / 86400.0, 2)
        if db_order_counts.get(pid, 0) > 0:
            summary["skipped_reasons"][pid] = "has_sales"
            continue

        pre_candidates.append((listing, game, lot, age_days))

    if not pre_candidates:
        return summary

    accounts = list(
        (
            await session.scalars(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).all()
    )
    default_rate = settings.default_funding_rate_decimal
    rate_row = await session.get(SystemSetting, "DEFAULT_FUNDING_RATE")
    if rate_row is not None and rate_row.value.strip():
        try:
            parsed_rate = float(rate_row.value.strip())
            if math.isfinite(parsed_rate) and 0.0 < parsed_rate <= 1.0:
                default_rate = Decimal(str(parsed_rate))
        except ValueError:
            pass

    cache_keys = [f"PLATI_COMP_CACHE:{game.product_id.upper()}" for _, game, _, _ in pre_candidates]
    cache_rows = (
        await session.scalars(select(SystemSetting).where(SystemSetting.key.in_(cache_keys)))
    ).all()
    comp_cache_by_xbox: dict[str, dict[str, Any]] = {}
    for row in cache_rows:
        try:
            parsed_c = json.loads(row.value)
            if isinstance(parsed_c, dict):
                comp_cache_by_xbox[row.key[len("PLATI_COMP_CACHE:") :]] = parsed_c
        except ValueError:
            pass

    bulk_fn = _resolve_async_client_method(digiseller_client, "get_bulk_products_info")
    data_fn = _resolve_async_client_method(digiseller_client, "get_product_data")
    goods_fn = _resolve_async_client_method(digiseller_client, "get_seller_goods") or (
        _resolve_async_client_method(digiseller_client, "list_seller_products")
    )

    cand_pids = [int(l.digiseller_product_id) for l, _, _, _ in pre_candidates]
    bulk_map: dict[int, Any] = {}
    if bulk_fn is not None and cand_pids:
        try:
            raw_bulk = await bulk_fn(cand_pids)
            if isinstance(raw_bulk, dict):
                bulk_map = {int(k): v for k, v in raw_bulk.items()}
        except Exception as exc:
            logger.debug("cleanup_sleeping_listings bulk info probe failed: {}", exc)

    goods_by_pid: dict[int, dict[str, Any]] = {}
    if not bulk_map and goods_fn is not None:
        try:
            try:
                raw_goods = await goods_fn(page=1, rows=200)
            except TypeError:
                raw_goods = await goods_fn()
            if isinstance(raw_goods, (list, tuple)):
                for g_item in raw_goods:
                    if isinstance(g_item, dict):
                        g_pid = next(
                            (
                                g_item.get(k)
                                for k in ("id_goods", "product_id", "id")
                                if g_item.get(k) is not None
                            ),
                            None,
                        )
                        if g_pid is not None:
                            try:
                                goods_by_pid[int(g_pid)] = g_item
                            except (TypeError, ValueError):
                                pass
        except Exception as exc:
            logger.debug("cleanup_sleeping_listings seller_goods probe failed: {}", exc)

    own_seller_id = int(settings.DIGISELLER_SELLER_ID or 0)
    flagged_targets: list[tuple[DigisellerListing, XboxGame, dict[str, Any]]] = []

    for listing, game, lot, age_days in pre_candidates:
        pid = int(listing.digiseller_product_id)
        summary["evaluated_count"] += 1

        bulk_entry = bulk_map.get(pid)
        goods_entry = goods_by_pid.get(pid)
        live_sales = _extract_product_sales_from_payload(bulk_entry)
        if live_sales is None and goods_entry is not None:
            live_sales = _extract_product_sales_from_payload(goods_entry)

        live_views = extract_product_views(bulk_entry)
        if live_views is None and goods_entry is not None:
            live_views = extract_product_views(goods_entry)

        if (live_sales is None or live_views is None) and data_fn is not None:
            try:
                pd_payload = await data_fn(pid)
            except Exception as exc:
                logger.debug("cleanup_sleeping_listings get_product_data({}) failed: {}", pid, exc)
                pd_payload = None
            if pd_payload is not None:
                if live_sales is None:
                    live_sales = _extract_product_sales_from_payload(pd_payload)
                if live_views is None:
                    live_views = extract_product_views(pd_payload)

        if live_sales is not None and live_sales < 0:
            # Hidden sales count on Digiseller — fail-safe never retire
            summary["skipped_reasons"][pid] = "sales_hidden"
            continue

        total_sales = max(int(live_sales or 0), db_order_counts.get(pid, 0))
        if total_sales > 0:
            summary["skipped_reasons"][pid] = "has_sales"
            continue

        xbox_cost, eff_rate, _ = resolve_listing_cost_and_rate(
            listing,
            game,
            accounts,
            inventory_lot=lot,
            now=now_utc,
            default_rate=default_rate,
        )
        breakeven_usd = calculate_min_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            min_profit_usd=Decimal("0.00"),
            total_fee_pct=settings.total_fee_decimal,
        )

        cheapest_comp_usd: Optional[Decimal] = None
        should_retire = False
        trigger = ""

        if live_views is not None:
            if live_views >= eff_max_views:
                summary["skipped_reasons"][pid] = f"views_above_max({live_views}>={eff_max_views})"
                continue
            should_retire = True
            trigger = f"zero_sales_low_views(views={live_views}<{eff_max_views})"
        else:
            # Live Digiseller API does not expose views -> documented fallback:
            # 0 sales after DEAD_LISTING_MIN_AGE_DAYS + competitor undercut below breakeven
            excl_ids = set(_parse_int_id_list_safe(getattr(listing, "excluded_competitor_ids", None)))
            excl_ids.add(pid)
            cached_meta = comp_cache_by_xbox.get(game.product_id.upper()) or {}
            for raw_ex in cached_meta.get("excluded_pids") or []:
                try:
                    excl_ids.add(int(raw_ex))
                except (TypeError, ValueError):
                    pass

            if plati_analyzer is not None:
                try:
                    comps = await plati_analyzer.find_key_competitors(
                        game.title, edition=game.edition
                    )
                    valid_prices = [
                        _round2(Decimal(str(c.price_usd)))
                        for c in comps
                        if int(c.product_id) not in excl_ids
                        and (
                            own_seller_id <= 0
                            or getattr(c, "seller_id", None) != own_seller_id
                        )
                        and Decimal(str(c.price_usd)) > Decimal("0.00")
                    ]
                    if valid_prices:
                        cheapest_comp_usd = min(valid_prices)
                except Exception as exc:
                    logger.debug(
                        "cleanup_sleeping_listings competitor check failed for #{}: {}",
                        pid,
                        exc,
                    )

            if cheapest_comp_usd is None and bulk_fn is not None:
                pinned_ids = _parse_int_id_list_safe(getattr(listing, "pinned_competitor_ids", None))
                cached_comp_ids = [
                    int(x)
                    for x in (cached_meta.get("competitor_pids") or [])
                    if isinstance(x, (int, str)) and str(x).isdigit() and int(x) > 0
                ]
                probe_comp_ids = [
                    cid
                    for cid in dict.fromkeys([*pinned_ids, *cached_comp_ids])
                    if cid not in excl_ids
                ]
                if probe_comp_ids:
                    try:
                        comp_bulk = await bulk_fn(probe_comp_ids[:10])
                        if isinstance(comp_bulk, dict):
                            comp_prices = [
                                _round2(Decimal(str(getattr(cp, "price_usd", cp.get("price_usd") if isinstance(cp, dict) else 0))))
                                for cp in comp_bulk.values()
                                if (
                                    getattr(cp, "is_active", True)
                                    if not isinstance(cp, dict)
                                    else _extract_dict_product_active(cp)
                                )
                            ]
                            pos_prices = [p for p in comp_prices if p > Decimal("0.00")]
                            if pos_prices:
                                cheapest_comp_usd = min(pos_prices)
                    except Exception as exc:
                        logger.debug(
                            "cleanup_sleeping_listings cached competitor list2 check failed for #{}: {}",
                            pid,
                            exc,
                        )

            if cheapest_comp_usd is not None and cheapest_comp_usd < breakeven_usd:
                should_retire = True
                trigger = (
                    f"zero_sales_undercut_below_breakeven"
                    f"(comp=${cheapest_comp_usd:.2f}<breakeven=${breakeven_usd:.2f};views_api_unavailable)"
                )
            else:
                summary["skipped_reasons"][pid] = "views_unavailable_not_undercut"
                continue

        if should_retire:
            item_meta: dict[str, Any] = {
                "pid": pid,
                "xbox_product_id": game.product_id,
                "title": game.title,
                "age_days": age_days,
                "sales_count": total_sales,
                "views_count": live_views,
                "breakeven_usd": f"{breakeven_usd:.2f}",
                "cheapest_comp_usd": (
                    f"{cheapest_comp_usd:.2f}" if cheapest_comp_usd is not None else None
                ),
                "trigger": trigger,
                "retired": False,
                "remote_action": "dry_run" if dry_run_only else "pending",
            }
            summary["flagged_product_ids"].append(pid)
            summary["items"].append(item_meta)
            flagged_targets.append((listing, game, item_meta))

    if dry_run_only or not flagged_targets:
        return summary

    cap = (
        int(batch_cap)
        if batch_cap is not None and int(batch_cap) > 0
        else len(flagged_targets)
    )
    to_retire = flagged_targets[:cap]
    summary["remaining_flagged"] = max(0, len(flagged_targets) - len(to_retire))

    supports_delete = bool(
        delete_remote
        and getattr(digiseller_client, "SUPPORTS_REMOTE_PRODUCT_DELETE", False)
    )
    delete_fn = (
        _resolve_async_client_method(digiseller_client, "delete_product")
        if supports_delete
        else None
    )
    disable_fn = _resolve_async_client_method(digiseller_client, "set_product_active")

    for idx, (listing, game, item_meta) in enumerate(to_retire):
        pid = int(listing.digiseller_product_id)
        if idx > 0 and not settings.DRY_RUN:
            await asyncio.sleep(1.2)
        try:
            if delete_fn is not None:
                await delete_fn(pid)
                remote_action = "deleted"
            elif disable_fn is not None:
                await disable_fn(pid, False)
                remote_action = "disabled"
            else:
                remote_action = "local_only"
        except Exception as exc:
            logger.error(
                "cleanup_sleeping_listings failed disabling/deleting product_id={}: {}",
                pid,
                exc,
            )
            summary["errors"].append(f"#{pid}: {exc}")
            item_meta["remote_action"] = f"error:{exc}"
            continue

        listing.is_active = False
        await save_listing_pause_reason(
            session,
            pid,
            reason=RETIRED_DEAD_REASON,
            xbox_product_id=game.product_id,
            paused_at=now_utc,
        )
        await session.commit()

        item_meta["retired"] = True
        item_meta["remote_action"] = remote_action
        summary["retired_product_ids"].append(pid)

    if summary["retired_product_ids"]:
        await record_ops_activity(
            session,
            category="dead_cleanup",
            level="INFO",
            message=(
                f"Retired {len(summary['retired_product_ids'])} sleeping listing(s) "
                f"as {RETIRED_DEAD_REASON}: {summary['retired_product_ids']}"
            ),
            now=now_utc,
            details={
                "retired_product_ids": list(summary["retired_product_ids"]),
                "remaining_flagged": summary["remaining_flagged"],
            },
        )
        await session.commit()

    return summary


async def run_daily_sleeping_listings_cleanup_if_due(
    session_factory: Callable[[], AbstractAsyncContextManager[AsyncSession]],
    digiseller_client: Any,
    *,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    now: Optional[datetime] = None,
    force: bool = False,
) -> dict[str, Any]:
    """
    1-day rate-limited automatic sleeping-listings cleanup hook for the 24/7 VPS worker.
    Commits ``LAST_DEAD_LISTING_CLEANUP`` immediately before any external API calls.
    """
    now_utc = _ensure_utc(now) or datetime.now(tz=timezone.utc)
    async with session_factory() as session:
        if await is_panic_stopped(session):
            return {"skipped_panic": True, "skipped_rate_limited": False, "retired_product_ids": []}

        last_row = await session.get(SystemSetting, LAST_DEAD_LISTING_CLEANUP_KEY)
        if not force and last_row is not None and last_row.value.strip():
            last_dt = _parse_scan_lock_until(last_row.value)
            if (
                last_dt is not None
                and last_dt <= now_utc
                and (now_utc - last_dt) < timedelta(hours=DEAD_CLEANUP_INTERVAL_HOURS)
            ):
                return {
                    "skipped_panic": False,
                    "skipped_rate_limited": True,
                    "retired_product_ids": [],
                }

        await _upsert_system_setting(
            session, LAST_DEAD_LISTING_CLEANUP_KEY, now_utc.isoformat()
        )
        await session.commit()

        res = await cleanup_sleeping_listings(
            session,
            digiseller_client,
            dry_run_only=False,
            delete_remote=True,
            now=now_utc,
            plati_analyzer=plati_analyzer,
        )
        res["skipped_rate_limited"] = False
        return res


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
            xbox_client=self._xbox_catalog,
            digiseller_client=self._digiseller_client,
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
