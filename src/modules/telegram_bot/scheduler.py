"""
src/modules/telegram_bot/scheduler.py
=====================================
APScheduler-driven background jobs for Module C:
  - Job 1 (every 30 minutes): Market Scan & Expiry/Margin Guard
  - Job 2 (hourly): 24h MSAccount Quota Reset & Low-Balance Listing Guard
"""

from __future__ import annotations

import asyncio
import inspect
import re
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional
from unittest.mock import AsyncMock

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from loguru import logger
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError

from src.core.config import settings
from src.core.exceptions import DigisellerAPIError, DigisellerPaymentUnverifiedError
from src.core.ops_log import record_ops_activity, record_ops_activity_with_factory
from src.db.models import (
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MarketOpportunity,
    OpportunityStatus,
    Order,
    OrderStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.client import (
    SALES_FINISH_BUFFER_HOURS,
    DigisellerClient,
    is_real_digiseller_unique_code,
)
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import RepriceRunResult, RepricerService
from src.modules.market_scanner.scanner_service import (
    LAST_REACTIVATION_CHECK_KEY,
    REACTIVATION_BATCH_STATE_KEY,
    ScanResult,
    ScannerService,
    diagnose_account_coverage,
    find_low_balance_guard_targets,
    format_quota_guard_alert,
    pace_bulk_status_call,
    save_listing_pause_reason,
)
from src.modules.ms_gifter_worker.assisted_fulfillment import dispatch_assisted_order
from src.modules.telegram_bot._helpers import (
    SessionFactory,
    ensure_utc,
    is_panic_stopped,
    resolve_digiseller_client,
    resolve_runtime_setting,
    resolve_scanner_service,
    resolve_session_factory,
    send_telegram_text,
)
from src.modules.telegram_bot.deal_cards import pause_listings_from_alerts, send_deal_card

_TWO_DP = Decimal("0.01")
_CHAT_HEX_CODE_RE = re.compile(r"(?<![A-Za-z0-9])[A-Fa-f0-9]{16}(?![A-Za-z0-9])")


def extract_digiseller_unique_codes(messages: Any) -> list[str]:
    """Extract candidate 16-char uppercase hex Digiseller unique codes from chat messages."""
    if not isinstance(messages, list):
        return []
    candidates: list[str] = []
    seen: set[str] = set()
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        if msg.get("deleted") in (1, "1", True):
            continue
        buyer_flag = msg.get("buyer")
        seller_flag = msg.get("seller")
        if buyer_flag in (0, "0", False) and seller_flag not in (None, 0, "0", False):
            continue
        text = str(msg.get("message") or msg.get("Message") or msg.get("text") or "")
        if not text:
            continue
        for match in _CHAT_HEX_CODE_RE.findall(text):
            cand = match.upper()
            if cand not in seen:
                seen.add(cand)
                candidates.append(cand)
    return candidates


def _resolve_async_client_method(client: Any, attr: str) -> Any:
    fn = getattr(client, attr, None)
    if not callable(fn):
        return None
    if (
        isinstance(client, DigisellerClient)
        or isinstance(fn, AsyncMock)
        or inspect.iscoroutinefunction(fn)
    ):
        return fn
    return None


async def _try_confirm_delivered_code_in_scheduler(
    client: Any,
    unique_code: str,
) -> tuple[bool, Optional[str]]:
    """Call ``confirm_unique_code_delivery(unique_code)`` safely from the scheduler."""
    confirm_fn = _resolve_async_client_method(client, "confirm_unique_code_delivery")
    if confirm_fn is None:
        return False, "confirm_unique_code_delivery unavailable"
    clean_code = unique_code.strip().upper()
    try:
        confirmed = bool(await confirm_fn(clean_code))
        if confirmed:
            return True, None
        err_attr = getattr(client, "last_confirm_error", None)
        err_msg = (
            err_attr.strip()
            if isinstance(err_attr, str) and err_attr.strip()
            else "Digiseller returned unconfirmed/error status"
        )
        return False, err_msg
    except Exception as exc:
        logger.warning(
            "Scheduler confirm_unique_code_delivery failed for code={}***: {}",
            clean_code[:6],
            exc,
        )
        return False, str(exc)


async def try_capture_unique_code_from_chat(
    session: Any,
    order: Order,
    client: Any,
) -> Optional[str]:
    """
    For an open Order whose ``unique_code`` is still a placeholder, inspect Digiseller
    order chat for a 16-char hex code, verify it via ``verify_unique_code()`` against
    ``order.invoice_id``, and update ``order.unique_code`` in place.
    """
    if is_real_digiseller_unique_code(order.unique_code):
        return None

    get_chat_fn = _resolve_async_client_method(client, "get_chat_messages") or (
        _resolve_async_client_method(client, "get_order_chat_messages")
    )
    verify_fn = _resolve_async_client_method(client, "verify_unique_code")
    if get_chat_fn is None or verify_fn is None:
        return None

    try:
        messages = await get_chat_fn(order.invoice_id)
    except Exception as exc:
        logger.warning(
            "Chat unique_code check failed for Order #{} (invoice={}): {}",
            order.id,
            order.invoice_id,
            exc,
        )
        return None

    candidates = extract_digiseller_unique_codes(messages)
    if not candidates:
        return None

    for cand in candidates:
        try:
            verify_data = await verify_fn(cand)
        except (DigisellerPaymentUnverifiedError, DigisellerAPIError, Exception) as exc:
            logger.debug(
                "Chat unique_code candidate {}*** failed verify for Order #{}: {}",
                cand[:4],
                order.id,
                exc,
            )
            continue

        if not isinstance(verify_data, dict):
            continue
        verified_inv = str(
            verify_data.get("invoice_id")
            or verify_data.get("inv")
            or verify_data.get("id_i")
            or ""
        ).strip()
        if not verified_inv or verified_inv != str(order.invoice_id).strip():
            logger.debug(
                "Chat unique_code candidate {}*** invoice={} != order.invoice_id={}",
                cand[:4],
                verified_inv,
                order.invoice_id,
            )
            continue

        conflict = await session.scalar(
            select(Order).where(Order.unique_code == cand, Order.id != order.id)
        )
        if conflict is not None:
            logger.warning(
                "Chat unique_code {}*** already assigned to Order #{}; skipping Order #{}",
                cand[:4],
                conflict.id,
                order.id,
            )
            continue

        order.unique_code = cand
        await session.flush()
        logger.info(
            "Captured & verified unique_code {}*** from chat for Order #{} (invoice={})",
            cand[:4],
            order.id,
            order.invoice_id,
        )
        return cand

    return None


def _resolve_xbox_price(game: XboxGame) -> Decimal:
    raw = (
        game.us_sale_price_usd
        if game.is_on_sale and game.us_sale_price_usd is not None
        else game.us_list_price_usd
    )
    return Decimal(str(raw)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)


class BotScheduler:
    """Coordinates periodic market scans, expiry pauses, quota resets, low-balance guards, and chat redirects."""

    JOB_SCAN_ID = "market_scan_and_expiry_guard"
    JOB_HOURLY_ID = "quota_reset_and_low_balance_guard"
    JOB_CHAT_REDIRECT_ID = "sales_chat_redirect_worker"
    JOB_REPRICER_ID = "competitive_auto_repricer"
    JOB_DEAD_CLEANUP_ID = "daily_sleeping_listings_cleanup"

    def __init__(
        self,
        bot: Any,
        *,
        session_factory: Optional[SessionFactory] = None,
        digiseller_client: Optional[DigisellerClient] = None,
        scanner_service: Optional[ScannerService] = None,
        plati_analyzer: Optional[PlatiAnalyzer] = None,
        repricer_service: Optional[RepricerService] = None,
        admin_id: Optional[int] = None,
        scan_interval_minutes: int = 30,
        hourly_interval_minutes: int = 60,
        sales_poll_interval_minutes: int = 2,
        repricer_interval_minutes: Optional[int] = None,
        scheduler: Optional[AsyncIOScheduler] = None,
    ) -> None:
        self._bot = bot
        self._session_factory = resolve_session_factory(session_factory)
        self._digiseller_client = digiseller_client
        self._scanner_service = scanner_service
        self._plati_analyzer = plati_analyzer
        self._repricer_service = repricer_service
        self._admin_id = admin_id
        self._scan_interval_minutes = max(1, int(scan_interval_minutes))
        self._hourly_interval_minutes = max(1, int(hourly_interval_minutes))
        self._sales_poll_interval_minutes = max(1, int(sales_poll_interval_minutes))
        rep_interval = (
            repricer_interval_minutes
            if repricer_interval_minutes is not None
            else settings.REPRICER_INTERVAL_MINUTES
        )
        self._repricer_interval_minutes = max(1, int(rep_interval))
        self._scheduler = scheduler or AsyncIOScheduler(timezone=timezone.utc)
        self._notified_opp_signatures: dict[int | str, tuple[float, Optional[float]]] = {}
        self._welcomed_invoices: set[str] = set()

        self._register_jobs()

    @property
    def scheduler(self) -> AsyncIOScheduler:
        return self._scheduler

    @property
    def running(self) -> bool:
        return bool(self._scheduler.running)

    def _target_admin_id(self) -> int:
        return self._admin_id if self._admin_id is not None else settings.TELEGRAM_ADMIN_ID

    def _register_jobs(self) -> None:
        self._scheduler.add_job(
            self._safe_run_market_scan_job,
            trigger=IntervalTrigger(minutes=self._scan_interval_minutes),
            id=self.JOB_SCAN_ID,
            name="Market Scan & Expiry Guard",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self._scheduler.add_job(
            self._safe_run_hourly_job,
            trigger=IntervalTrigger(minutes=self._hourly_interval_minutes),
            id=self.JOB_HOURLY_ID,
            name="Quota Reset & Low-Balance Guard",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self._scheduler.add_job(
            self._safe_run_chat_redirect_job,
            trigger=IntervalTrigger(minutes=self._sales_poll_interval_minutes),
            id=self.JOB_CHAT_REDIRECT_ID,
            name="Digiseller Sales Chat Redirect Worker",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self._scheduler.add_job(
            self._safe_run_repricer_job,
            trigger=IntervalTrigger(minutes=self._repricer_interval_minutes),
            id=self.JOB_REPRICER_ID,
            name="Competitive Auto-Repricer",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )
        self._scheduler.add_job(
            self._safe_run_dead_cleanup_job,
            trigger=IntervalTrigger(hours=24),
            id=self.JOB_DEAD_CLEANUP_ID,
            name="Daily Sleeping Listings Auto-Cleanup",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
        )

    def start(self) -> None:
        """Start the underlying AsyncIOScheduler if not already running."""
        if not self._scheduler.running:
            self._scheduler.start()
            logger.info(
                "BotScheduler started (scan={}m, hourly={}m, chat_redirect={}m, repricer={}m)",
                self._scan_interval_minutes,
                self._hourly_interval_minutes,
                self._sales_poll_interval_minutes,
                self._repricer_interval_minutes,
            )

    def shutdown(self, *, wait: bool = False) -> None:
        """Stop the underlying AsyncIOScheduler if currently running."""
        if self._scheduler.running:
            self._scheduler.shutdown(wait=wait)
            logger.info("BotScheduler stopped")

    async def _safe_run_market_scan_job(self) -> None:
        try:
            await self.run_market_scan_and_expiry_guard()
        except Exception as exc:
            logger.exception("Scheduled Job 1 (Market Scan & Expiry Guard) failed: {}", exc)

    async def _safe_run_hourly_job(self) -> None:
        try:
            await self.run_quota_reset_and_low_balance_guard()
        except Exception as exc:
            logger.exception("Scheduled Job 2 (Quota Reset & Low-Balance Guard) failed: {}", exc)

    async def _safe_run_chat_redirect_job(self) -> None:
        try:
            await self.run_chat_redirect_worker()
        except Exception as exc:
            logger.exception("Scheduled Job 3 (Sales Chat Redirect Worker) failed: {}", exc)

    async def _safe_run_repricer_job(self) -> None:
        try:
            await self.run_auto_repricer()
        except Exception as exc:
            logger.exception("Scheduled Job 4 (Competitive Auto-Repricer) failed: {}", exc)

    async def _safe_run_dead_cleanup_job(self) -> None:
        try:
            await self.run_daily_dead_listing_cleanup()
        except Exception as exc:
            logger.exception("Scheduled Job 5 (Daily Sleeping Listings Cleanup) failed: {}", exc)

    async def run_daily_dead_listing_cleanup(
        self,
        *,
        now: Optional[datetime] = None,
    ) -> dict[str, Any]:
        """
        Job 5 (every 24 hours, rate-limited in DB via ``LAST_DEAD_LISTING_CLEANUP``):
          Retire bot-managed ``on_demand`` sleeping listings (``0 sales`` & ``< 10 views``
          or competitor-undercut fallback after ``DEAD_LISTING_MIN_AGE_DAYS``).
        """
        from src.modules.market_scanner.scanner_service import (
            run_daily_sleeping_listings_cleanup_if_due,
        )

        async with resolve_digiseller_client(
            self._digiseller_client, self._session_factory
        ) as client:
            return await run_daily_sleeping_listings_cleanup_if_due(
                self._session_factory,
                client,
                plati_analyzer=self._plati_analyzer,
                now=now,
            )

    async def run_auto_repricer(
        self,
        *,
        now: Optional[datetime] = None,
    ) -> RepriceRunResult:
        """
        Job 4 (every REPRICER_INTERVAL_MINUTES):
          Run ``RepricerService.run_reprice_cycle(...)`` across active listings.
        """
        repricer = self._repricer_service or RepricerService()
        async with self._session_factory() as session:
            async with resolve_digiseller_client(
                self._digiseller_client, self._session_factory
            ) as client:
                if self._plati_analyzer is not None:
                    return await repricer.run_reprice_cycle(
                        session,
                        self._plati_analyzer,
                        client,
                        self._bot,
                        admin_id=self._target_admin_id(),
                        now=now,
                    )
                async with httpx.AsyncClient(
                    timeout=30.0, follow_redirects=True
                ) as http:
                    analyzer = PlatiAnalyzer(http)
                    return await repricer.run_reprice_cycle(
                        session,
                        analyzer,
                        client,
                        self._bot,
                        admin_id=self._target_admin_id(),
                        now=now,
                    )

    async def run_market_scan_and_expiry_guard(
        self,
        *,
        now: Optional[datetime] = None,
    ) -> ScanResult:
        """
        Job 1 (every 30 minutes):
          1. Skip if PANIC_STOP is active.
          2. Run ScannerService scan cycle.
          3. Pause any listing in ``scan_result.listings_to_pause`` via DigisellerClient,
             set ``DigisellerListing.is_active=False``, and send urgent Telegram alert.
          4. Send Deal Cards for newly discovered ``pending_approval`` opportunities.
        """
        async with self._session_factory() as session:
            if await is_panic_stopped(session):
                logger.warning("Job 1 skipped: PANIC_STOP is active")
                return ScanResult(panic_stopped=True)

            async with resolve_scanner_service(self._scanner_service) as scanner:
                scan_result = await scanner.run_scan_cycle(session, now=now)

            if scan_result.panic_stopped:
                logger.warning("Job 1 aborted by ScannerService: PANIC_STOP is active")
                return scan_result

            pending_opps = [
                opp
                for opp in scan_result.opportunities
                if opp.status == OpportunityStatus.pending_approval.value
            ]
            games_by_pid: dict[str, XboxGame] = {}
            if pending_opps:
                pids = list({opp.xbox_product_id for opp in pending_opps})
                rows = (
                    await session.scalars(
                        select(XboxGame).where(XboxGame.product_id.in_(pids))
                    )
                ).all()
                games_by_pid = {row.product_id: row for row in rows}

        # Pause flagged expiring/low-margin listings outside the scan transaction
        if scan_result.listings_to_pause:
            await pause_listings_from_alerts(
                session_factory=self._session_factory,
                digiseller_client=self._digiseller_client,
                bot=self._bot,
                alerts=scan_result.listings_to_pause,
                admin_id=self._target_admin_id(),
            )

        # Send Deal Cards for newly discovered (or updated price/profit) opportunities
        target_admin = self._target_admin_id()
        for opp in pending_opps:
            game = games_by_pid.get(opp.xbox_product_id)
            if game is None:
                continue

            cache_key: int | str = opp.id if opp.id is not None else opp.xbox_product_id
            sig = (
                round(float(opp.suggested_sell_price_usd), 2),
                round(float(opp.expected_net_profit_usd), 2)
                if opp.expected_net_profit_usd is not None
                else None,
            )
            if self._notified_opp_signatures.get(cache_key) == sig:
                continue

            sig_str = f"{sig[0]:.2f}:{f'{sig[1]:.2f}' if sig[1] is not None else 'none'}"
            setting_key = f"DEAL_NOTIFIED:{cache_key}"
            async with self._session_factory() as session:
                notified_row = await session.get(SystemSetting, setting_key)
                if notified_row is not None and notified_row.value == sig_str:
                    self._notified_opp_signatures[cache_key] = sig
                    continue

            top_comps_map = getattr(scan_result, "top_competitors_by_pid", None) or {}
            await send_deal_card(
                self._bot,
                opp,
                game,
                chat_id=target_admin,
                now=now,
                top_competitors=top_comps_map.get(opp.xbox_product_id),
            )
            async with self._session_factory() as session:
                notified_row = await session.get(SystemSetting, setting_key)
                if notified_row is None:
                    session.add(SystemSetting(key=setting_key, value=sig_str))
                else:
                    notified_row.value = sig_str

            if len(self._notified_opp_signatures) > 5000:
                self._notified_opp_signatures.clear()
            self._notified_opp_signatures[cache_key] = sig

        return scan_result

    async def run_quota_reset_and_low_balance_guard(
        self,
        *,
        now: Optional[datetime] = None,
    ) -> dict[str, Any]:
        """
        Job 2 (hourly):
          1. Reset ``MSAccount.gifts_sent_24h = 0`` where ``last_gift_at < now - 24h`` (UTC).
          2. Check every active ``DigisellerListing`` against eligible active ``MSAccount``
             balances; if NO eligible account can cover ``xbox_us_price_usd``, pause the
             listing automatically and alert admin on Telegram.
        """
        now_utc = ensure_utc(now) or datetime.now(tz=timezone.utc)
        cutoff = now_utc - timedelta(hours=24)

        uncovered: list[tuple[int, int, str, str, Decimal, str]] = []
        accounts: list[MSAccount] = []

        async with self._session_factory() as session:
            reset_res = await session.execute(
                update(MSAccount)
                .where(
                    MSAccount.last_gift_at.is_not(None),
                    MSAccount.last_gift_at < cutoff,
                    MSAccount.gifts_sent_24h > 0,
                )
                .values(gifts_sent_24h=0)
            )
            reset_count = int(reset_res.rowcount or 0)
            if reset_count > 0:
                for key in (LAST_REACTIVATION_CHECK_KEY, REACTIVATION_BATCH_STATE_KEY):
                    row = await session.get(SystemSetting, key)
                    if row is not None:
                        await session.delete(row)
            await session.flush()

            accounts = list((await session.scalars(select(MSAccount))).all())
            max_active_balance = max(
                (
                    Decimal(str(acc.balance_usd))
                    for acc in accounts
                    if acc.status == "active"
                ),
                default=Decimal("0.00"),
            ).quantize(_TWO_DP, rounding=ROUND_HALF_UP)

            uncovered, checked_listings_count = await find_low_balance_guard_targets(
                session,
                accounts,
                now=now_utc,
                max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
                max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
                max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
            )

        paused_pids: list[int] = []
        quota_paused: list[tuple[int, str, str, Decimal]] = []
        low_balance_paused: list[tuple[int, str, str, Decimal]] = []
        failed_pids: list[int] = []
        failed_details: list[str] = []
        target_admin = self._target_admin_id()
        batch_uncovered = uncovered[:6]
        remaining_uncovered = max(0, len(uncovered) - len(batch_uncovered))

        if batch_uncovered:
            async with resolve_digiseller_client(
                self._digiseller_client, self._session_factory
            ) as client:
                for idx, (
                    listing_id,
                    digi_pid,
                    xbox_pid,
                    title,
                    xbox_us_price,
                    pause_reason,
                ) in enumerate(batch_uncovered):
                    if idx > 0 and not settings.DRY_RUN:
                        await asyncio.sleep(1.2)
                    try:
                        await client.set_product_active(digi_pid, False)
                    except Exception as exc:
                        logger.error(
                            "Coverage Guard ({}) failed to pause Digiseller product_id={}: {}",
                            pause_reason,
                            digi_pid,
                            exc,
                        )
                        failed_pids.append(digi_pid)
                        failed_details.append(f"#{digi_pid} ({title}): {exc}")
                        continue

                    async with self._session_factory() as session:
                        listing = await session.scalar(
                            select(DigisellerListing)
                            .where(DigisellerListing.id == listing_id)
                            .with_for_update()
                        )
                        if listing is not None:
                            listing.is_active = False
                            await save_listing_pause_reason(
                                session,
                                digi_pid,
                                reason=pause_reason,
                                xbox_product_id=xbox_pid,
                                paused_at=now_utc,
                            )
                        await session.commit()

                    paused_pids.append(digi_pid)
                    item_info = (digi_pid, xbox_pid, title, xbox_us_price)
                    if pause_reason == "quota_exhausted":
                        quota_paused.append(item_info)
                    else:
                        low_balance_paused.append(item_info)

            if paused_pids:
                await record_ops_activity_with_factory(
                    self._session_factory,
                    category="pause",
                    level="INFO",
                    message=(
                        f"Coverage Guard paused {len(paused_pids)} listing(s) "
                        f"(low_balance={len(low_balance_paused)}, quota={len(quota_paused)}, "
                        f"remaining={remaining_uncovered}): {paused_pids}"
                    ),
                    now=now_utc,
                    details={
                        "paused_product_ids": paused_pids,
                        "max_active_balance_usd": f"{max_active_balance:.2f}",
                        "remaining_uncovered": remaining_uncovered,
                    },
                )

            if failed_details:
                err_summary = (
                    f"🚨 COVERAGE GUARD ERROR: Failed to pause {len(failed_details)} listing(s):\n"
                    + "\n".join(f"• {line}" for line in failed_details[:8])
                )
                await record_ops_activity_with_factory(
                    self._session_factory,
                    category="pause",
                    level="ERROR",
                    message=err_summary,
                    now=now_utc,
                    details={"failed_product_ids": failed_pids},
                )
                if self._bot is not None and target_admin > 0:
                    await send_telegram_text(self._bot, target_admin, err_summary)

            if self._bot is not None and target_admin > 0 and not settings.TELEGRAM_QUIET_MODE:
                if quota_paused:
                    quota_alert = format_quota_guard_alert(
                        len(quota_paused),
                        accounts,
                        now=now_utc,
                        max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
                        max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
                        dry_run=settings.DRY_RUN,
                    )
                    await send_telegram_text(self._bot, target_admin, quota_alert)

                if len(low_balance_paused) == 1:
                    digi_pid, xbox_pid, title, xbox_us_price = low_balance_paused[0]
                    mode_note = (
                        "\n• Mode: DRY_RUN=True (API pause simulated; DB marked inactive)"
                        if settings.DRY_RUN
                        else ""
                    )
                    await send_telegram_text(
                        self._bot,
                        target_admin,
                        f"⚠️ LOW-BALANCE GUARD: Listing Paused | إيقاف عرض بسبب نقص الرصيد\n\n"
                        f"• Game: {title} ({xbox_pid})\n"
                        f"• Digiseller Product ID: {digi_pid}\n"
                        f"• Required Xbox US Price: ${xbox_us_price:.2f}\n"
                        f"• Highest Active Account Balance: ${max_active_balance:.2f}\n"
                        f"• Reason: No active MS account has balance >= ${xbox_us_price:.2f}.\n"
                        f"👉 Top up an account or run /update_balance then /unpause_all.{mode_note}",
                    )
                elif len(low_balance_paused) > 1:
                    preview_lines = "\n".join(
                        f"• #{pid} | {t} ({xid}) — ${price:.2f}"
                        for pid, xid, t, price in low_balance_paused[:15]
                    )
                    extra_note = (
                        f"\n• ... and {len(low_balance_paused) - 15} more"
                        if len(low_balance_paused) > 15
                        else ""
                    )
                    rem_note = (
                        f"\n• Queued for next tick: {remaining_uncovered}"
                        if remaining_uncovered > 0
                        else ""
                    )
                    mode_note = (
                        "\n• Mode: DRY_RUN=True (API pause simulated; DB marked inactive)"
                        if settings.DRY_RUN
                        else ""
                    )
                    await send_telegram_text(
                        self._bot,
                        target_admin,
                        f"⚠️ LOW-BALANCE GUARD: Paused {len(low_balance_paused)} listings | إيقاف عروض بسبب نقص الرصيد\n\n"
                        f"{preview_lines}{extra_note}{rem_note}\n\n"
                        f"• Highest Active Account Balance: ${max_active_balance:.2f}\n"
                        f"👉 Top up an account or run /update_balance then /unpause_all.{mode_note}",
                    )

        logger.info(
            "Hourly maintenance complete: quotas_reset={}, active_checked={}, "
            "quota_paused={}, low_balance_paused={}, pause_failed={}, remaining_uncovered={}",
            reset_count,
            checked_listings_count,
            len(quota_paused),
            len(low_balance_paused),
            len(failed_pids),
            remaining_uncovered,
        )
        return {
            "reset_count": reset_count,
            "checked_listings": checked_listings_count,
            "paused_product_ids": paused_pids,
            "quota_paused_product_ids": [item[0] for item in quota_paused],
            "low_balance_paused_product_ids": [item[0] for item in low_balance_paused],
            "failed_product_ids": failed_pids,
            "remaining_uncovered": remaining_uncovered,
        }

    @staticmethod
    def _extract_sale_product_id(item: dict[str, Any]) -> Optional[int]:
        for key in ("product_id", "id_goods", "good_id"):
            raw = item.get(key)
            if raw not in (None, ""):
                try:
                    pid = int(float(str(raw).strip()))
                    if pid > 0:
                        return pid
                except (TypeError, ValueError):
                    pass
        return None

    @staticmethod
    def _extract_sale_price_usd(
        item: dict[str, Any],
        listing: DigisellerListing,
    ) -> float:
        raw_usd = item.get("price_usd")
        if raw_usd not in (None, ""):
            try:
                val = float(str(raw_usd).replace(",", ".").strip())
                if val >= 0.0:
                    return val
            except (TypeError, ValueError):
                pass
        currency = str(item.get("amount_currency") or "").strip().upper()
        if currency == "USD" and item.get("amount_in") not in (None, ""):
            try:
                val = float(str(item["amount_in"]).replace(",", ".").strip())
                if val >= 0.0:
                    return val
            except (TypeError, ValueError):
                pass
        return float(listing.current_price_usd or 0.0)

    @staticmethod
    async def _fetch_sales_payload(
        client: Any,
        *,
        since_utc: datetime,
        finish_utc: datetime,
    ) -> Any:
        """Fetch recent paid sales via list_seller_sales or get_recent_sales cleanly (live + mocked)."""
        list_fn = getattr(client, "list_seller_sales", None)
        get_fn = getattr(client, "get_recent_sales", None)
        prefer_list = isinstance(client, DigisellerClient) or (
            callable(list_fn)
            and (isinstance(list_fn, AsyncMock) or inspect.iscoroutinefunction(list_fn))
            and not isinstance(get_fn, AsyncMock)
        )
        if prefer_list and callable(list_fn):
            try:
                return await list_fn(
                    date_start=since_utc,
                    date_finish=finish_utc,
                    page=1,
                    rows=50,
                )
            except TypeError:
                return await list_fn()
        if callable(get_fn):
            try:
                return await get_fn(
                    date_start=since_utc,
                    date_finish=finish_utc,
                    returned=0,
                    page=1,
                    rows=50,
                )
            except TypeError:
                return await get_fn()
        return {}

    async def run_chat_redirect_worker(
        self,
        *,
        now: Optional[datetime] = None,
    ) -> dict[str, Any]:
        """
        Job 3 (every 2 minutes / ``/api/cron/fast`` Step 1 / ``/api/cron/orders``):
          Poll Digiseller paid sales via ``list_seller_sales`` / ``get_recent_sales``
          using a 24h MSK lookback and ``now_msk + 1h`` safety buffer:
            - Tracked ``on_demand`` listings (including temporarily DB-inactive listings
              where a buyer completed payment, or ``stocked`` listings whose stock reached 0):
              create ``Order(status='new')`` idempotently on ``unique_code`` / ``invoice_id``
              and immediately dispatch Telegram Fulfillment Card via ``dispatch_assisted_order``.
            - Active tracked ``stocked`` listings with remaining stock: instant Digiseller
              text inventory; skip manual purchase fulfillment card.
            - Untracked / ``AUTO_SYNC_IGNORED`` partner product IDs: skip safely.
            - Legacy rows omitting ``product_id``: preserve existing chat-redirect behavior.
        """
        now_utc = ensure_utc(now) or datetime.now(tz=timezone.utc)
        since_utc = now_utc - timedelta(hours=24)
        finish_utc = now_utc + timedelta(hours=SALES_FINISH_BUFFER_HOURS)

        async with self._session_factory() as session:
            if await is_panic_stopped(session):
                logger.warning("Job 3 (sales poller) skipped: PANIC_STOP is active")
                return {
                    "skipped_panic": True,
                    "checked": 0,
                    "welcomed": 0,
                    "dispatched": 0,
                    "captured_from_chat": 0,
                    "skipped_stocked": 0,
                    "skipped_untracked": 0,
                    "dry_run_simulated": 0,
                }

            portal_base = await resolve_runtime_setting(
                session, "PORTAL_BASE_URL", default=settings.PORTAL_BASE_URL
            )
        portal_base = portal_base.rstrip("/")

        async with resolve_digiseller_client(
            self._digiseller_client, self._session_factory
        ) as client:
            sales_payload = await self._fetch_sales_payload(
                client, since_utc=since_utc, finish_utc=finish_utc
            )

            raw_rows: list[Any] = []
            if isinstance(sales_payload, dict):
                for key in ("rows", "sales", "items", "sell"):
                    val = sales_payload.get(key)
                    if isinstance(val, list):
                        raw_rows = val
                        break
                if not raw_rows and isinstance(sales_payload.get("content"), dict):
                    for key in ("rows", "sales", "items"):
                        val = sales_payload["content"].get(key)
                        if isinstance(val, list):
                            raw_rows = val
                            break

            welcomed = 0
            dispatched = 0
            captured_from_chat = 0
            skipped_stocked = 0
            skipped_untracked = 0
            dry_run_simulated = 0
            checked = 0
            checked_chat_order_ids: set[int] = set()
            captured_notices: list[tuple[int, str, str, bool]] = []

            for item in raw_rows:
                if not isinstance(item, dict):
                    continue
                checked += 1

                if item.get("returned") in (1, "1", True):
                    continue
                if "paid" in item and item.get("paid") in (0, "0", False):
                    continue
                if "is_paid" in item and item.get("is_paid") in (0, "0", False):
                    continue

                raw_inv = (
                    item.get("invoice_id")
                    or item.get("id_i")
                    or item.get("inv")
                    or item.get("id")
                )
                invoice_id = str(raw_inv).strip() if raw_inv not in (None, "") else ""
                if not invoice_id or invoice_id in self._welcomed_invoices:
                    continue

                raw_code = (
                    item.get("unique_code")
                    or item.get("uniquecode")
                    or item.get("code")
                )
                unique_code = str(raw_code).strip() if raw_code not in (None, "") else ""
                if is_real_digiseller_unique_code(unique_code):
                    unique_code = unique_code.upper()
                resolved_unique_code = unique_code or f"INV-{invoice_id}"
                digi_pid = self._extract_sale_product_id(item)

                # Branch 1: sale row carries product_id -> route via DigisellerListing fulfillment_mode
                if digi_pid is not None:
                    async with self._session_factory() as session:
                        listing = await session.scalar(
                            select(DigisellerListing).where(
                                DigisellerListing.digiseller_product_id == digi_pid
                            )
                        )
                        if listing is None:
                            logger.debug(
                                "Sales poller: ignoring sale invoice={} for untracked product_id={}.",
                                invoice_id,
                                digi_pid,
                            )
                            self._remember_processed_invoice(invoice_id)
                            skipped_untracked += 1
                            continue

                        ignored_row = await session.get(
                            SystemSetting, f"AUTO_SYNC_IGNORED:{digi_pid}"
                        )
                        if ignored_row is not None and str(
                            ignored_row.value or ""
                        ).strip().lower() in ("1", "true", "yes"):
                            logger.debug(
                                "Sales poller: ignoring sale invoice={} for AUTO_SYNC_IGNORED partner product_id={}.",
                                invoice_id,
                                digi_pid,
                            )
                            self._remember_processed_invoice(invoice_id)
                            skipped_untracked += 1
                            continue

                        mode = (listing.fulfillment_mode or "on_demand").strip().lower()
                        if mode == "stocked":
                            lot = (
                                await session.get(
                                    InventoryLot, int(listing.inventory_lot_id)
                                )
                                if getattr(listing, "inventory_lot_id", None) is not None
                                else None
                            )
                            has_depleted_lot = getattr(
                                listing, "inventory_lot_id", None
                            ) is not None and (
                                lot is None
                                or int(getattr(lot, "quantity_remaining", 0) or 0) <= 0
                            )
                            raw_stock_attr = getattr(listing, "stock_count", None)
                            has_depleted_stock_attr = (
                                raw_stock_attr is not None and int(raw_stock_attr) <= 0
                            )
                            if not has_depleted_lot and not has_depleted_stock_attr:
                                logger.info(
                                    "Sales poller: stocked listing #{} sale invoice={} uses instant Digiseller codes; skipping manual purchase card.",
                                    digi_pid,
                                    invoice_id,
                                )
                                skipped_stocked += 1
                                continue
                            logger.warning(
                                "Sales poller: stocked listing #{} has 0 remaining stock; routing paid invoice={} through on-demand fulfillment!",
                                digi_pid,
                                invoice_id,
                            )

                        # Active on_demand listing -> idempotent Order check on unique_code OR invoice_id
                        existing_order = await session.scalar(
                            select(Order).where(
                                or_(
                                    Order.unique_code == resolved_unique_code,
                                    Order.invoice_id == invoice_id,
                                )
                            )
                        )
                        if existing_order is not None:
                            if (
                                is_real_digiseller_unique_code(unique_code)
                                and not is_real_digiseller_unique_code(existing_order.unique_code)
                            ):
                                existing_order.unique_code = unique_code
                                await session.flush()
                                if existing_order.status == OrderStatus.delivered.value:
                                    captured_notices.append(
                                        (
                                            existing_order.id,
                                            existing_order.invoice_id,
                                            unique_code,
                                            True,
                                        )
                                    )
                            logger.debug(
                                "Sales poller: Order already exists for invoice={} / unique_code={}; idempotent skip.",
                                invoice_id,
                                resolved_unique_code,
                            )
                            self._remember_processed_invoice(invoice_id)
                            continue

                        if settings.DRY_RUN:
                            logger.warning(
                                "DRY_RUN active — simulating direct Telegram order dispatch for product_id={} invoice={} unique_code={} (no DB Order mutation or external Digiseller chat).",
                                digi_pid,
                                invoice_id,
                                resolved_unique_code,
                            )
                            self._remember_processed_invoice(invoice_id)
                            dry_run_simulated += 1
                            continue

                        sell_price_usd = self._extract_sale_price_usd(item, listing)
                        new_order = Order(
                            invoice_id=invoice_id,
                            unique_code=resolved_unique_code,
                            digiseller_product_id=digi_pid,
                            xbox_product_id=listing.xbox_product_id,
                            sell_price_usd=sell_price_usd,
                            status=OrderStatus.new.value,
                        )
                        session.add(new_order)
                        try:
                            await session.flush()
                        except IntegrityError:
                            await session.rollback()
                            logger.info(
                                "Sales poller: concurrent insert for invoice={}; skipping.",
                                invoice_id,
                            )
                            self._remember_processed_invoice(invoice_id)
                            continue

                        if not is_real_digiseller_unique_code(new_order.unique_code):
                            checked_chat_order_ids.add(new_order.id)
                            captured = await try_capture_unique_code_from_chat(
                                session, new_order, client
                            )
                            if captured is not None:
                                captured_from_chat += 1

                        await dispatch_assisted_order(
                            session,
                            new_order.id,
                            self._bot,
                            chat_id=self._target_admin_id(),
                        )
                        await session.flush()
                        self._remember_processed_invoice(invoice_id)
                        dispatched += 1
                    continue

                # Branch 2: legacy rows omitting product_id -> retain portal redirect compatibility
                setting_key = f"CHAT_WELCOMED:{invoice_id}"
                async with self._session_factory() as session:
                    already_welcomed = await session.get(SystemSetting, setting_key)
                    if already_welcomed is not None:
                        self._remember_processed_invoice(invoice_id)
                        continue

                    existing_order = await session.scalar(
                        select(Order).where(
                            or_(
                                Order.unique_code == resolved_unique_code,
                                Order.invoice_id == invoice_id,
                            )
                        )
                    )
                    if (
                        existing_order is not None
                        and existing_order.status == OrderStatus.delivered.value
                    ):
                        self._remember_processed_invoice(invoice_id)
                        continue

                redeem_url = (
                    f"{portal_base}/redeem?uniquecode={unique_code}"
                    if unique_code
                    else f"{portal_base}/redeem"
                )
                code_ru = f" (ваш unique_code: {unique_code})" if unique_code else ""
                code_en = f" (your unique_code: {unique_code})" if unique_code else ""
                welcome_msg = (
                    "👋 Спасибо за покупку! / Thank you for your purchase!\n\n"
                    f"🇷🇺 Для получения вашего ключа Xbox перейдите на наш портал выдачи{code_ru}:\n"
                    f"👉 {redeem_url}\n\n"
                    f"🇬🇧 To receive your Xbox key, please open our fulfillment portal{code_en}:\n"
                    f"👉 {redeem_url}"
                )

                try:
                    await client.reply_to_chat(invoice_id, welcome_msg)
                except Exception as exc:
                    logger.warning(
                        "Chat redirect worker failed replying to invoice={}: {}",
                        invoice_id,
                        exc,
                    )
                    continue

                async with self._session_factory() as session:
                    row = await session.get(SystemSetting, setting_key)
                    if row is None:
                        session.add(
                            SystemSetting(key=setting_key, value=now_utc.isoformat())
                        )

                self._remember_processed_invoice(invoice_id)
                welcomed += 1

            # Fallback pass: for any open OR recently delivered Order still holding
            # a placeholder unique_code, check order chat for a buyer-pasted 16-char code.
            delivered_cutoff_utc = datetime.now(tz=timezone.utc) - timedelta(days=14)
            async with self._session_factory() as session:
                candidate_orders = (
                    await session.scalars(
                        select(Order)
                        .where(
                            Order.status.in_(
                                [
                                    OrderStatus.new.value,
                                    OrderStatus.awaiting_code.value,
                                    OrderStatus.processing.value,
                                    OrderStatus.delivered.value,
                                ]
                            )
                        )
                        .order_by(Order.id.asc())
                    )
                ).all()
                for open_order in candidate_orders:
                    if (
                        open_order.id in checked_chat_order_ids
                        or is_real_digiseller_unique_code(open_order.unique_code)
                    ):
                        continue
                    if (
                        open_order.status == OrderStatus.delivered.value
                        and open_order.created_at is not None
                    ):
                        created_utc = ensure_utc(open_order.created_at)
                        if created_utc is not None and created_utc < delivered_cutoff_utc:
                            continue
                    captured = await try_capture_unique_code_from_chat(
                        session, open_order, client
                    )
                    if captured is not None:
                        captured_from_chat += 1
                        captured_notices.append(
                            (
                                open_order.id,
                                open_order.invoice_id,
                                captured,
                                open_order.status == OrderStatus.delivered.value,
                            )
                        )

        if captured_notices:
            target_admin = self._target_admin_id()
            for oid, inv_id, code_val, is_delivered in captured_notices:
                masked = f"{code_val[:4]}...{code_val[-4:]}"
                if is_delivered:
                    confirmed_ok, confirm_err = await _try_confirm_delivered_code_in_scheduler(
                        client, code_val
                    )
                    if self._bot is not None and target_admin > 0:
                        notice = (
                            (
                                f"✅ Unique Code captured & order automatically marked Delivered on Digiseller\n"
                                f"• Order: #{oid} (Invoice {inv_id})\n"
                                f"• Code: {masked}"
                            )
                            if confirmed_ok
                            else (
                                f"⚠️ Unique Code captured for delivered Order #{oid} "
                                f"(Invoice {inv_id}: {masked}), but Digiseller delivery confirmation failed: "
                                f"{confirm_err or 'Unknown error'}"
                            )
                        )
                        await send_telegram_text(self._bot, target_admin, notice)
                elif self._bot is not None and target_admin > 0:
                    await send_telegram_text(
                        self._bot,
                        target_admin,
                        f"🔐 Unique Code captured from chat for Order #{oid} "
                        f"(Invoice {inv_id}): {masked} — verified & safe to release key.",
                    )

        return {
            "skipped_panic": False,
            "checked": checked,
            "welcomed": welcomed,
            "dispatched": dispatched,
            "captured_from_chat": captured_from_chat,
            "skipped_stocked": skipped_stocked,
            "skipped_untracked": skipped_untracked,
            "dry_run_simulated": dry_run_simulated,
        }

    def _remember_processed_invoice(self, invoice_id: str) -> None:
        if len(self._welcomed_invoices) > 5000:
            self._welcomed_invoices.clear()
        self._welcomed_invoices.add(invoice_id)
