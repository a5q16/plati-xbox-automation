"""
src/modules/fulfillment_portal/routes.py
========================================
FastAPI routes for Module D (Buyer Fulfillment & Complimentary Bonus Portal).

Endpoints:
  - GET  /health
  - GET  /redeem?uniquecode=...  (bilingual RU/EN HTML, never leaks Xbox key in HTML)
  - GET  /bonus                  (redirects or renders the same bilingual portal view)
  - GET  /api/order-status       (verifies unique_code, idempotent Order creation,
                                  dispatches assisted fulfillment or returns delivered key)
  - POST /api/claim-bonus        (idempotently assigns 1 complimentary Steam bonus key)
  - POST /api/telegram/webhook   (Telegram Bot webhook protected by CRON_SECRET)
  - GET  /api/setup-webhook      (Registers Telegram webhook URL on bot)
  - GET  /api/cron/orders        (Dedicated <3s Sales Poller + Chat unique_code capture)
  - GET  /api/cron/fast          (Step 1: Orders Poller -> Expiry Guard -> Repricer -> Reactivation -> Low-Balance Guard)
  - GET  /api/cron/scan          (Market Scan + Expiry Guard + Deal Cards)
"""

from __future__ import annotations

import asyncio
import hmac
import inspect
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncGenerator, Callable, Optional
from urllib.parse import quote

import httpx
from aiogram.types import Update
from fastapi import APIRouter, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from loguru import logger
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.exceptions import (
    DigisellerAPIError,
    DigisellerPaymentUnverifiedError,
)
from src.db.models import (
    DigisellerListing,
    OpportunityStatus,
    Order,
    OrderStatus,
    SteamBonusKey,
    SystemSetting,
    XboxGame,
)
from src.db.session import get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import (
    DigisellerClient,
    _first_not_none,
    is_real_digiseller_unique_code,
    is_unique_code_delivery_confirmed,
)
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import RepricerService
from src.modules.market_scanner.scanner_service import (
    DEFAULT_MAX_GAMES_PER_CYCLE,
    DEFAULT_SCAN_TIMEOUT_SECONDS,
    SCAN_LOCK_BUSY_MESSAGE,
    _scan_lease_held,
    ScanProgress,
    ScannerService,
    acquire_scan_lease,
    check_and_reactivate_paused_listings,
    check_expiry_and_profit_guard,
    release_scan_lease,
)
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
from src.modules.ms_gifter_worker.assisted_fulfillment import (
    MANUAL_DELIVERED_IN_CHAT,
    dispatch_assisted_order,
)
from src.modules.ms_gifter_worker.outlook_oauth import DRY_RUN_XBOX_GIFT_CODE
from src.modules.telegram_bot._helpers import send_telegram_text
from src.modules.telegram_bot.bot import create_bot_and_dispatcher
from src.modules.telegram_bot.deal_cards import pause_listings_from_alerts
from src.modules.telegram_bot.scheduler import BotScheduler

SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

_DEFAULT_TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"
_default_templates = Jinja2Templates(directory=str(_DEFAULT_TEMPLATES_DIR))

router = APIRouter()


class ClaimBonusRequest(BaseModel):
    """JSON body accepted by ``POST /api/claim-bonus``."""

    uniquecode: str = Field(..., min_length=1, max_length=128)


# ------------------------------------------------------------------ #
#  Request State & Helpers                                             #
# ------------------------------------------------------------------ #


def _get_session_factory(request: Request) -> SessionFactory:
    sf = getattr(request.app.state, "session_factory", None)
    return sf if sf is not None else get_session


def _get_templates(request: Request) -> Jinja2Templates:
    tpl = getattr(request.app.state, "templates", None)
    return tpl if tpl is not None else _default_templates


async def _ensure_db_ready(request: Request) -> None:
    """
    Guarantee DB schema initialization if serverless runtime skipped ASGI lifespan.
    No-op when ``init_db_on_startup`` is False (e.g. isolated unit tests).
    """
    if not getattr(request.app.state, "init_db_on_startup", False):
        return
    if getattr(request.app.state, "_db_initialized", False):
        return
    lock = getattr(request.app.state, "_db_init_lock", None)
    if lock is None:
        lock = asyncio.Lock()
        request.app.state._db_init_lock = lock
    async with lock:
        if not getattr(request.app.state, "_db_initialized", False):
            await init_db()
            request.app.state._db_initialized = True


def _verify_cron_secret_value(provided: Optional[str]) -> bool:
    expected = (settings.CRON_SECRET or "").strip()
    if not expected or not provided:
        return False
    return hmac.compare_digest(provided.strip(), expected)


def _is_authorized_cron_request(request: Request, secret: Optional[str]) -> bool:
    if _verify_cron_secret_value(secret):
        return True
    auth_header = (request.headers.get("authorization") or "").strip()
    if auth_header.lower().startswith("bearer "):
        return _verify_cron_secret_value(auth_header[7:].strip())
    return False


def _resolve_bot_and_dispatcher(request: Request) -> tuple[Any, Any]:
    """Return cached (bot, dp) from app.state or construct them lazily without scheduler."""
    state = request.app.state
    bot = getattr(state, "bot", None)
    dp = getattr(state, "dp", None)
    if bot is not None and dp is not None:
        return bot, dp

    if bot is None and not (settings.TELEGRAM_BOT_TOKEN or "").strip():
        return None, None

    sf = _get_session_factory(request)
    bot_inst, dp_inst = create_bot_and_dispatcher(
        bot=bot,
        session_factory=sf,
        digiseller_client=getattr(state, "digiseller_client", None),
        scanner_service=getattr(state, "scanner_service", None),
        plati_analyzer=getattr(state, "plati_analyzer", None),
        xbox_catalog=getattr(state, "xbox_catalog", None),
        enable_scheduler=False,
    )
    state.bot = bot_inst
    state.dp = dp_inst
    return bot_inst, dp_inst


async def _is_panic_stopped(session: AsyncSession) -> bool:
    setting = await session.get(SystemSetting, "PANIC_STOP")
    return setting is not None and setting.value.strip().lower() == "true"


@asynccontextmanager
async def _resolve_digiseller_client(
    request: Request,
    session_factory: SessionFactory,
) -> AsyncGenerator[DigisellerClient, None]:
    injected = getattr(request.app.state, "digiseller_client", None)
    if injected is not None:
        yield injected
        return

    async def _panic_checker() -> bool:
        async with session_factory() as session:
            return await _is_panic_stopped(session)

    auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
    async with httpx.AsyncClient(timeout=20.0) as http:
        yield DigisellerClient(auth, http, panic_checker=_panic_checker)


def _to_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    try:
        return int(float(str(val).strip()))
    except (TypeError, ValueError):
        return default


def _to_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(str(val).replace(",", ".").strip())
    except (TypeError, ValueError):
        return default


def _normalize_unique_code(raw_code: Optional[str]) -> str:
    cleaned = (raw_code or "").strip()
    if is_real_digiseller_unique_code(cleaned):
        return cleaned.upper()
    return cleaned


def _extract_purchase_metadata(verify_data: dict[str, Any], unique_code: str) -> tuple[int, str, Optional[float]]:
    content = verify_data.get("content") if isinstance(verify_data.get("content"), dict) else {}

    raw_pid = _first_not_none(
        verify_data.get("product_id"),
        verify_data.get("id_goods"),
        content.get("product_id"),
        content.get("id_goods"),
    )
    digiseller_pid = _to_int(raw_pid, default=0)

    raw_invoice = _first_not_none(
        verify_data.get("invoice_id"),
        verify_data.get("inv"),
        verify_data.get("id_i"),
        content.get("invoice_id"),
        content.get("inv"),
        content.get("id_i"),
    )
    invoice_id = str(raw_invoice).strip() if raw_invoice not in (None, "") else f"INV-{unique_code[:24]}"

    raw_amount = _first_not_none(
        verify_data.get("amount_usd"),
        content.get("amount_usd"),
        verify_data.get("amount"),
        verify_data.get("price"),
        content.get("amount"),
        content.get("price"),
    )
    parsed_amount = _to_float(raw_amount, default=-1.0)
    price_usd = parsed_amount if parsed_amount >= 0.0 else None

    return digiseller_pid, invoice_id, price_usd


def _build_digiseller_order_url(invoice_id: Optional[str]) -> Optional[str]:
    """Build the direct Digiseller buyer order page (Chat + Feedback tabs)."""
    inv = (invoice_id or "").strip()
    if not inv or inv == "0":
        return None
    return f"https://digiseller.me/info/buy.asp?id_i={quote(inv, safe='')}"


async def _try_confirm_unique_code_delivery(
    client: Any,
    unique_code: str,
) -> tuple[bool, Optional[str]]:
    """Best-effort non-fatal Digiseller PUT /unique-code/{code}/deliver call."""
    if not is_real_digiseller_unique_code(unique_code):
        return False, "Invalid unique_code format."
    confirm_fn = getattr(client, "confirm_unique_code_delivery", None)
    if not callable(confirm_fn):
        return False, "confirm_unique_code_delivery unavailable."
    clean_code = unique_code.strip().upper()
    try:
        res = confirm_fn(clean_code)
        if inspect.isawaitable(res):
            confirmed = bool(await res)
        elif isinstance(res, bool):
            confirmed = res
        else:
            # Unconfigured plain MagicMock child without AsyncMock/coroutine
            return False, "confirm_unique_code_delivery not awaited."
        if confirmed:
            return True, None
        err_attr = getattr(client, "last_confirm_error", None)
        err_msg = (
            err_attr.strip()
            if isinstance(err_attr, str) and err_attr.strip()
            else "Digiseller returned unconfirmed/error status."
        )
        return False, err_msg
    except Exception as exc:
        logger.warning(
            "Non-fatal confirm_unique_code_delivery failed on /redeem for code={}***: {}",
            clean_code[:6],
            exc,
        )
        return False, str(exc)


async def _build_order_status_payload(
    session: AsyncSession,
    order: Order,
) -> dict[str, Any]:
    game = await session.get(XboxGame, order.xbox_product_id)
    game_title = game.title if game is not None else order.xbox_product_id
    order_url = _build_digiseller_order_url(order.invoice_id)

    if order.status == OrderStatus.delivered.value:
        bonus_key_val: Optional[str] = None
        if order.bonus_steam_key_id is not None:
            bonus_row = await session.get(SteamBonusKey, order.bonus_steam_key_id)
            if bonus_row is not None:
                bonus_key_val = bonus_row.key_value

        delivered_in_chat = (
            (order.delivered_xbox_key or "").strip() == MANUAL_DELIVERED_IN_CHAT
        )
        payload: dict[str, Any] = {
            "status": "delivered",
            "order_id": order.id,
            "invoice_id": order.invoice_id,
            "digiseller_order_url": order_url,
            "game_title": game_title,
            "xbox_key": None if delivered_in_chat else order.delivered_xbox_key,
            "bonus_claimed": order.bonus_steam_key_id is not None,
            "bonus_key": bonus_key_val,
            "dry_run": bool(settings.DRY_RUN),
        }
        if delivered_in_chat:
            payload["delivered_in_chat"] = True
            payload["message_ru"] = "Ваш ключ отправлен напрямую в чат заказа на Digiseller"
            payload["message_en"] = "Your key was delivered directly in Digiseller Order Chat"
        return payload

    if order.status in (
        OrderStatus.new.value,
        OrderStatus.awaiting_code.value,
        OrderStatus.processing.value,
    ):
        return {
            "status": "processing",
            "order_id": order.id,
            "invoice_id": order.invoice_id,
            "digiseller_order_url": order_url,
            "game_title": game_title,
            "message_ru": (
                "Заказ оплачен и находится в обработке. "
                "Оператор готовит ваш ключ — страница обновляется каждые 5 секунд."
            ),
            "message_en": (
                "Your order is paid and being processed. "
                "Our team is preparing your key — this page refreshes every 5 seconds."
            ),
        }

    if order.status == OrderStatus.refunded.value:
        return {
            "status": "refunded",
            "order_id": order.id,
            "invoice_id": order.invoice_id,
            "digiseller_order_url": order_url,
            "game_title": game_title,
            "message_ru": "По данному заказу оформлен возврат средств.",
            "message_en": "This order has been refunded.",
        }

    return {
        "status": order.status,
        "order_id": order.id,
        "invoice_id": order.invoice_id,
        "digiseller_order_url": order_url,
        "game_title": game_title,
        "message_ru": "Заказ передан в ручную обработку. Пожалуйста, напишите нам в чат заказа на Oplata.info.",
        "message_en": "Order requires manual assistance. Please message us in your Oplata.info order chat.",
    }


# ------------------------------------------------------------------ #
#  HTTP Endpoints                                                      #
# ------------------------------------------------------------------ #


@router.get("/health")
async def health(request: Request) -> dict[str, Any]:
    """Return service health, DRY_RUN flag, and PANIC_STOP state."""
    await _ensure_db_ready(request)
    sf = _get_session_factory(request)
    async with sf() as session:
        panic = await _is_panic_stopped(session)
    return {
        "status": "ok",
        "dry_run": bool(settings.DRY_RUN),
        "panic_stop": bool(panic),
    }


async def _sync_order_status_for_unique_code(
    request: Request,
    sf: SessionFactory,
    code: str,
) -> tuple[int, dict[str, Any]]:
    """
    Look up or verify/deduplicate an Order for ``code``.

    1. Fast DB lookup by ``Order.unique_code == code``.
    2. If missing, verify via ``client.verify_unique_code(code)`` to extract ``inv`` + ``id_goods``.
    3. Critical Dedup: check if ``Order`` already exists for ``Order.invoice_id == str(inv)``
       (created earlier by the sales poller with a placeholder ``unique_code``):
       - If found: merge ``Order.unique_code = code`` in place without creating a duplicate
         Order or duplicate Telegram card; if ``delivered``, return the key immediately and
         confirm unique_code delivery on Digiseller if not yet confirmed.
       - If not found: create ``Order`` with real ``unique_code`` + ``invoice_id`` and
         immediately dispatch Telegram Fulfillment Card via ``dispatch_assisted_order``.
    """
    async with sf() as session:
        existing = await session.scalar(select(Order).where(Order.unique_code == code))
        if existing is not None:
            return 200, await _build_order_status_payload(session, existing)

    async with _resolve_digiseller_client(request, sf) as client:
        try:
            verify_data = await client.verify_unique_code(code)
        except DigisellerPaymentUnverifiedError as exc:
            logger.info("Unverified unique_code lookup rejected (402): {}", exc)
            return 402, {
                "status": "unverified",
                "detail": str(exc),
                "message_ru": "Оплата по данному unique_code не подтверждена или код недействителен.",
                "message_en": "Payment for this unique_code is not verified or the code is invalid.",
            }
        except DigisellerAPIError as exc:
            logger.error("Digiseller verify_unique_code API error: {}", exc)
            return 502, {
                "status": "upstream_error",
                "detail": str(exc),
                "message_ru": "Не удалось связаться с Digiseller для проверки оплаты. Попробуйте позже.",
                "message_en": "Failed to verify payment with Digiseller. Please retry shortly.",
            }

        digiseller_pid, invoice_id, verified_price = _extract_purchase_metadata(
            verify_data, code
        )
        needs_digiseller_confirm = (
            is_real_digiseller_unique_code(code)
            and not is_unique_code_delivery_confirmed(verify_data)
        )

        merged_delivered = False
        late_captured_for_delivered = False
        target_order_id: Optional[int] = None
        result_payload: Optional[dict[str, Any]] = None

        async with sf() as session:
            existing_by_inv = await session.scalar(
                select(Order).where(Order.invoice_id == invoice_id).with_for_update()
            )
            if existing_by_inv is not None:
                had_real_before = is_real_digiseller_unique_code(
                    existing_by_inv.unique_code
                )
                if existing_by_inv.unique_code != code:
                    logger.info(
                        "Merged real unique_code onto existing Order #{} (invoice={}) replacing {!r}",
                        existing_by_inv.id,
                        invoice_id,
                        existing_by_inv.unique_code,
                    )
                    existing_by_inv.unique_code = code
                    await session.flush()
                merged_delivered = existing_by_inv.status == OrderStatus.delivered.value
                late_captured_for_delivered = merged_delivered and not had_real_before
                target_order_id = existing_by_inv.id
                result_payload = await _build_order_status_payload(session, existing_by_inv)
            else:
                listing = await session.scalar(
                    select(DigisellerListing).where(
                        DigisellerListing.digiseller_product_id == digiseller_pid
                    )
                )
                if listing is None:
                    logger.warning(
                        "No DigisellerListing found for digiseller_product_id={} (code={}***)",
                        digiseller_pid,
                        code[:6],
                    )
                    return 404, {
                        "status": "listing_not_found",
                        "detail": f"No DigisellerListing configured for product_id={digiseller_pid}.",
                        "message_ru": "Товар не найден в системе выдачи. Обратитесь в поддержку продавца.",
                        "message_en": "Product listing not found in delivery system. Please contact seller support.",
                    }

                sell_price = (
                    verified_price
                    if verified_price is not None and verified_price >= 0.0
                    else float(listing.current_price_usd)
                )
                new_order = Order(
                    invoice_id=invoice_id,
                    unique_code=code,
                    digiseller_product_id=digiseller_pid,
                    xbox_product_id=listing.xbox_product_id,
                    sell_price_usd=sell_price,
                    status=OrderStatus.new.value,
                )
                session.add(new_order)
                try:
                    await session.flush()
                except IntegrityError:
                    await session.rollback()
                    concurrent = await session.scalar(
                        select(Order)
                        .where(
                            (Order.unique_code == code) | (Order.invoice_id == invoice_id)
                        )
                        .with_for_update()
                    )
                    if concurrent is None:
                        raise
                    had_real_before = is_real_digiseller_unique_code(
                        concurrent.unique_code
                    )
                    if (
                        concurrent.unique_code != code
                        and not had_real_before
                    ):
                        concurrent.unique_code = code
                        await session.flush()
                    merged_delivered = concurrent.status == OrderStatus.delivered.value
                    late_captured_for_delivered = merged_delivered and not had_real_before
                    target_order_id = concurrent.id
                    result_payload = await _build_order_status_payload(session, concurrent)
                else:
                    if settings.DRY_RUN:
                        new_order.status = OrderStatus.delivered.value
                        new_order.delivered_xbox_key = DRY_RUN_XBOX_GIFT_CODE
                        await session.flush()
                        logger.info(
                            "[DRY_RUN] Simulated delivery for Order #{} (invoice={})",
                            new_order.id,
                            new_order.invoice_id,
                        )
                    else:
                        bot = getattr(request.app.state, "bot", None)
                        if bot is None:
                            bot, _ = _resolve_bot_and_dispatcher(request)
                        await dispatch_assisted_order(session, new_order.id, bot)
                    result_payload = await _build_order_status_payload(session, new_order)

        if merged_delivered and needs_digiseller_confirm:
            confirmed_ok, confirm_err = await _try_confirm_unique_code_delivery(
                client, code
            )
            if late_captured_for_delivered and target_order_id is not None:
                bot = getattr(request.app.state, "bot", None)
                if bot is None:
                    bot, _ = _resolve_bot_and_dispatcher(request)
                if bot is not None and settings.TELEGRAM_ADMIN_ID > 0:
                    masked_code = f"{code[:4]}...{code[-4:]}"
                    notice = (
                        (
                            f"✅ Unique Code captured & order automatically marked Delivered on Digiseller\n"
                            f"• Order: #{target_order_id} (Invoice {invoice_id})\n"
                            f"• Code: {masked_code}"
                        )
                        if confirmed_ok
                        else (
                            f"⚠️ Unique Code captured for delivered Order #{target_order_id} "
                            f"(Invoice {invoice_id}, {masked_code}), but Digiseller delivery confirmation failed: "
                            f"{confirm_err or 'Unknown error'}"
                        )
                    )
                    try:
                        await send_telegram_text(bot, settings.TELEGRAM_ADMIN_ID, notice)
                    except Exception as exc:
                        logger.warning(
                            "Non-fatal Telegram notification failed after late unique_code capture: {}",
                            exc,
                        )

        assert result_payload is not None
        return 200, result_payload


@router.get("/redeem", response_class=HTMLResponse)
async def redeem_page(
    request: Request,
    uniquecode: Optional[str] = Query(default=None, max_length=128),
) -> HTMLResponse:
    """
    Serve bilingual RU/EN dark-themed fulfillment page.

    Pre-syncs/deduplicates ``uniquecode`` when provided (dispatching immediately
    or merging onto an existing poller-created Order) while NEVER embedding the
    raw Xbox key in server-rendered HTML; the client fetches status dynamically
    from ``GET /api/order-status?uniquecode=...``.
    """
    templates = _get_templates(request)
    clean_code = _normalize_unique_code(uniquecode)
    sf = _get_session_factory(request)
    invoice_id: Optional[str] = None
    digiseller_order_url: Optional[str] = None
    delivered_in_chat = False

    if clean_code and (
        getattr(request.app.state, "digiseller_client", None) is not None
        or settings.DIGISELLER_SELLER_ID > 0
    ):
        try:
            await _ensure_db_ready(request)
            _, synced_payload = await _sync_order_status_for_unique_code(
                request, sf, clean_code
            )
            if isinstance(synced_payload, dict):
                if synced_payload.get("invoice_id"):
                    invoice_id = str(synced_payload["invoice_id"])
                    digiseller_order_url = synced_payload.get(
                        "digiseller_order_url"
                    ) or _build_digiseller_order_url(invoice_id)
                if synced_payload.get("delivered_in_chat"):
                    delivered_in_chat = True
        except Exception as exc:
            logger.warning(
                "Non-fatal pre-sync on /redeem failed for code={}***: {}",
                clean_code[:6],
                exc,
            )

    if clean_code and (not invoice_id or not delivered_in_chat):
        try:
            await _ensure_db_ready(request)
            async with sf() as session:
                order_row = await session.scalar(
                    select(Order).where(Order.unique_code == clean_code)
                )
                if order_row is not None:
                    if not invoice_id:
                        invoice_id = order_row.invoice_id
                        digiseller_order_url = _build_digiseller_order_url(invoice_id)
                    if (
                        order_row.status == OrderStatus.delivered.value
                        and (order_row.delivered_xbox_key or "").strip()
                        == MANUAL_DELIVERED_IN_CHAT
                    ):
                        delivered_in_chat = True
        except Exception as exc:
            logger.debug("Non-fatal /redeem DB invoice lookup skipped: {}", exc)

    return templates.TemplateResponse(
        request=request,
        name="redeem.html",
        context={
            "request": request,
            "uniquecode": clean_code,
            "invoice_id": invoice_id,
            "digiseller_order_url": digiseller_order_url,
            "delivered_in_chat": delivered_in_chat,
        },
    )


@router.get("/bonus", response_class=HTMLResponse)
async def bonus_page(
    request: Request,
    uniquecode: Optional[str] = Query(default=None, max_length=128),
) -> HTMLResponse:
    """Serve the bilingual portal page for complimentary bonus claims."""
    return await redeem_page(request=request, uniquecode=uniquecode)


@router.get("/api/order-status")
async def get_order_status(
    request: Request,
    uniquecode: str = Query(..., min_length=1, max_length=128),
) -> JSONResponse:
    """
    Check or create Order idempotently for ``uniquecode``.

    - Existing delivered Order -> returns key + bonus state.
    - Existing processing/new Order -> returns bilingual processing message.
    - Existing Order matched by ``invoice_id`` (poller placeholder) -> merges
      real ``unique_code`` in place without duplicating Telegram cards.
    - Missing Order -> verifies payment via Digiseller API (HTTP 402 if invalid),
      inserts Order with ``IntegrityError`` idempotency guard, and dispatches
      assisted fulfillment (or returns simulated delivered state in ``DRY_RUN=True``).
    """
    code = _normalize_unique_code(uniquecode)
    if not code:
        return JSONResponse(
            status_code=400,
            content={
                "status": "invalid_request",
                "detail": "uniquecode must not be empty.",
                "message_ru": "Укажите код unique_code.",
                "message_en": "Please provide a valid unique_code.",
            },
        )

    sf = _get_session_factory(request)
    await _ensure_db_ready(request)
    status_code, payload = await _sync_order_status_for_unique_code(request, sf, code)
    return JSONResponse(status_code=status_code, content=payload)


@router.post("/api/claim-bonus")
async def claim_bonus(
    request: Request,
    body: ClaimBonusRequest,
) -> JSONResponse:
    """
    Idempotently assign one complimentary ``SteamBonusKey`` for a delivered order.
    Strict 1-key-per-order guarantee enforced via DB lock + FK, with zero
    review-gating or rating conditions.
    """
    code = _normalize_unique_code(body.uniquecode)
    if not code:
        return JSONResponse(
            status_code=400,
            content={
                "status": "invalid_request",
                "detail": "uniquecode must not be empty.",
                "message_ru": "Укажите код unique_code.",
                "message_en": "Please provide a valid unique_code.",
            },
        )

    sf = _get_session_factory(request)
    await _ensure_db_ready(request)

    async with sf() as session:
        order = await session.scalar(
            select(Order).where(Order.unique_code == code).with_for_update()
        )
        if order is None:
            return JSONResponse(
                status_code=404,
                content={
                    "status": "order_not_found",
                    "detail": "Order not found for this unique_code.",
                    "message_ru": "Заказ с таким unique_code не найден. Сначала получите основной ключ.",
                    "message_en": "Order not found for this unique_code. Please redeem your main key first.",
                },
            )

        if order.status != OrderStatus.delivered.value:
            return JSONResponse(
                status_code=409,
                content={
                    "status": "order_not_delivered",
                    "detail": f"Order status is '{order.status}'; must be 'delivered' before claiming bonus.",
                    "message_ru": "Бонус доступен только после выдачи основного ключа Xbox.",
                    "message_en": "The bonus gift can only be claimed after your Xbox key is delivered.",
                },
            )

        # Idempotent repeat return: strict 1 bonus key per order
        if order.bonus_steam_key_id is not None:
            existing_bonus = await session.get(SteamBonusKey, order.bonus_steam_key_id)
            if existing_bonus is not None:
                return JSONResponse(
                    status_code=200,
                    content={
                        "status": "claimed",
                        "already_claimed": True,
                        "bonus_key": existing_bonus.key_value,
                        "message_ru": "Бонусный Steam-ключ уже выдан для этого заказа:",
                        "message_en": "Bonus Steam key already claimed for this order:",
                    },
                )

        bonus_key = await session.scalar(
            select(SteamBonusKey)
            .where(SteamBonusKey.is_used.is_(False))
            .order_by(SteamBonusKey.id.asc())
            .limit(1)
            .with_for_update()
        )
        if bonus_key is None:
            await session.flush()
            logger.warning("SteamBonusKey inventory exhausted for Order #{}", order.id)
            return JSONResponse(
                status_code=503,
                content={
                    "status": "out_of_stock",
                    "message_ru": "Бонусные Steam-ключи временно закончились. Напишите нам в чат заказа!",
                    "message_en": "Bonus Steam keys are temporarily out of stock. Please message us in order chat!",
                },
            )

        bonus_key.is_used = True
        bonus_key.assigned_order_id = order.id
        order.bonus_steam_key_id = bonus_key.id
        await session.flush()

        return JSONResponse(
            status_code=200,
            content={
                "status": "claimed",
                "already_claimed": False,
                "bonus_key": bonus_key.key_value,
                "message_ru": "Спасибо за покупку! Будем рады вашему честному отзыву. Ваш бонусный Steam-ключ:",
                "message_en": "Thank you for your purchase! We appreciate your honest review. Your bonus Steam key:",
            },
        )


# ------------------------------------------------------------------ #
#  Serverless Telegram Webhook & External Cron Endpoints               #
# ------------------------------------------------------------------ #


@router.post("/api/telegram/webhook")
async def telegram_webhook(request: Request) -> JSONResponse:
    """
    Receive Telegram Bot API updates over HTTPS webhook.
    Verifies ``X-Telegram-Bot-Api-Secret-Token`` matches ``settings.CRON_SECRET``.
    """
    header_secret = request.headers.get("x-telegram-bot-api-secret-token")
    if not _verify_cron_secret_value(header_secret):
        return JSONResponse(
            status_code=401,
            content={"ok": False, "detail": "Unauthorized webhook secret token."},
        )

    await _ensure_db_ready(request)

    try:
        payload = await request.json()
        update = Update.model_validate(payload)
    except Exception as exc:
        logger.warning("Invalid Telegram webhook payload: {}", exc)
        return JSONResponse(
            status_code=400,
            content={"ok": False, "detail": f"Invalid Telegram Update payload: {exc}"},
        )

    bot, dp = _resolve_bot_and_dispatcher(request)
    if bot is None or dp is None:
        return JSONResponse(
            status_code=503,
            content={"ok": False, "detail": "Telegram bot/dispatcher is not configured."},
        )

    await dp.feed_update(bot, update)
    return JSONResponse(status_code=200, content={"ok": True})


@router.get("/api/setup-webhook")
async def setup_telegram_webhook(
    request: Request,
    secret: Optional[str] = Query(default=None),
) -> JSONResponse:
    """Register ``{PORTAL_BASE_URL}/api/telegram/webhook`` with Telegram Bot API."""
    if not _verify_cron_secret_value(secret):
        return JSONResponse(
            status_code=401,
            content={"ok": False, "detail": "Unauthorized setup-webhook secret."},
        )

    bot, _ = _resolve_bot_and_dispatcher(request)
    if bot is None:
        return JSONResponse(
            status_code=503,
            content={"ok": False, "detail": "TELEGRAM_BOT_TOKEN is not configured."},
        )

    portal_base = (
        getattr(request.app.state, "portal_base_url", None) or settings.PORTAL_BASE_URL
    ).strip().rstrip("/")
    if not portal_base.startswith(("http://", "https://")):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "detail": f"Invalid PORTAL_BASE_URL: {portal_base!r}"},
        )

    webhook_url = f"{portal_base}/api/telegram/webhook"
    await bot.set_webhook(webhook_url, secret_token=settings.CRON_SECRET)
    logger.info("Registered Telegram webhook at {}", webhook_url)
    return JSONResponse(status_code=200, content={"ok": True, "webhook_url": webhook_url})


async def _run_fast_sale_expiry_guard(
    *,
    session_factory: SessionFactory,
    digiseller_client: DigisellerClient,
    bot: Any,
    xbox_client: Optional[XboxCatalogClient] = None,
    admin_id: Optional[int] = None,
    now: Optional[datetime] = None,
) -> dict[str, Any]:
    """
    Fast check on active ``DigisellerListing`` joined with ``XboxGame``:
    re-fetches live Xbox US metadata for any listing whose ``sale_end_at`` is
    within ``SALE_EXPIRY_SHUTOFF_MINUTES`` (or already passed), keeps extended
    or safely price-bumped listings live, and pauses only unviable ones.
    """
    stats: dict[str, int] = {
        "checked_listings": 0,
        "live_xbox_rechecked": 0,
        "extended_kept_active": 0,
        "price_bumped_count": 0,
    }
    async with session_factory() as session:
        alerts = await check_expiry_and_profit_guard(
            session,
            now=now,
            check_profit_floor=False,
            xbox_client=xbox_client,
            digiseller_client=digiseller_client,
            stats_out=stats,
        )
        await session.commit()

    paused_pids: list[int] = []
    failed: list[tuple[int, str]] = []
    if alerts:
        paused_pids, failed = await pause_listings_from_alerts(
            session_factory=session_factory,
            digiseller_client=digiseller_client,
            bot=bot,
            alerts=alerts,
            admin_id=admin_id,
        )

    return {
        "checked_listings": stats["checked_listings"],
        "live_xbox_rechecked": stats.get("live_xbox_rechecked", 0),
        "extended_kept_active": stats.get("extended_kept_active", 0),
        "price_bumped_count": stats.get("price_bumped_count", 0),
        "expiring_count": len(alerts),
        "paused_product_ids": paused_pids,
        "failed_product_ids": [pid for pid, _ in failed],
        "remaining_expiring_count": max(
            0, len(alerts) - len(paused_pids) - len(failed)
        ),
    }


@router.get("/api/cron/orders")
async def cron_orders(
    request: Request,
    secret: Optional[str] = Query(default=None),
) -> JSONResponse:
    """
    Lightweight dedicated orders poller endpoint (protected by ``CRON_SECRET`` query
    param or ``Authorization: Bearer`` header).

    Executes ONLY ``BotScheduler.run_chat_redirect_worker()`` (Digiseller sales poller +
    order chat ``unique_code`` auto-capture) in ``< 3 seconds`` with zero interference
    from repricing, expiry pausing, or auto-reactivation.
    """
    if not _is_authorized_cron_request(request, secret):
        return JSONResponse(
            status_code=401,
            content={"status": "unauthorized", "detail": "Invalid or missing CRON_SECRET."},
        )

    await _ensure_db_ready(request)
    sf = _get_session_factory(request)
    bot, _ = _resolve_bot_and_dispatcher(request)
    injected_digi = getattr(request.app.state, "digiseller_client", None)
    managed_http = (
        httpx.AsyncClient(timeout=10.0, follow_redirects=True)
        if injected_digi is None
        else None
    )
    try:
        if injected_digi is not None:
            digi_client = injected_digi
        else:
            assert managed_http is not None

            async def _panic_checker() -> bool:
                async with sf() as session:
                    return await _is_panic_stopped(session)

            auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
            digi_client = DigisellerClient(auth, managed_http, panic_checker=_panic_checker)

        sched = BotScheduler(
            bot,
            session_factory=sf,
            digiseller_client=digi_client,
            admin_id=settings.TELEGRAM_ADMIN_ID,
        )
        try:
            orders_payload = await sched.run_chat_redirect_worker()
        except Exception as exc:
            logger.exception("/api/cron/orders sales poller failed: {}", exc)
            return JSONResponse(
                status_code=200,
                content={
                    "status": "partial_error",
                    "dry_run": bool(settings.DRY_RUN),
                    "chat_redirect": {"error": str(exc)},
                    "errors": [f"chat_redirect: {exc}"],
                },
            )

        return JSONResponse(
            status_code=200,
            content={
                "status": "ok",
                "dry_run": bool(settings.DRY_RUN),
                "chat_redirect": orders_payload,
                "errors": [],
            },
        )
    finally:
        if managed_http is not None:
            await managed_http.aclose()


@router.get("/api/cron/fast")
async def cron_fast(
    request: Request,
    secret: Optional[str] = Query(default=None),
) -> JSONResponse:
    """
    Serverless fast-loop cron endpoint (protected by ``CRON_SECRET`` query param or
    ``Authorization: Bearer`` header). Runs one cycle strictly prioritizing customer orders:
      1. Sales Poller + Chat ``unique_code`` Capture (FIRST — within first <5s!)
      2. Fast DB Sale Expiry Guard (batch-capped <= 6 pauses per tick)
      3. RepricerService
      4. Auto-Reactivation of eligible paused listings (batch-capped <= 4)
      5. 24h Quota Reset & Low-Balance Guard (batch-capped <= 6)
    """
    if not _is_authorized_cron_request(request, secret):
        return JSONResponse(
            status_code=401,
            content={"status": "unauthorized", "detail": "Invalid or missing CRON_SECRET."},
        )

    await _ensure_db_ready(request)
    sf = _get_session_factory(request)
    bot, _ = _resolve_bot_and_dispatcher(request)

    injected_digi = getattr(request.app.state, "digiseller_client", None)
    injected_analyzer = getattr(request.app.state, "plati_analyzer", None)
    injected_xbox = getattr(request.app.state, "xbox_catalog", None)
    repricer_svc = getattr(request.app.state, "repricer_service", None) or RepricerService()

    owns_http = injected_digi is None or injected_analyzer is None or injected_xbox is None
    managed_http = (
        httpx.AsyncClient(timeout=30.0, follow_redirects=True)
        if owns_http
        else None
    )
    try:
        if injected_digi is not None:
            digi_client = injected_digi
        else:
            assert managed_http is not None

            async def _panic_checker() -> bool:
                async with sf() as session:
                    return await _is_panic_stopped(session)

            auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
            digi_client = DigisellerClient(auth, managed_http, panic_checker=_panic_checker)

        if injected_analyzer is not None:
            analyzer = injected_analyzer
        else:
            assert managed_http is not None
            analyzer = PlatiAnalyzer(managed_http)

        if injected_xbox is not None:
            xbox_client = injected_xbox
        else:
            assert managed_http is not None
            xbox_client = XboxCatalogClient(
                managed_http,
                max_retries=1,
                timeout_s=8.0,
            )

        sched = BotScheduler(
            bot,
            session_factory=sf,
            digiseller_client=digi_client,
            plati_analyzer=analyzer,
            repricer_service=repricer_svc,
            admin_id=settings.TELEGRAM_ADMIN_ID,
        )

        errors: list[str] = []

        # STEP 1 (HIGHEST PRIORITY): Poll paid customer sales & capture chat unique_code FIRST!
        try:
            chat_payload = await sched.run_chat_redirect_worker()
        except Exception as exc:
            logger.exception("/api/cron/fast chat_redirect (step 1) failed: {}", exc)
            errors.append(f"chat_redirect: {exc}")
            chat_payload = {"error": str(exc)}

        # STEP 2: Fast Sale Expiry Guard (live Xbox re-check + batch-capped <= 6 pauses)
        try:
            expiry_payload = await _run_fast_sale_expiry_guard(
                session_factory=sf,
                digiseller_client=digi_client,
                bot=bot,
                xbox_client=xbox_client,
                admin_id=settings.TELEGRAM_ADMIN_ID,
            )
        except Exception as exc:
            logger.exception("/api/cron/fast expiry_guard failed: {}", exc)
            errors.append(f"expiry_guard: {exc}")
            expiry_payload = {"error": str(exc)}

        # STEP 3: Competitive Auto-Repricer
        try:
            rep = await sched.run_auto_repricer()
            reprice_payload: dict[str, Any] = {
                "panic_stopped": rep.panic_stopped,
                "checked_count": rep.checked_count,
                "skipped_paused_count": rep.skipped_paused_count,
                "updated_count": rep.updated_count,
                "stop_loss_count": rep.stop_loss_count,
                "notification_suppressed": rep.notification_suppressed,
                "dashboard_edited": rep.dashboard_edited,
                "errors": list(rep.errors),
            }
        except Exception as exc:
            logger.exception("/api/cron/fast repricer failed: {}", exc)
            errors.append(f"reprice: {exc}")
            reprice_payload = {"error": str(exc)}

        # STEP 4: Auto-Reactivation of eligible paused listings
        try:
            async with sf() as session:
                reactivation_payload = await check_and_reactivate_paused_listings(
                    session,
                    digi_client,
                    xbox_client,
                    bot,
                    admin_id=settings.TELEGRAM_ADMIN_ID,
                    batch_cap=4,
                    time_budget_seconds=25.0,
                )
        except Exception as exc:
            logger.exception("/api/cron/fast auto_reactivation failed: {}", exc)
            errors.append(f"auto_reactivation: {exc}")
            reactivation_payload = {"error": str(exc)}

        # STEP 5: 24h Quota Reset & Low-Balance Guard
        try:
            maint_payload = await sched.run_quota_reset_and_low_balance_guard()
        except Exception as exc:
            logger.exception("/api/cron/fast quota/low-balance guard failed: {}", exc)
            errors.append(f"quota_and_low_balance: {exc}")
            maint_payload = {"error": str(exc)}

        return JSONResponse(
            status_code=200,
            content={
                "status": "partial_error" if errors else "ok",
                "dry_run": bool(settings.DRY_RUN),
                "chat_redirect": chat_payload,
                "expiry_guard": expiry_payload,
                "reprice": reprice_payload,
                "auto_reactivation": reactivation_payload,
                "quota_and_low_balance": maint_payload,
                "errors": errors,
            },
        )
    finally:
        if managed_http is not None:
            await managed_http.aclose()


@router.get("/api/cron/scan")
async def cron_scan(
    request: Request,
    secret: Optional[str] = Query(default=None),
) -> JSONResponse:
    """
    Serverless market-scan cron endpoint (protected by ``CRON_SECRET`` query param or
    ``Authorization: Bearer`` header). Runs one full ``ScannerService`` cycle +
    ``Expiry Guard`` and sends any new Deal Cards to admin.
    """
    if not _is_authorized_cron_request(request, secret):
        return JSONResponse(
            status_code=401,
            content={"status": "unauthorized", "detail": "Invalid or missing CRON_SECRET."},
        )

    await _ensure_db_ready(request)
    sf = _get_session_factory(request)
    if not await acquire_scan_lease(sf):
        return JSONResponse(
            status_code=200,
            content={
                "status": "busy",
                "dry_run": bool(settings.DRY_RUN),
                "detail": SCAN_LOCK_BUSY_MESSAGE,
            },
        )

    bot, _ = _resolve_bot_and_dispatcher(request)

    injected_digi = getattr(request.app.state, "digiseller_client", None)
    injected_scanner = getattr(request.app.state, "scanner_service", None)
    injected_analyzer = getattr(request.app.state, "plati_analyzer", None)
    scan_limit = (
        getattr(request.app.state, "serverless_scan_limit", None)
        or DEFAULT_MAX_GAMES_PER_CYCLE
    )

    owns_http = (
        injected_digi is None
        or injected_scanner is None
        or injected_analyzer is None
    )
    managed_http: Optional[httpx.AsyncClient] = None
    token = _scan_lease_held.set(True)
    try:
        managed_http = (
            httpx.AsyncClient(timeout=30.0, follow_redirects=True)
            if owns_http
            else None
        )
        if injected_digi is not None:
            digi_client = injected_digi
        else:
            assert managed_http is not None

            async def _panic_checker() -> bool:
                async with sf() as session:
                    return await _is_panic_stopped(session)

            auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
            digi_client = DigisellerClient(auth, managed_http, panic_checker=_panic_checker)

        if injected_analyzer is not None:
            analyzer = injected_analyzer
        else:
            assert managed_http is not None
            analyzer = PlatiAnalyzer(managed_http)

        if injected_scanner is not None:
            scanner = injected_scanner
        else:
            assert managed_http is not None
            scanner = ScannerService(
                xbox_catalog=XboxCatalogClient(
                    managed_http,
                    max_items_per_list=60,
                    max_retries=1,
                    timeout_s=8.0,
                ),
                plati_analyzer=analyzer,
                max_games_per_cycle=scan_limit,
                catalog_deals_only=True,
                catalog_max_items=60,
            )

        sched = BotScheduler(
            bot,
            session_factory=sf,
            digiseller_client=digi_client,
            scanner_service=scanner,
            plati_analyzer=analyzer,
            admin_id=settings.TELEGRAM_ADMIN_ID,
        )
        try:
            scan_res = await asyncio.wait_for(
                sched.run_market_scan_and_expiry_guard(),
                timeout=DEFAULT_SCAN_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError as exc:
            exc_prog = getattr(exc, "progress", None)
            scanner_prog = getattr(scanner, "last_progress", None)
            timeout_prog = (
                exc_prog
                if isinstance(exc_prog, ScanProgress)
                else (scanner_prog if isinstance(scanner_prog, ScanProgress) else None)
            )
            detail = (
                f"Scan exceeded {int(DEFAULT_SCAN_TIMEOUT_SECONDS)}s timeout ({timeout_prog.format_timeout_detail()})."
                if timeout_prog is not None
                else f"Scan exceeded {int(DEFAULT_SCAN_TIMEOUT_SECONDS)}s timeout."
            )
            logger.warning("/api/cron/scan timed out: {}", detail)
            payload: dict[str, Any] = {
                "status": "timeout",
                "dry_run": bool(settings.DRY_RUN),
                "detail": detail,
            }
            if timeout_prog is not None:
                payload["current_step"] = timeout_prog.current_step
                payload["step_elapsed_seconds"] = timeout_prog.current_step_elapsed_seconds
                payload["total_elapsed_seconds"] = timeout_prog.total_elapsed_seconds
                payload["step_timings"] = dict(timeout_prog.step_timings)
            return JSONResponse(status_code=200, content=payload)

        pending_count = sum(
            1
            for opp in scan_res.opportunities
            if opp.status == OpportunityStatus.pending_approval.value
        )
        return JSONResponse(
            status_code=200,
            content={
                "status": "ok",
                "dry_run": bool(settings.DRY_RUN),
                "panic_stopped": scan_res.panic_stopped,
                "games_scanned": scan_res.games_scanned,
                "games_upserted": scan_res.games_upserted,
                "games_evaluated": getattr(scan_res, "games_evaluated", 0),
                "elapsed_seconds": getattr(scan_res, "elapsed_seconds", 0.0),
                "opportunities_count": len(scan_res.opportunities),
                "pending_deal_cards": pending_count,
                "paused_listings_count": len(scan_res.listings_to_pause),
            },
        )
    finally:
        _scan_lease_held.reset(token)
        try:
            await release_scan_lease(sf)
        except Exception as exc:
            logger.warning("Failed releasing SCAN_LOCK_UNTIL after /api/cron/scan: {}", exc)
        if managed_http is not None:
            await managed_http.aclose()
