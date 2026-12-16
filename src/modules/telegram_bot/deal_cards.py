"""
src/modules/telegram_bot/deal_cards.py
======================================
Deal Approval Cards, inline keyboard callbacks, custom price FSM flow, and
Digiseller publishing / pause alert helpers for Module C (CONTRACTS.md §5 & §10).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
import inspect
import json
import re
import time
from typing import Any, Optional, Sequence
from urllib.parse import quote

import httpx
from aiogram import F, Router
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.filters import Command, CommandObject, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.methods import SendPhoto
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from loguru import logger
from sqlalchemy import select

from src.core.config import settings
from src.core.exceptions import DigisellerAPIError, PanicStopError
from src.core.ops_log import record_ops_activity_with_factory
from src.core.pricing import calculate_min_sell_price, calculate_net_profit
from src.core.schemas import CompetitorListing, ListingPauseAlert, XboxGameData, XboxGameInfo
from src.db.models import (
    DigisellerListing,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.digiseller_client.listing_generator import (
    COVER_BADGES,
    _strip_platform_noise,
    generate_cover_image,
    generate_listing_copy,
)
from src.modules.market_scanner._editions import (
    normalize_title_punctuation,
    strip_edition_markers,
)
from src.modules.market_scanner.repricer import (
    PLATI_COMP_CACHE_PREFIX,
    calculate_breakeven_sell_price,
    compute_tiered_floor_price,
    dump_competitor_id_list,
    listing_floor_key,
    parse_competitor_id_list,
)
from src.modules.market_scanner.scanner_service import (
    pace_bulk_status_call,
    save_listing_pause_reason,
)
from src.modules.telegram_bot._helpers import (
    SessionFactory,
    ensure_utc,
    is_panic_stopped,
    resolve_digiseller_client,
    resolve_runtime_setting,
    resolve_session_factory,
    send_telegram_text,
)
from src.modules.telegram_bot.guards import AdminOnlyFilter

_TWO_DP = Decimal("0.01")
DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID = 20887
DEFAULT_DIGISELLER_CATEGORY_ID = DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID
DEFAULT_DIGISELLER_CATEGORY_NAME = "Activation keys > Games > Miscellaneous"
IGNORE_DAYS = 7

_PLATI_CATEGORIES_TREE_URL = "https://api.digiseller.ru/api/dictionary/platforms/categories/plati"
_PLATI_PRODUCT_DATA_URL = "https://api.digiseller.ru/api/products/{product_id}/data"
_PLATI_CATEGORY_CACHE_TTL_SECONDS = 3600.0
_PLATI_CATEGORY_CACHE: dict[str, Any] = {"ts": 0.0, "tree": []}

PUBLISH_DRAFT_PREFIX = "PUBLISH_DRAFT:"
PUBLISH_DRAFT_TTL_SECONDS = 86400  # 24 hours
ADMIN_DRAFT_EDIT_PREFIX = "ADMIN_DRAFT_EDIT:"
ADMIN_DRAFT_EDIT_TTL_SECONDS = 3600  # 1 hour
PUBLISH_CREATED_PID_PREFIX = "PUBLISH_CREATED_PID:"
_ADMIN_MANUAL_CODE_PREFIX = "ADMIN_MANUAL_CODE:"
_ADMIN_CHAT_REPLY_PREFIX = "ADMIN_CHAT_REPLY:"
DIGISELLER_CREATE_INDEX_WAIT_SECONDS = 1.5
DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS = 2.0


def _is_product_not_found_error(exc: Exception) -> bool:
    """Return True when Digiseller returns ``product-0`` / Product not found indexing lag."""
    msg = str(exc or "").lower()
    return (
        "product-0" in msg
        or "product not found" in msg
        or "товар не найден" in msg
    )


async def _verify_digiseller_product_exists(client: Any, product_id: int) -> bool:
    """
    Verify a cached ``PUBLISH_CREATED_PID`` still exists on Digiseller before reusing it.
    If neither lookup method returns an explicit dict response or raises (e.g. unconfigured
    test mocks), treat as unprobed and return True so idempotent retries reuse the ID.
    """
    if product_id <= 0:
        return False

    saw_live_probe = False
    get_data_fn = getattr(client, "get_product_data", None)
    if callable(get_data_fn):
        try:
            maybe_data = get_data_fn(product_id)
            if inspect.isawaitable(maybe_data):
                payload = await maybe_data
                if isinstance(payload, dict):
                    saw_live_probe = True
                    retval = payload.get("retval")
                    prod = (
                        payload.get("product")
                        if isinstance(payload.get("product"), dict)
                        else payload
                    )
                    has_info = isinstance(prod, dict) and bool(
                        prod.get("name") or prod.get("title") or prod.get("id")
                    )
                    if (retval is None or str(retval) == "0") and has_info:
                        return True
        except Exception as exc:
            saw_live_probe = True
            logger.debug(
                "Cached Digiseller product_id={} get_product_data probe failed: {}",
                product_id,
                exc,
            )

    get_bulk_fn = getattr(client, "get_bulk_products_info", None)
    if callable(get_bulk_fn):
        try:
            maybe_bulk = get_bulk_fn([int(product_id)])
            if inspect.isawaitable(maybe_bulk):
                bulk_map = await maybe_bulk
                if isinstance(bulk_map, dict):
                    saw_live_probe = True
                    return int(product_id) in bulk_map
        except Exception as exc:
            saw_live_probe = True
            logger.debug(
                "Cached Digiseller product_id={} get_bulk_products_info probe failed: {}",
                product_id,
                exc,
            )
            return False

    return not saw_live_probe


async def _call_with_product0_retry(
    action_name: str,
    fn: Any,
    *args: Any,
    _max_retries: int = 1,
    **kwargs: Any,
) -> Any:
    """Invoke a Digiseller follow-up call, retrying on ``product-0`` indexing lag."""
    attempt = 0
    while True:
        try:
            res = fn(*args, **kwargs)
            if inspect.isawaitable(res):
                return await res
            return res
        except PanicStopError:
            raise
        except Exception as exc:
            if attempt >= _max_retries or not _is_product_not_found_error(exc):
                raise
            attempt += 1
            logger.warning(
                "{} hit Digiseller product-0 / indexing lag ({}); retrying ({}/{}) after {:.1f}s...",
                action_name,
                exc,
                attempt,
                _max_retries,
                DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS,
            )
            await asyncio.sleep(DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS)


def _resolve_portal_url() -> str:
    """Resolve buyer fulfillment portal URL strictly from settings.PORTAL_BASE_URL."""
    portal_url = (getattr(settings, "PORTAL_BASE_URL", None) or "").strip().strip("'\"")
    if not portal_url:
        logger.warning("settings.PORTAL_BASE_URL is empty; falling back to http://localhost:8000")
        return "http://localhost:8000"
    if not portal_url.lower().startswith(("http://", "https://")) and "://" not in portal_url:
        portal_url = f"https://{portal_url.lstrip('/')}"
    portal_url = portal_url.rstrip("/")
    if "example.com" in portal_url.lower():
        logger.warning(
            "PORTAL_BASE_URL ({}) still contains 'example.com' placeholder! "
            "Update .env before live publishing.",
            portal_url,
        )
    return portal_url


def _build_delivery_form_url(portal_url: str) -> str:
    """Ensure configure_delivery_form address always has HTTP(S) scheme and /redeem path."""
    clean = (portal_url or "").strip().strip("'\"").rstrip("/")
    if not clean:
        clean = _resolve_portal_url()
    if not clean.lower().startswith(("http://", "https://")) and "://" not in clean:
        clean = f"https://{clean.lstrip('/')}"
    if clean.lower().endswith("/redeem"):
        return clean
    return f"{clean}/redeem"


def _extract_actor_uid(obj: Any) -> Optional[int]:
    from_user = getattr(obj, "from_user", None)
    uid = getattr(from_user, "id", None) if from_user is not None else None
    if isinstance(uid, int) and uid > 0:
        return uid
    if settings.TELEGRAM_ADMIN_ID > 0:
        return int(settings.TELEGRAM_ADMIN_ID)
    return None


async def _upsert_setting_json(
    session: Any,
    key: str,
    payload: dict[str, Any],
) -> None:
    raw = json.dumps(payload, ensure_ascii=False)
    row = await session.get(SystemSetting, key)
    if row is None:
        session.add(SystemSetting(key=key, value=raw))
    else:
        row.value = raw


async def _load_setting_json(
    session: Any,
    key: str,
) -> Optional[dict[str, Any]]:
    row = await session.get(SystemSetting, key)
    if row is None or not row.value:
        return None
    try:
        data = json.loads(row.value)
    except Exception:
        await session.delete(row)
        return None
    if not isinstance(data, dict):
        await session.delete(row)
        return None
    expires_at = float(data.get("expires_at") or 0.0)
    if expires_at > 0 and expires_at < time.time():
        await session.delete(row)
        return None
    return data


async def _delete_setting(session: Any, key: str) -> None:
    row = await session.get(SystemSetting, key)
    if row is not None:
        await session.delete(row)


async def _save_publish_draft(
    session: Any,
    opp_id: int,
    draft_data: dict[str, Any],
) -> None:
    payload = dict(draft_data)
    payload["opp_id"] = int(opp_id)
    payload["expires_at"] = time.time() + PUBLISH_DRAFT_TTL_SECONDS
    await _upsert_setting_json(session, f"{PUBLISH_DRAFT_PREFIX}{opp_id}", payload)


async def _load_publish_draft(
    session: Any,
    opp_id: int,
) -> Optional[dict[str, Any]]:
    data = await _load_setting_json(session, f"{PUBLISH_DRAFT_PREFIX}{opp_id}")
    if data is not None and data.get("opp_id") == opp_id:
        return data
    return None


async def _save_admin_draft_edit(
    session: Any,
    admin_id: Optional[int],
    opp_id: int,
    action: str,
) -> None:
    if admin_id is None:
        return
    await _upsert_setting_json(
        session,
        f"{ADMIN_DRAFT_EDIT_PREFIX}{admin_id}",
        {
            "opp_id": int(opp_id),
            "action": action,
            "expires_at": time.time() + ADMIN_DRAFT_EDIT_TTL_SECONDS,
        },
    )
    await _delete_setting(session, f"{_ADMIN_MANUAL_CODE_PREFIX}{admin_id}")
    await _delete_setting(session, f"{_ADMIN_CHAT_REPLY_PREFIX}{admin_id}")


async def _load_admin_draft_edit(
    session: Any,
    admin_id: Optional[int],
) -> Optional[dict[str, Any]]:
    if admin_id is None:
        return None
    return await _load_setting_json(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{admin_id}")


def _portal_example_warning(portal_url: str) -> Optional[str]:
    if "example.com" in (portal_url or "").lower():
        return (
            f"⚠️ WARNING | تحذير: PORTAL_BASE_URL ({portal_url}) still contains 'example.com'! "
            "Update PORTAL_BASE_URL in .env before live publishing."
        )
    return None


class DealEditStates(StatesGroup):
    """FSM states for custom sell-price editing on a Deal Card."""

    waiting_for_custom_price = State()
    confirm_custom_price = State()


class DealDraftStates(StatesGroup):
    """FSM states for 2-step Draft Preview and editing before publishing to Plati."""

    reviewing = State()
    waiting_for_price = State()
    waiting_for_title = State()
    waiting_for_description = State()


# ------------------------------------------------------------------ #
#  Formatting & Keyboard Builders                                      #
# ------------------------------------------------------------------ #


def _d2(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _format_rate_str(rate: Decimal) -> str:
    return f"{rate:.4f}".rstrip("0").rstrip(".")


def _format_fee_pct_label(fee_pct: Decimal) -> str:
    pct = (fee_pct * Decimal("100")).quantize(_TWO_DP, rounding=ROUND_HALF_UP)
    return f"{pct}".rstrip("0").rstrip(".")


def _resolve_xbox_cost(game: XboxGame | XboxGameInfo) -> Decimal:
    is_sale = bool(getattr(game, "is_on_sale", False))
    sale_price = getattr(game, "us_sale_price_usd", None)
    if is_sale and sale_price is not None:
        return _d2(sale_price)
    return _d2(getattr(game, "us_list_price_usd"))


def _format_sale_countdown(sale_end_at: Optional[datetime], now_utc: datetime) -> str:
    end_utc = ensure_utc(sale_end_at)
    if end_utc is None:
        return "Unknown (no active sale end UTC)"

    stamp = end_utc.strftime("%Y-%m-%d %H:%M UTC")
    delta_s = int((end_utc - now_utc).total_seconds())
    if delta_s <= 0:
        return f"{stamp} (EXPIRED)"

    days, rem = divmod(delta_s, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = rem // 60
    if days > 0:
        countdown = f"{days}d {hours}h {minutes}m left"
    else:
        countdown = f"{hours}h {minutes}m left"
    return f"{stamp} (⏳ {countdown})"


def build_xbox_store_url(product_id: str) -> str:
    """Build direct Xbox US Store link for manual admin inspection."""
    return f"https://www.xbox.com/en-US/games/store/-/{quote(product_id.strip(), safe='')}"


def build_plati_item_url(product_id: str | int) -> str:
    """Build direct Plati.market item link."""
    return f"https://plati.market/itm/{quote(str(product_id).strip(), safe='')}"


def build_plati_search_url(title: str) -> str:
    """Build URL-encoded Plati.market search link for a game title."""
    return f"https://plati.market/search/{quote(title.strip(), safe='')}"


def build_deal_card_keyboard(opp_id: int) -> InlineKeyboardMarkup:
    """Build the 4-action inline keyboard for a Deal Approval Card."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="👁️ معاينة وتعديل قبل النشر",
                    callback_data=f"preview:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="✏️ تعديل السعر",
                    callback_data=f"edit_price:{opp_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="⏳ تجاهل 7 أيام",
                    callback_data=f"ignore7d:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="❌ رفض",
                    callback_data=f"reject:{opp_id}",
                ),
            ],
        ]
    )


def build_evidence_card_keyboard(opp_id: int) -> InlineKeyboardMarkup:
    """Build the Winner Finder Evidence Card inline keyboard with 1-tap Quick Publish."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⚡ نشر فوري",
                    callback_data=f"quick_pub:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="👁️ معاينة قبل النشر",
                    callback_data=f"preview:{opp_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="✏️ تعديل السعر",
                    callback_data=f"edit_price:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="⏳ تجاهل 7 أيام",
                    callback_data=f"ignore7d:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="❌ رفض",
                    callback_data=f"reject:{opp_id}",
                ),
            ],
        ]
    )


def build_draft_preview_keyboard(opp_id: int) -> InlineKeyboardMarkup:
    """Build the 5-action inline keyboard for a Pre-Publish Draft Preview."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🚀 تأكيد النشر الآن",
                    callback_data=f"confirm_pub:{opp_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="💰 تعديل السعر",
                    callback_data=f"draft_edit_price:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="📝 تعديل العنوان",
                    callback_data=f"draft_edit_title:{opp_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="📄 تعديل الوصف",
                    callback_data=f"draft_edit_desc:{opp_id}",
                ),
                InlineKeyboardButton(
                    text="❌ إلغاء",
                    callback_data=f"draft_cancel:{opp_id}",
                ),
            ],
        ]
    )


def build_price_confirm_keyboard(
    opp_id: int,
    custom_price_usd: Decimal,
) -> InlineKeyboardMarkup:
    """Build confirmation inline keyboard after custom sell-price calculation."""
    price_str = f"{_d2(custom_price_usd):.2f}"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ تأكيد النشر | Confirm Publish",
                    callback_data=f"confirm_price:{opp_id}:{price_str}",
                ),
                InlineKeyboardButton(
                    text="✏️ تعديل السعر",
                    callback_data=f"edit_price:{opp_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="❌ إلغاء",
                    callback_data=f"cancel_edit:{opp_id}",
                ),
            ],
        ]
    )


def format_competitor_ladder(competitors: list[CompetitorListing]) -> str:
    """Format top-3 Plati Xbox key competitors as ``#1: $X.XX (Seller, N sales) | #2: ...``."""
    ladder_parts: list[str] = []
    for rank, comp in enumerate(competitors[:3], start=1):
        comp_price = _d2(comp.price_usd)
        if rank == 1:
            seller = (comp.seller_name or "").strip() or "?"
            sales = int(comp.sales_count or 0)
            ladder_parts.append(f"#{rank}: ${comp_price:.2f} ({seller}, {sales} sales)")
        else:
            ladder_parts.append(f"#{rank}: ${comp_price:.2f}")
    return " | ".join(ladder_parts)


def format_deal_card(
    opportunity: MarketOpportunity,
    game: XboxGame | XboxGameInfo,
    *,
    now: Optional[datetime] = None,
    top_competitors: Optional[list[CompetitorListing]] = None,
) -> str:
    """
    Format an arbitrage Deal Card showing Xbox cost, UTC sale countdown,
    effective funding rate, net cost, Plati competitor stats, suggested sell
    price, and expected net profit after 5% WMT/Digiseller fees.

    ``top_competitors`` is an optional ordered list (cheapest first) of the top
    3 valid Plati Xbox key competitors so the admin can verify the full price
    ladder before publishing.
    """
    now_utc = ensure_utc(now) or datetime.now(tz=timezone.utc)
    title = getattr(game, "title", "Unknown Xbox Game")
    edition = getattr(game, "edition", None) or "Standard"
    product_id = getattr(game, "product_id", None) or opportunity.xbox_product_id

    xbox_us_price = _resolve_xbox_cost(game)
    list_price = _d2(getattr(game, "us_list_price_usd"))
    is_on_sale = bool(getattr(game, "is_on_sale", False))
    price_line = f"${xbox_us_price:.2f}"
    if is_on_sale and list_price > xbox_us_price:
        price_line = f"${xbox_us_price:.2f} (List: ${list_price:.2f})"

    sale_countdown = _format_sale_countdown(getattr(game, "sale_end_at", None), now_utc)

    funding_rate = Decimal(str(opportunity.effective_funding_rate))
    net_cost_usd = _d2(xbox_us_price * funding_rate)

    competitor_price = _d2(opportunity.lowest_plati_key_price_usd)
    sales_count = (
        opportunity.competitor_sales_count
        if opportunity.competitor_sales_count is not None
        else 0
    )
    suggested_sell = _d2(opportunity.suggested_sell_price_usd)

    if opportunity.expected_net_profit_usd is not None:
        expected_profit = _d2(opportunity.expected_net_profit_usd)
    else:
        expected_profit = calculate_net_profit(
            sell_price_usd=suggested_sell,
            xbox_us_price_usd=xbox_us_price,
            funding_rate=funding_rate,
            total_fee_pct=settings.total_fee_decimal,
        )

    # Build top-3 competitor price ladder for admin verification
    resolved_competitors = (
        top_competitors
        if top_competitors is not None
        else getattr(opportunity, "_top_competitors", None)
    )
    if resolved_competitors:
        competitors_line = format_competitor_ladder(resolved_competitors)
    else:
        competitors_line = f"${competitor_price:.2f} | Sales Count: {sales_count}"

    fee_label = _format_fee_pct_label(settings.total_fee_decimal)
    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    opp_label = f"#{opportunity.id}" if opportunity.id is not None else ""

    xbox_url = build_xbox_store_url(str(product_id))
    search_url = build_plati_search_url(str(title))
    comp_id_raw = getattr(opportunity, "competitor_product_id", None)
    comp_id = str(comp_id_raw).strip() if comp_id_raw is not None else ""

    link_lines = [f"• Xbox US Store: {xbox_url}"]
    if comp_id:
        link_lines.append(f"• Lowest Plati Competitor: {build_plati_item_url(comp_id)}")
    link_lines.append(f"• Plati Search: {search_url}")
    links_block = "\n".join(link_lines)

    return (
        f"🎯 Deal Opportunity {opp_label}{mode_tag} | فرصة ربح جديدة\n"
        f"🎮 {title} | Edition: {edition}\n"
        f"🆔 Xbox Store ID: {product_id}\n\n"
        f"💵 Xbox US Price: {price_line}\n"
        f"⏰ Sale End UTC: {sale_countdown}\n"
        f"💳 Effective Funding Rate: {_format_rate_str(funding_rate)} | Your Net Cost: ${net_cost_usd:.2f}\n"
        f"🏷 Top Plati Competitors: {competitors_line}\n"
        f"💰 Suggested Sell Price: ${suggested_sell:.2f}\n"
        f"📈 Expected Net Profit: ${expected_profit:.2f} (after {fee_label}% WMT/Digiseller fees)\n\n"
        f"🔗 Inspection Links | روابط الفحص اليدوي:\n"
        f"{links_block}"
    )


async def send_deal_card(
    bot: Any,
    opportunity: MarketOpportunity,
    game: XboxGame | XboxGameInfo,
    *,
    chat_id: Optional[int] = None,
    now: Optional[datetime] = None,
    top_competitors: Optional[list[CompetitorListing]] = None,
) -> Any:
    """Send an inline-keyboard Deal Approval Card to the admin on Telegram."""
    target_chat_id = chat_id if chat_id is not None else settings.TELEGRAM_ADMIN_ID
    if target_chat_id <= 0:
        logger.warning("Skipping send_deal_card: TELEGRAM_ADMIN_ID is not configured.")
        return None

    text = format_deal_card(opportunity, game, now=now, top_competitors=top_competitors)
    keyboard = build_deal_card_keyboard(int(opportunity.id))
    if settings.DRY_RUN:
        logger.info(
            "[DRY_RUN] Sending deal card preview opp_id={} product_id={} to admin={}",
            opportunity.id,
            opportunity.xbox_product_id,
            target_chat_id,
        )
    return await send_telegram_text(bot, target_chat_id, text, reply_markup=keyboard)


# ------------------------------------------------------------------ #
#  Shared Callback / Alert Helpers                                     #
# ------------------------------------------------------------------ #


async def _safe_answer_callback(
    callback: CallbackQuery,
    text: Optional[str] = None,
    *,
    show_alert: bool = False,
    bot: Any = None,
) -> None:
    if getattr(callback, "bot", None) is None and bot is None:
        return
    try:
        await callback.answer(text=text, show_alert=show_alert)
    except Exception as exc:
        logger.debug("Ignoring callback.answer failure: {}", exc)


async def _reply_callback(
    callback: CallbackQuery,
    text: str,
    *,
    bot: Any = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    admin_id: Optional[int] = None,
) -> None:
    msg = getattr(callback, "message", None)
    if (
        msg is not None
        and hasattr(msg, "answer")
        and getattr(msg, "bot", None) is not None
        and len(text) <= 3800
    ):
        await msg.answer(text, reply_markup=reply_markup)
        return

    bot_obj = bot or getattr(callback, "bot", None)
    if msg is not None and getattr(msg, "chat", None) is not None:
        chat_id = int(msg.chat.id)
    elif getattr(callback, "from_user", None) is not None:
        chat_id = int(callback.from_user.id)
    else:
        chat_id = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID

    if bot_obj is not None:
        await send_telegram_text(bot_obj, chat_id, text, reply_markup=reply_markup)


def _parse_opp_id_from_callback(data: Optional[str], prefix: str) -> Optional[int]:
    if not data or not data.startswith(prefix):
        return None
    raw = data[len(prefix) :].split(":", 1)[0].strip()
    try:
        opp_id = int(raw)
        return opp_id if opp_id > 0 else None
    except ValueError:
        return None


def _build_game_data(game: XboxGame) -> XboxGameData:
    return XboxGameData(
        product_id=game.product_id,
        title=game.title,
        edition=game.edition,
        us_list_price_usd=Decimal(str(game.us_list_price_usd)),
        us_sale_price_usd=(
            Decimal(str(game.us_sale_price_usd))
            if game.us_sale_price_usd is not None
            else None
        ),
        is_on_sale=bool(game.is_on_sale),
        sale_end_at=ensure_utc(game.sale_end_at),
        cover_image_url=game.cover_image_url,
        is_giftable=True,
    )


_CATEGORY_WORD_RE = re.compile(r"[a-z0-9а-яё]+", re.IGNORECASE)
_CATEGORY_ROMAN_TO_DIGIT = {
    "i": "1",
    "ii": "2",
    "iii": "3",
    "iv": "4",
    "v": "5",
    "vi": "6",
    "vii": "7",
    "viii": "8",
    "ix": "9",
    "x": "10",
}
_CATEGORY_DIGIT_TO_ROMAN = {v: k for k, v in _CATEGORY_ROMAN_TO_DIGIT.items()}
_CATEGORY_STOPWORDS = frozenset(
    {
        "the",
        "a",
        "an",
        "of",
        "and",
        "or",
        "for",
        "in",
        "on",
        "to",
        "with",
        "edition",
        "saga",
        "bundle",
        "collection",
        "complete",
        "remastered",
        "enhanced",
        "definitive",
        "standard",
        "standart",
        "ultimate",
        "deluxe",
        "gold",
        "ultra",
        "premium",
        "goty",
        "game",
        "games",
        "key",
        "keys",
        "home",
        "activation",
        "cd",
        "xbox",
        "microsoft",
        "store",
        "one",
        "series",
        "xs",
        "x",
        "s",
        "digital",
        "version",
        "cross",
        "gen",
        "ключи",
        "ключ",
        "активации",
        "игр",
        "игры",
        "пин",
        "коды",
        "разные",
        "miscellaneous",
    }
)
_DISQUALIFIED_CATEGORY_RE = re.compile(
    r"(?:\baccounts?\b|\bcoins?\b|\bcurrenc(?:y|ies)\b|\bgold\b|\bsilver\b|\bpoints?\b|"
    r"\bservices?\b|\bsubscription\b|\brandom\b|\bcheats?\b|\bmacros\b|\bgift\s*cards?\b|\bcards\b|"
    r"\bshark\s*cash\b|\bebooks?\b|\bsoftware\b|\bmobile\s+telephony\b|\bip\s+telephony\b|"
    r"\bsatellite\s+tv\b|\bpayment\s+systems\b|\bsocial\s+networks\b|\bcrypto\b|\bbanks?\b|"
    r"аккаунт\w*|монет\w*|валют\w*|услуг\w*|подписк\w*|случайн\w*|чит\w*|макрос\w*|подарочн\w*|номинал\w*|очки)",
    re.IGNORECASE,
)
_GENERIC_CATEGORY_RE = re.compile(
    r"(?:\bmiscellaneous\b|разные|\bxbox\b(?:\s+games?)?(?:\s+keys?)?|\bgames\s*keys?\b)",
    re.IGNORECASE,
)
_BUILTIN_PLATI_CATEGORIES: dict[int, tuple[str, bool]] = {
    20887: ("Activation keys > Games > Miscellaneous", True),
    21794: ("Activation keys > Games > EA Sports FC (FIFA) > Game Keys", False),
    20884: ("Activation keys > Games > Grand Theft Auto (GTA) > Keys", False),
    27061: ("Activation keys > Games > Forza", False),
    27793: ("Activation keys > Games > Cyberpunk 2077", False),
    49950: ("Activation keys > Games > Elden Ring", False),
    24101: ("Activation keys > Games > Kingdom Come: Deliverance", False),
    24066: ("Activation keys > Games > Destiny 2", False),
    25692: ("Activation keys > Games > Red Dead Redemption", False),
    106621: ("Activation keys > Games > Baldur's Gate 3", False),
    186755: ("Activation keys > Games > Battlefield 6", False),
    203510: ("Activation keys > Games > Diablo IV", False),
    21748: ("Activation keys > Games > Minecraft", False),
    21709: ("Activation keys > Games > Witcher", False),
    23788: ("Activation keys > Games > Doom", False),
    24219: ("Activation keys > Games > NBA 2K", False),
    23822: ("Activation keys > Games > NHL", False),
    22640: ("Activation keys > Games > Formula 1 (F1)", False),
    24120: ("Activation keys > Games > Fortnite", False),
    27794: ("Activation keys > Games > Assassin's Creed > Assassin's Creed Valhalla", False),
    29461: ("Activation keys > Games > Far Cry > Far Cry 6", False),
    22813: ("Activation keys > Games > XCOM > XCOM 2", False),
    24134: ("Activation keys > Games > Dark Souls > Dark Souls: Remastered", False),
}


def _extract_category_labels(node: dict[str, Any]) -> tuple[str, str]:
    """Extract (en_name, ru_name) from a Digiseller category node."""
    raw_name = node.get("name")
    en_val = ""
    ru_val = ""
    if isinstance(raw_name, list):
        for entry in raw_name:
            if not isinstance(entry, dict):
                continue
            loc = str(entry.get("locale") or "").lower()
            val = str(entry.get("value") or "").strip()
            if not val:
                continue
            if loc.startswith("en") and not en_val:
                en_val = val
            elif loc.startswith("ru") and not ru_val:
                ru_val = val
            elif not en_val:
                en_val = val
    elif isinstance(raw_name, str):
        en_val = raw_name.strip()
    if not en_val and node.get("title"):
        en_val = str(node["title"]).strip()
    if not en_val:
        en_val = ru_val
    return en_val, ru_val


def _flatten_plati_categories(nodes: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Flatten nested or flat Plati category trees into searchable leaf/branch entries."""
    has_activation_root = any(
        isinstance(n, dict)
        and (
            n.get("id") == 10
            or "activation keys" in " ".join(_extract_category_labels(n)).lower()
            or "ключи" in " ".join(_extract_category_labels(n)).lower()
        )
        for n in nodes
    )

    def _contains_games_subroot(items: Sequence[dict[str, Any]]) -> bool:
        for item in items:
            if not isinstance(item, dict):
                continue
            nid = item.get("id")
            if nid is None:
                nid = item.get("category_id")
            en_l, ru_l = _extract_category_labels(item)
            lbl = f"{en_l} {ru_l}".lower()
            if nid == 7682 or (
                nid != 10
                and ("games" in lbl or "игр" in lbl)
                and not _DISQUALIFIED_CATEGORY_RE.search(lbl)
                and "activation keys" not in lbl
            ):
                return True
            kids_n = item.get("children") or []
            if kids_n and _contains_games_subroot(kids_n):
                return True
        return False

    has_games_subroot = _contains_games_subroot(nodes)
    flattened: list[dict[str, Any]] = []

    def _walk(
        items: Sequence[dict[str, Any]],
        path_parts: list[str],
        in_games_keys: bool,
    ) -> None:
        for node in items:
            if not isinstance(node, dict):
                continue
            cid = node.get("id")
            if cid is None:
                cid = node.get("category_id")
            try:
                cat_id = int(cid) if cid is not None else 0
            except (TypeError, ValueError):
                cat_id = 0

            en_name, ru_name = _extract_category_labels(node)
            label = en_name or ru_name
            cur_parts = [*path_parts, label] if label else list(path_parts)
            full_path = " > ".join(cur_parts)
            kids = [k for k in (node.get("children") or []) if isinstance(k, dict)]

            low_label = f"{en_name} {ru_name}".lower()
            cur_in_games_keys = in_games_keys or (
                not has_activation_root
                or cat_id == 7682
                or (cat_id == 10 and not has_games_subroot)
                or (
                    any("activation keys" in p.lower() or "ключи" in p.lower() for p in path_parts)
                    and ("games" in low_label or "игр" in low_label)
                )
                or (
                    not kids
                    and ("activation keys" in low_label or "ключи" in low_label)
                    and ("games" in low_label or "игр" in low_label)
                )
            )
            is_disq = bool(_DISQUALIFIED_CATEGORY_RE.search(f"{full_path} {ru_name}"))
            if cat_id == 10 or (has_activation_root and not cur_in_games_keys):
                is_disq = True

            if cat_id > 0:
                is_gen = bool(
                    cat_id == DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID
                    or (
                        not is_disq
                        and _GENERIC_CATEGORY_RE.search(en_name or full_path)
                        and not _CATEGORY_WORD_RE.findall(
                            re.sub(_GENERIC_CATEGORY_RE, " ", en_name).strip()
                        )
                    )
                )
                if cat_id == DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID:
                    is_gen = True
                can_add_raw = node.get("can_add")
                can_add = True if can_add_raw is None else bool(can_add_raw)
                flattened.append(
                    {
                        "id": cat_id,
                        "name_en": en_name,
                        "name_ru": ru_name,
                        "path": full_path or en_name or str(cat_id),
                        "can_add": can_add,
                        "children": kids,
                        "is_disqualified": is_disq,
                        "is_generic": is_gen,
                    }
                )
            if kids:
                _walk(kids, cur_parts, cur_in_games_keys)

    _walk(nodes, [], not has_activation_root)
    return flattened


def _game_tokens_and_digits(title: str) -> tuple[set[str], set[str]]:
    """Extract normalized franchise-expanded tokens and sequel digits for a game title."""
    cleaned = _strip_platform_noise(title)
    cleaned = normalize_title_punctuation(cleaned)
    cleaned = strip_edition_markers(cleaned)
    raw_tokens = [
        tok.lower()
        for tok in _CATEGORY_WORD_RE.findall(cleaned)
        if tok.lower() not in _CATEGORY_STOPWORDS and (len(tok) > 1 or tok.isdigit())
    ]
    if not raw_tokens:
        raw_tokens = [tok.lower() for tok in _CATEGORY_WORD_RE.findall(cleaned)]

    expanded = set(raw_tokens)
    for tok in list(expanded):
        if tok in _CATEGORY_ROMAN_TO_DIGIT:
            expanded.add(_CATEGORY_ROMAN_TO_DIGIT[tok])
        elif tok in _CATEGORY_DIGIT_TO_ROMAN:
            expanded.add(_CATEGORY_DIGIT_TO_ROMAN[tok])

    if ("ea" in expanded and "fc" in expanded) or (
        "sports" in expanded and "fc" in expanded
    ) or "fifa" in expanded:
        expanded.update({"ea", "sports", "fc", "fifa"})
    if "gta" in expanded or {"grand", "theft", "auto"} <= expanded:
        expanded.update({"gta", "grand", "theft", "auto"})
    if "rdr" in expanded or {"red", "dead", "redemption"} <= expanded:
        expanded.update({"rdr", "red", "dead", "redemption"})
    if "cod" in expanded or {"call", "duty"} <= expanded:
        expanded.update({"cod", "call", "duty"})
    if "f1" in expanded or {"formula", "1"} <= expanded:
        expanded.update({"f1", "formula", "1"})
    if "witcher" in expanded or "ведьмак" in expanded:
        expanded.update({"witcher", "ведьмак"})

    digits = {tok for tok in expanded if tok.isdigit()}
    return expanded, digits


def _category_matches_game(
    game_title: str,
    category_path: str,
    category_name_en: str = "",
    category_name_ru: str = "",
) -> tuple[bool, int]:
    """
    Return ``(matches, score)`` indicating whether ``category_path`` belongs to ``game_title``.
    Rejects unrelated franchises (e.g. GTA for EA SPORTS FC 27) and sequel conflicts.
    """
    segments = [seg.strip() for seg in category_path.split(">") if seg.strip()]
    filtered_segments = [
        seg
        for seg in segments
        if seg.lower()
        not in {
            "home",
            "activation keys",
            "ключи и пин-коды",
            "games",
            "игры",
            "game keys",
            "keys",
            "cd keys",
            "cd-keys",
            "ключи",
            "ключи активации",
        }
    ]
    subject = " ".join(filtered_segments) or category_name_en or category_path
    if _GENERIC_CATEGORY_RE.fullmatch(subject.strip()):
        return False, 0

    clean_en = " ".join(
        seg.strip()
        for seg in category_name_en.split(">")
        if seg.strip()
        and seg.strip().lower()
        not in {
            "home",
            "activation keys",
            "ключи и пин-коды",
            "games",
            "игры",
            "game keys",
            "keys",
            "cd keys",
            "cd-keys",
            "ключи",
            "ключи активации",
        }
    )
    clean_ru = " ".join(
        seg.strip()
        for seg in category_name_ru.split(">")
        if seg.strip()
        and seg.strip().lower()
        not in {
            "home",
            "activation keys",
            "ключи и пин-коды",
            "games",
            "игры",
            "game keys",
            "keys",
            "cd keys",
            "cd-keys",
            "ключи",
            "ключи активации",
        }
    )
    combined_cat = normalize_title_punctuation(
        f"{subject} {clean_en} {clean_ru}".strip()
    )
    cat_tokens = {
        tok.lower()
        for tok in _CATEGORY_WORD_RE.findall(combined_cat)
        if tok.lower() not in _CATEGORY_STOPWORDS and (len(tok) > 1 or tok.isdigit())
    }
    if not cat_tokens:
        return False, 0

    for tok in list(cat_tokens):
        if tok in _CATEGORY_ROMAN_TO_DIGIT:
            cat_tokens.add(_CATEGORY_ROMAN_TO_DIGIT[tok])

    game_tokens, game_digits = _game_tokens_and_digits(game_title)
    if not game_tokens:
        return False, 0

    cat_digits = {tok for tok in cat_tokens if tok.isdigit()}
    if cat_digits and not (cat_digits <= game_digits):
        return False, 0

    overlap = cat_tokens & game_tokens
    if not overlap:
        return False, 0

    ratio = len(overlap) / len(cat_tokens)
    if len(cat_tokens) <= 3:
        if len(overlap) < len(cat_tokens):
            return False, 0
    elif ratio < 0.85:
        return False, 0

    exact_digit_bonus = 20 if cat_digits and cat_digits == game_digits else 0
    score = len(overlap) * 100 + exact_digit_bonus
    return True, score


async def _collect_competitor_ids(
    session: Any,
    opp: MarketOpportunity,
) -> list[int]:
    """Collect ordered verified competitor IDs from opportunity and PLATI_COMP_CACHE."""
    ordered: list[int] = []
    seen: set[int] = set()

    def _add(raw: Any) -> None:
        try:
            pid = int(str(raw).strip())
        except (TypeError, ValueError):
            return
        if pid > 0 and pid not in seen:
            seen.add(pid)
            ordered.append(pid)

    _add(getattr(opp, "competitor_product_id", None))

    xbox_pid = str(getattr(opp, "xbox_product_id", "") or "").strip().upper()
    if xbox_pid:
        cache_row = await session.get(SystemSetting, f"{PLATI_COMP_CACHE_PREFIX}{xbox_pid}")
        if cache_row is not None and cache_row.value:
            try:
                cache_data = json.loads(cache_row.value)
            except Exception:
                cache_data = None
            if isinstance(cache_data, dict):
                excluded = {
                    int(str(v).strip())
                    for v in (cache_data.get("excluded_pids") or [])
                    if str(v).strip().isdigit()
                }
                for raw_pid in cache_data.get("competitor_pids") or []:
                    try:
                        pid_val = int(str(raw_pid).strip())
                    except (TypeError, ValueError):
                        continue
                    if pid_val not in excluded:
                        _add(pid_val)
    return ordered


async def _collect_competitor_pin_and_exclude_ids(
    session: Any,
    opp: MarketOpportunity,
    *,
    max_pins: int = 5,
) -> tuple[list[int], list[int]]:
    """Return ``(top_pin_ids, excluded_anomaly_ids)`` from opportunity + ``PLATI_COMP_CACHE``."""
    ordered = await _collect_competitor_ids(session, opp)
    pin_ids = [int(pid) for pid in ordered[: max(1, int(max_pins))] if int(pid) > 0]
    pin_set = set(pin_ids)

    excluded: list[int] = []
    excl_seen: set[int] = set()
    xbox_pid = str(getattr(opp, "xbox_product_id", "") or "").strip().upper()
    if xbox_pid:
        cache_row = await session.get(SystemSetting, f"{PLATI_COMP_CACHE_PREFIX}{xbox_pid}")
        if cache_row is not None and cache_row.value:
            try:
                cache_data = json.loads(cache_row.value)
            except Exception:
                cache_data = None
            if isinstance(cache_data, dict):
                for raw_pid in cache_data.get("excluded_pids") or []:
                    try:
                        pid_val = int(str(raw_pid).strip())
                    except (TypeError, ValueError):
                        continue
                    if pid_val > 0 and pid_val not in pin_set and pid_val not in excl_seen:
                        excl_seen.add(pid_val)
                        excluded.append(pid_val)
    return pin_ids, excluded


async def _fetch_platform_categories_tree(
    digiseller_client: Optional[DigisellerClient] = None,
) -> list[dict[str, Any]]:
    """Fetch Plati platform category tree via client or cached public GET."""
    if digiseller_client is not None:
        fn = getattr(digiseller_client, "get_platform_categories", None)
        if callable(fn):
            try:
                maybe = fn("plati")
                if inspect.isawaitable(maybe):
                    res = await maybe
                    if isinstance(res, list):
                        return res
                return []
            except Exception as exc:
                logger.warning("get_platform_categories('plati') failed: {}", exc)
                return []

    now_mono = time.monotonic()
    cached_tree = _PLATI_CATEGORY_CACHE.get("tree")
    if (
        isinstance(cached_tree, list)
        and cached_tree
        and (now_mono - float(_PLATI_CATEGORY_CACHE.get("ts") or 0.0))
        < _PLATI_CATEGORY_CACHE_TTL_SECONDS
    ):
        return cached_tree

    try:
        async with httpx.AsyncClient(timeout=5.0, follow_redirects=True) as http:
            resp = await http.get(
                _PLATI_CATEGORIES_TREE_URL,
                headers={"Accept": "application/json"},
            )
            if resp.status_code < 400:
                payload = resp.json()
                content = payload.get("content") if isinstance(payload, dict) else None
                if isinstance(content, list) and content:
                    _PLATI_CATEGORY_CACHE["tree"] = content
                    _PLATI_CATEGORY_CACHE["ts"] = now_mono
                    return content
    except Exception as exc:
        logger.debug("Public Plati categories fetch skipped/failed: {}", exc)
    return []


async def _fetch_platform_subcategories(
    category_id: int,
    digiseller_client: Optional[DigisellerClient] = None,
) -> list[dict[str, Any]]:
    """Fetch Plati platform subcategories via DigisellerClient when available."""
    if digiseller_client is not None:
        fn = getattr(digiseller_client, "get_platform_subcategories", None)
        if callable(fn):
            try:
                maybe = fn(int(category_id))
                if inspect.isawaitable(maybe):
                    res = await maybe
                    if isinstance(res, list):
                        return res
            except Exception as exc:
                logger.debug(
                    "get_platform_subcategories({}) failed: {}", category_id, exc
                )
    return []


async def _fetch_competitor_product_data(
    comp_id: int,
    digiseller_client: Optional[DigisellerClient] = None,
) -> Optional[dict[str, Any]]:
    """Fetch GET /api/products/{comp_id}/data via DigisellerClient or short-timeout HTTP."""
    if comp_id <= 0:
        return None
    if digiseller_client is not None:
        fn = getattr(digiseller_client, "get_product_data", None)
        if callable(fn):
            try:
                maybe = fn(int(comp_id))
                if inspect.isawaitable(maybe):
                    res = await maybe
                    return res if isinstance(res, dict) else None
                return None
            except Exception as exc:
                logger.debug("get_product_data({}) failed: {}", comp_id, exc)
                return None

    try:
        async with httpx.AsyncClient(timeout=5.0, follow_redirects=True) as http:
            resp = await http.get(
                _PLATI_PRODUCT_DATA_URL.format(product_id=int(comp_id)),
                params={"currency": "USD", "lang": "en-US"},
                headers={"Accept": "application/json"},
            )
            if resp.status_code < 400 and resp.text:
                data = resp.json()
                return data if isinstance(data, dict) else None
    except Exception as exc:
        logger.debug("Public get_product_data({}) failed: {}", comp_id, exc)
    return None


def _extract_competitor_category_id(payload: dict[str, Any]) -> int:
    """Extract Plati section_id / category_id from /api/products/{id}/data payload."""
    prod = payload.get("product") if isinstance(payload.get("product"), dict) else payload
    if not isinstance(prod, dict):
        return 0
    for candidate in (
        prod.get("section_id"),
        (prod.get("category") or {}).get("id") if isinstance(prod.get("category"), dict) else None,
        prod.get("category_id"),
    ):
        try:
            val = int(candidate) if candidate is not None else 0
        except (TypeError, ValueError):
            val = 0
        if val > 0:
            return val
    return 0


def _verify_candidate_category_for_game(
    cand_cat_id: int,
    *,
    game_title: str,
    by_id: dict[int, dict[str, Any]],
    competitor_title: str = "",
) -> Optional[str]:
    """
    Verify ``cand_cat_id`` belongs to ``game_title`` or a generic Games/Xbox keys category.
    Returns verified human-readable category path if valid, or ``None`` if mismatched.
    """
    if cand_cat_id <= 0:
        return None

    entry = by_id.get(cand_cat_id)
    if entry is not None:
        if entry["is_disqualified"] or not entry["can_add"]:
            return None
        if entry["is_generic"]:
            return str(entry["path"])
        matched, _ = _category_matches_game(
            game_title,
            entry["path"],
            entry["name_en"],
            entry["name_ru"],
        )
        return str(entry["path"]) if matched else None

    builtin = _BUILTIN_PLATI_CATEGORIES.get(cand_cat_id)
    if builtin is not None:
        b_path, b_is_generic = builtin
        if b_is_generic:
            return b_path
        matched, _ = _category_matches_game(game_title, b_path)
        return b_path if matched else None

    if by_id:
        # Dictionary was loaded, and cand_cat_id is not an addable Activation Keys > Games category
        return None

    # Offline fallback when neither live dictionary nor built-in map knows cand_cat_id:
    # accept only if competitor's own listing title matches target game cleanly.
    if competitor_title and not _DISQUALIFIED_CATEGORY_RE.search(competitor_title):
        matched, _ = _category_matches_game(game_title, competitor_title)
        if matched:
            return f"Verified Competitor Category ({cand_cat_id})"
    return None


_ROOT_PLATI_CATEGORY_IDS: frozenset[int] = frozenset({5, 10, 7682, 20882})


def _extract_product_sales_count(payload: dict[str, Any]) -> int:
    """Extract sales count from a Digiseller /api/products/{id}/data payload."""
    prod = payload.get("product") if isinstance(payload.get("product"), dict) else payload
    if not isinstance(prod, dict):
        return 0
    stats = prod.get("statistics") if isinstance(prod.get("statistics"), dict) else {}
    for raw in (stats.get("sales"), prod.get("sales"), prod.get("cnt_sell")):
        try:
            if raw is not None:
                return max(0, int(raw))
        except (TypeError, ValueError):
            continue
    return 0


async def _match_game_dictionary_category(
    *,
    game_title: str,
    flat_entries: list[dict[str, Any]],
    digiseller_client: Optional[DigisellerClient] = None,
    explicit_subcategory_id: Optional[int] = None,
) -> Optional[tuple[int, Optional[int], str, str]]:
    """Tier 2: Match normalized game title against Digiseller's Plati category dictionary."""
    best_match: Optional[tuple[int, int, dict[str, Any]]] = None
    for entry in flat_entries:
        if entry["is_disqualified"] or entry["is_generic"]:
            continue
        matched, score = _category_matches_game(
            game_title,
            entry["path"],
            entry["name_en"],
            entry["name_ru"],
        )
        if not matched:
            continue
        can_add_rank = 1 if entry["can_add"] else 0
        cand_tuple = (can_add_rank, score, entry)
        if best_match is None or (cand_tuple[0], cand_tuple[1]) > (best_match[0], best_match[1]):
            best_match = cand_tuple

    if best_match is not None:
        _, _, matched_entry = best_match
        if matched_entry["can_add"]:
            return (
                int(matched_entry["id"]),
                explicit_subcategory_id,
                str(matched_entry["path"]),
                "dictionary",
            )
        subcats = await _fetch_platform_subcategories(int(matched_entry["id"]), digiseller_client)
        for sub in subcats:
            if sub.get("can_add") is False:
                continue
            sub_en, sub_ru = _extract_category_labels(sub)
            sub_text = f"{sub_en} {sub_ru}".strip()
            if _DISQUALIFIED_CATEGORY_RE.search(sub_text):
                continue
            if re.search(r"\bkeys?\b|ключ", sub_text, re.IGNORECASE):
                sub_id = int(sub.get("id") or 0)
                if sub_id > 0:
                    return (
                        sub_id,
                        explicit_subcategory_id,
                        f"{matched_entry['path']} > {sub_en or sub_ru}",
                        "dictionary",
                    )
    return None


async def resolve_xbox_cataloguer_placement_safe(
    digiseller_client: Any,
    game_title: str,
    *,
    edition: Optional[str] = None,
    explicit_cataloguer_category_id: Optional[int] = None,
) -> tuple[Optional[int], list[dict[str, int]]]:
    """
    Safely invoke ``DigisellerClient.resolve_xbox_cataloguer_placement`` when the
    client supports it, returning ``(None, [])`` cleanly for unconfigured mocks.
    """
    resolver = getattr(digiseller_client, "resolve_xbox_cataloguer_placement", None)
    if not callable(resolver):
        return None, []
    try:
        maybe = resolver(
            game_title,
            edition=edition,
            explicit_cataloguer_category_id=explicit_cataloguer_category_id,
        )
        if not inspect.isawaitable(maybe):
            return None, []
        res = await maybe
    except Exception as exc:
        logger.debug("Cataloguer placement resolution skipped for {!r}: {}", game_title, exc)
        return None, []

    if not isinstance(res, tuple) or len(res) != 2:
        return None, []
    raw_cat_id, raw_attrs = res
    if not isinstance(raw_attrs, list):
        return None, []
    clean_attrs = [
        {
            "attribute_id": int(a["attribute_id"]),
            "attribute_value_id": int(a["attribute_value_id"]),
        }
        for a in raw_attrs
        if isinstance(a, dict)
        and a.get("attribute_id") is not None
        and a.get("attribute_value_id") is not None
        and int(a["attribute_id"]) > 0
        and int(a["attribute_value_id"]) > 0
    ]
    clean_cat_id = (
        int(raw_cat_id) if isinstance(raw_cat_id, int) and not isinstance(raw_cat_id, bool) and raw_cat_id > 0 else None
    )
    return clean_cat_id, clean_attrs


async def resolve_consensus_plati_category(
    *,
    game_title: str,
    competitor_ids: Sequence[int] = (),
    digiseller_client: Optional[DigisellerClient] = None,
    explicit_subcategory_id: Optional[int] = None,
    max_competitors: int = 5,
    competitor_sales_hints: Optional[dict[int, int]] = None,
    competitor_payloads: Optional[dict[int, dict[str, Any]]] = None,
) -> tuple[int, Optional[int], str, str]:
    """
    Competitor-Consensus Plati category resolver:
      1. Inspect Top 3–5 verified selling Xbox 25-digit key competitors, reject
         generic root / unrelated franchise / account categories, and pick the
         **Majority-Vote (Consensus) `category_id`** (tie-broken by highest total sales).
      2. If all verified competitors only landed in generic ``Miscellaneous (20887)``,
         check Plati's platform dictionary first for an exact game category.
      3. Fall back to ``Activation keys > Games > Miscellaneous`` (20887).
    """
    raw_tree = await _fetch_platform_categories_tree(digiseller_client)
    flat_entries = _flatten_plati_categories(raw_tree)
    by_id = {entry["id"]: entry for entry in flat_entries}

    top_ids = [int(cid) for cid in competitor_ids if int(cid) > 0][: max(3, min(5, int(max_competitors)))]

    async def _get_payload(cid: int) -> tuple[int, Optional[dict[str, Any]]]:
        if competitor_payloads and cid in competitor_payloads:
            return cid, competitor_payloads[cid]
        return cid, await _fetch_competitor_product_data(cid, digiseller_client)

    fetched: list[tuple[int, Optional[dict[str, Any]]]] = []
    if top_ids:
        fetched = list(await asyncio.gather(*(_get_payload(cid) for cid in top_ids)))

    votes: dict[int, dict[str, Any]] = {}
    for idx, (comp_id, comp_payload) in enumerate(fetched):
        if not isinstance(comp_payload, dict):
            continue
        prod = (
            comp_payload.get("product")
            if isinstance(comp_payload.get("product"), dict)
            else comp_payload
        )
        comp_title = (
            str(prod.get("name") or prod.get("title") or "")
            if isinstance(prod, dict)
            else ""
        )
        cand_cat_id = _extract_competitor_category_id(comp_payload)
        if cand_cat_id <= 0 or cand_cat_id in _ROOT_PLATI_CATEGORY_IDS:
            continue
        verified_name = _verify_candidate_category_for_game(
            cand_cat_id,
            game_title=game_title,
            by_id=by_id,
            competitor_title=comp_title,
        )
        if verified_name is None:
            logger.warning(
                "Rejected mismatched competitor #{} category_id={} for game {!r}",
                comp_id,
                cand_cat_id,
                game_title,
            )
            continue

        entry = by_id.get(cand_cat_id)
        builtin = _BUILTIN_PLATI_CATEGORIES.get(cand_cat_id)
        is_generic = (
            bool(entry["is_generic"])
            if entry is not None
            else (
                bool(builtin[1])
                if builtin is not None
                else cand_cat_id == DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID
            )
        )
        sales_val = _extract_product_sales_count(comp_payload)
        if sales_val <= 0 and competitor_sales_hints and comp_id in competitor_sales_hints:
            sales_val = max(0, int(competitor_sales_hints[comp_id] or 0))

        bucket = votes.get(cand_cat_id)
        if bucket is None:
            votes[cand_cat_id] = {
                "cat_id": cand_cat_id,
                "name": verified_name,
                "votes": 1,
                "total_sales": sales_val,
                "is_generic": is_generic,
                "first_idx": idx,
            }
        else:
            bucket["votes"] += 1
            bucket["total_sales"] += sales_val

    dict_match = await _match_game_dictionary_category(
        game_title=game_title,
        flat_entries=flat_entries,
        digiseller_client=digiseller_client,
        explicit_subcategory_id=explicit_subcategory_id,
    )

    if votes:
        ranked_votes = sorted(
            votes.values(),
            key=lambda item: (
                int(item["votes"]),
                1 if not item["is_generic"] else 0,
                int(item["total_sales"]),
                -int(item["first_idx"]),
            ),
            reverse=True,
        )
        winner = ranked_votes[0]
        if winner["is_generic"] and dict_match is not None:
            return dict_match
        return (
            int(winner["cat_id"]),
            explicit_subcategory_id,
            str(winner["name"]),
            "competitor_consensus",
        )

    if dict_match is not None:
        return dict_match

    # Tier 3: Safe generic Xbox / Activation Keys Games fallback (NEVER arbitrary franchise)
    generic_entry = by_id.get(DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID)
    if generic_entry is None:
        generic_entry = next(
            (e for e in flat_entries if e["is_generic"] and e["can_add"] and not e["is_disqualified"]),
            None,
        )
    if generic_entry is not None:
        return (
            int(generic_entry["id"]),
            explicit_subcategory_id,
            str(generic_entry["path"]),
            "generic_fallback",
        )

    return (
        DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID,
        explicit_subcategory_id,
        DEFAULT_DIGISELLER_CATEGORY_NAME,
        "generic_fallback",
    )


async def resolve_category_for_opportunity(
    *,
    game_title: str,
    competitor_ids: Sequence[int] = (),
    digiseller_client: Optional[DigisellerClient] = None,
    explicit_subcategory_id: Optional[int] = None,
) -> tuple[int, Optional[int], str, str]:
    """Resolve Plati placement using majority-vote Competitor Consensus -> Dictionary -> Miscellaneous."""
    return await resolve_consensus_plati_category(
        game_title=game_title,
        competitor_ids=competitor_ids,
        digiseller_client=digiseller_client,
        explicit_subcategory_id=explicit_subcategory_id,
    )


async def _resolve_optional_subcategory_id(session: Any) -> Optional[int]:
    raw_sub = await resolve_runtime_setting(session, "DIGISELLER_SUBCATEGORY_ID", default="")
    if not raw_sub:
        return None
    try:
        val = int(raw_sub)
        return val if val > 0 else None
    except ValueError:
        return None


async def _allocate_dry_run_product_id(session: Any, opp_id: int) -> int:
    zero_taken = await session.scalar(
        select(DigisellerListing.id).where(DigisellerListing.digiseller_product_id == 0)
    )
    if zero_taken is None:
        return 0
    candidate = -abs(opp_id)
    while (
        await session.scalar(
            select(DigisellerListing.id).where(
                DigisellerListing.digiseller_product_id == candidate
            )
        )
        is not None
    ):
        candidate -= 1
    return candidate


def _is_stale_legacy_gta_category(category_id: Optional[int], game_title: str) -> bool:
    """Reject stale cached/draft GTA category 20884 when the game is not Grand Theft Auto."""
    if category_id is None:
        return True
    try:
        cid = int(category_id)
    except (TypeError, ValueError):
        return True
    if cid <= 0:
        return True
    if cid == 20884:
        low = (game_title or "").lower()
        if "grand theft auto" not in low and not re.search(r"\bgta\b", low):
            return True
    return False


def _format_dry_run_preview_summary(
    *,
    opp_id: int,
    xbox_product_id: str,
    stored_product_id: int,
    sell_price: Decimal,
    net_profit: Decimal,
    copy_title_en: str,
    copy_title_ru: str,
    copy_desc_en: str,
    copy_desc_ru: str,
    cover_bytes: bytes,
    portal_url: str,
    category_id: int,
    category_name: str = DEFAULT_DIGISELLER_CATEGORY_NAME,
    option_status_line: Optional[str] = None,
) -> str:
    badges_str = ", ".join(COVER_BADGES)
    desc_en_snippet = copy_desc_en[:500] + ("..." if len(copy_desc_en) > 500 else "")
    desc_ru_snippet = copy_desc_ru[:500] + ("..." if len(copy_desc_ru) > 500 else "")
    plati_url = build_plati_item_url(stored_product_id)
    portal_warn = _portal_example_warning(portal_url)
    warn_block = f"{portal_warn}\n\n" if portal_warn else ""
    opt_line = (
        f"• +$2 Activation Help Option: {option_status_line}\n"
        if option_status_line
        else ""
    )
    return (
        f"🧪 [DRY_RUN PREVIEW] Listing Prepared | معاينة النشر (وضع المحاكاة)\n\n"
        f"{warn_block}"
        f"• Opportunity: #{opp_id} → published\n"
        f"• Xbox Store ID: {xbox_product_id}\n"
        f"• Digiseller Product ID: {stored_product_id} (simulated — no live Plati product created)\n"
        f"• Plati Listing URL (DRY_RUN): {plati_url}\n"
        f"📂 Placement: {category_name} (#{category_id})\n"
        f"• Plati Category: {category_name} (ID: {category_id}) | Auto-Code Count: -1 (unlimited)\n"
        f"• Delivery Redirect URL: {portal_url}\n"
        f"• Sell Price: ${sell_price:.2f} | Expected Net Profit: ${net_profit:.2f}\n"
        f"• Cover Art: {len(cover_bytes):,} bytes PNG (badges: {badges_str})\n"
        f"{opt_line}\n"
        f"🇬🇧 EN Title: {copy_title_en}\n"
        f"🇷🇺 RU Title: {copy_title_ru}\n\n"
        f"📄 EN Description Preview:\n{desc_en_snippet}\n\n"
        f"📄 RU Description Preview:\n{desc_ru_snippet}"
    )


async def publish_opportunity_listing(
    opp_id: int,
    *,
    session_factory: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
    custom_sell_price_usd: Optional[Decimal] = None,
    custom_title_en: Optional[str] = None,
    custom_title_ru: Optional[str] = None,
    custom_description_en: Optional[str] = None,
    custom_description_ru: Optional[str] = None,
    custom_category_id: Optional[int] = None,
    custom_subcategory_id: Optional[int] = None,
    custom_category_name: Optional[str] = None,
) -> tuple[bool, str]:
    """
    Publish an approved MarketOpportunity to Digiseller/Plati (or simulate when DRY_RUN=True).

    Returns ``(success, message_for_admin)``.
    """
    async with session_factory() as session:
        if await is_panic_stopped(session):
            return (
                False,
                "⛔ PANIC_STOP is active — publishing blocked. Run /resume first.\n"
                "الإيقاف الطارئ مفعل — تم منع النشر.",
            )

        opp = await session.scalar(
            select(MarketOpportunity)
            .where(MarketOpportunity.id == opp_id)
            .with_for_update()
        )
        if opp is None:
            return False, f"❌ MarketOpportunity #{opp_id} not found."

        game = await session.get(XboxGame, opp.xbox_product_id)
        if game is None:
            return False, f"❌ XboxGame {opp.xbox_product_id} not found in DB."

        existing_listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == opp.xbox_product_id
            )
        )
        if existing_listing is not None:
            opp.status = OpportunityStatus.published.value
            return (
                True,
                f"ℹ️ Listing already exists for {game.title} ({opp.xbox_product_id}) — "
                f"Digiseller Product ID: {existing_listing.digiseller_product_id} "
                f"(active={existing_listing.is_active})\n"
                f"🔗 {build_plati_item_url(existing_listing.digiseller_product_id)}",
            )

        prev_status = opp.status
        opp.status = OpportunityStatus.approved.value

        portal_url = _resolve_portal_url()
        comp_ids = await _collect_competitor_ids(session, opp)
        explicit_subcat_id = await _resolve_optional_subcategory_id(session)

        sell_price = (
            _d2(custom_sell_price_usd)
            if custom_sell_price_usd is not None
            else _d2(opp.suggested_sell_price_usd)
        )
        xbox_cost = _resolve_xbox_cost(game)
        funding_rate = Decimal(str(opp.effective_funding_rate))
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=funding_rate,
            total_fee_pct=settings.total_fee_decimal,
        )
        game_data = _build_game_data(game)

    # Generate RU+EN listing copy (when any field wasn't manually edited) and cover art outside DB lock
    if (
        custom_title_en is not None
        and custom_title_ru is not None
        and custom_description_en is not None
        and custom_description_ru is not None
    ):
        title_en = custom_title_en
        title_ru = custom_title_ru
        desc_en = custom_description_en
        desc_ru = custom_description_ru
    else:
        copy = await generate_listing_copy(game_data, portal_url)
        title_en = custom_title_en if custom_title_en is not None else copy.title_en
        title_ru = custom_title_ru if custom_title_ru is not None else copy.title_ru
        desc_en = (
            custom_description_en
            if custom_description_en is not None
            else copy.description_en
        )
        desc_ru = (
            custom_description_ru
            if custom_description_ru is not None
            else copy.description_ru
        )

    cover_bytes = await generate_cover_image(
        game_data.cover_image_url,
        game_data.title,
        game_data.edition,
    )

    delivery_form_url = _build_delivery_form_url(portal_url)
    created_pid_key = f"{PUBLISH_CREATED_PID_PREFIX}{opp_id}"
    reused_product_id: Optional[int] = None
    async with session_factory() as session:
        saved_pid_row = await session.get(SystemSetting, created_pid_key)
        if saved_pid_row is not None and str(saved_pid_row.value or "").strip().isdigit():
            cand_pid = int(str(saved_pid_row.value).strip())
            if cand_pid > 0:
                reused_product_id = cand_pid

    delivery_form_warning: Optional[str] = None
    option_warning: Optional[str] = None
    option_status_line: Optional[str] = None
    category_id = DEFAULT_GENERIC_DIGISELLER_CATEGORY_ID
    subcategory_id = explicit_subcat_id
    category_name = DEFAULT_DIGISELLER_CATEGORY_NAME
    category_source = "generic_fallback"
    try:
        async with resolve_digiseller_client(digiseller_client, session_factory) as client:
            if (
                custom_category_id is not None
                and not _is_stale_legacy_gta_category(custom_category_id, game_data.title)
            ):
                category_id = int(custom_category_id)
                subcategory_id = (
                    custom_subcategory_id
                    if custom_subcategory_id is not None
                    else explicit_subcat_id
                )
                category_name = custom_category_name or (
                    _BUILTIN_PLATI_CATEGORIES.get(
                        category_id, (f"Category {category_id}", False)
                    )[0]
                )
                category_source = "draft"
            else:
                (
                    category_id,
                    subcategory_id,
                    category_name,
                    category_source,
                ) = await resolve_category_for_opportunity(
                    game_title=game_data.title,
                    competitor_ids=comp_ids,
                    digiseller_client=client,
                    explicit_subcategory_id=explicit_subcat_id,
                )
            cat_sub_id, cataloguer_attrs = await resolve_xbox_cataloguer_placement_safe(
                client,
                game_data.title,
                edition=game_data.edition,
                explicit_cataloguer_category_id=subcategory_id,
            )
            if cat_sub_id is not None:
                subcategory_id = cat_sub_id
            logger.info(
                "Resolved Plati category for opp #{} ({!r}): {} (id={}, subcat={}, attrs={}, source={})",
                opp_id,
                game_data.title,
                category_name,
                category_id,
                subcategory_id,
                len(cataloguer_attrs),
                category_source,
            )

            if reused_product_id is not None:
                exists = await _verify_digiseller_product_exists(client, reused_product_id)
                if not exists:
                    logger.warning(
                        "Cached PUBLISH_CREATED_PID product_id={} no longer exists on Digiseller for opp #{}; clearing and creating fresh listing.",
                        reused_product_id,
                        opp_id,
                    )
                    async with session_factory() as session:
                        await _delete_setting(session, created_pid_key)
                    reused_product_id = None

            if reused_product_id is not None:
                product_id = reused_product_id
                logger.info(
                    "Reusing verified Digiseller product_id={} for opp #{}",
                    product_id,
                    opp_id,
                )
            else:
                create_kwargs: dict[str, Any] = {
                    "name": title_en,
                    "price_usd": sell_price,
                    "category_id": category_id,
                    "description": desc_en,
                    "subcategory_id": subcategory_id,
                    "image_url": game_data.cover_image_url,
                    "name_ru": title_ru,
                    "description_ru": desc_ru,
                    "auto_verify": True,
                    "verify_url": delivery_form_url,
                }
                if cataloguer_attrs:
                    create_kwargs["cataloguer_attributes"] = cataloguer_attrs
                product_id = await client.create_uniquefixed_product(**create_kwargs)
                if product_id > 0:
                    async with session_factory() as session:
                        pid_row = await session.get(SystemSetting, created_pid_key)
                        if pid_row is None:
                            session.add(SystemSetting(key=created_pid_key, value=str(product_id)))
                        else:
                            pid_row.value = str(product_id)
                    if DIGISELLER_CREATE_INDEX_WAIT_SECONDS > 0:
                        await asyncio.sleep(DIGISELLER_CREATE_INDEX_WAIT_SECONDS)

            try:
                await _call_with_product0_retry(
                    "configure_delivery_form",
                    client.configure_delivery_form,
                    product_id,
                    delivery_form_url,
                    auto_redirect=True,
                )
            except PanicStopError:
                raise
            except Exception as df_exc:
                logger.warning(
                    "Non-fatal configure_delivery_form failure for opp #{} product_id={}: {}",
                    opp_id,
                    product_id,
                    df_exc,
                )
                delivery_form_warning = (
                    "⚠️ Delivery form webhook skipped (non-fatal; orders dispatch directly via Telegram + chat): "
                    f"{df_exc}"
                )

            await _call_with_product0_retry(
                "set_code_count",
                client.set_code_count,
                product_id,
                -1,
            )
            await _call_with_product0_retry(
                "upload_preview_image",
                client.upload_preview_image,
                product_id,
                image_bytes=cover_bytes,
                filename="cover.png",
                content_type="image/png",
            )

            opt_fn = getattr(client, "create_activation_help_option", None)
            if callable(opt_fn):
                try:
                    opt_res = await _call_with_product0_retry(
                        "create_activation_help_option",
                        opt_fn,
                        product_id,
                        extra_price_usd=Decimal("2.00"),
                        _max_retries=2,
                    )
                    if isinstance(opt_res, dict):
                        retval_raw = opt_res.get("retval")
                        errs_raw = opt_res.get("errors")
                        has_err_retval = (
                            "retval" in opt_res and retval_raw not in (None, 0, "0")
                        )
                        has_err_list = isinstance(errs_raw, list) and len(errs_raw) > 0
                        if has_err_retval or has_err_list:
                            err_parts: list[str] = []
                            if isinstance(errs_raw, list):
                                for err_item in errs_raw:
                                    if isinstance(err_item, dict):
                                        ecode = err_item.get("code")
                                        emsg = err_item.get("message") or err_item
                                        if isinstance(emsg, list):
                                            emsg = "; ".join(
                                                str(m.get("value") or m)
                                                for m in emsg
                                            )
                                        err_parts.append(
                                            f"[{ecode}] {emsg}" if ecode else str(emsg)
                                        )
                                    elif err_item:
                                        err_parts.append(str(err_item))
                            retdesc = (
                                opt_res.get("retdesc")
                                or opt_res.get("desc")
                                or opt_res.get("message")
                            )
                            detail = (
                                "; ".join(err_parts)
                                if err_parts
                                else str(retdesc or opt_res)
                            )
                            try:
                                code_int = int(retval_raw) if retval_raw is not None else -1
                            except (TypeError, ValueError):
                                code_int = -1
                            raise DigisellerAPIError(code_int, detail)
                        opt_id_val = opt_res.get("option_id") or (
                            (opt_res.get("content") or {}).get("option_id")
                            if isinstance(opt_res.get("content"), dict)
                            else None
                        )
                        if settings.DRY_RUN and product_id <= 0:
                            option_status_line = "Simulated (DRY_RUN)"
                        elif opt_id_val:
                            option_status_line = f"Enabled (+$2.00, option_id={opt_id_val})"
                        else:
                            option_status_line = "Enabled (+$2.00)"
                    else:
                        option_status_line = "Enabled (+$2.00)"
                except PanicStopError:
                    raise
                except Exception as opt_exc:
                    err_code = getattr(opt_exc, "code", None)
                    err_msg = getattr(opt_exc, "message", None) or str(opt_exc)
                    code_tag = f" [code={err_code}]" if err_code is not None else ""
                    logger.error(
                        "Non-fatal create_activation_help_option failure for opp #{} product_id={} code={}: {}",
                        opp_id,
                        product_id,
                        err_code,
                        opt_exc,
                        exc_info=True,
                    )
                    option_warning = (
                        f"⚠️ Optional +$2 Activation Help parameter failed (non-fatal){code_tag}: {err_msg}"
                    )
                    option_status_line = f"FAILED{code_tag} ({err_msg})"

            # Lightweight post-publish placement check & auto-repair if Digiseller placed elsewhere
            if not settings.DRY_RUN and product_id > 0:
                live_payload = await _fetch_competitor_product_data(product_id, client)
                if isinstance(live_payload, dict):
                    live_cat_id = _extract_competitor_category_id(live_payload)
                    if live_cat_id > 0 and live_cat_id != category_id:
                        logger.warning(
                            "Post-publish category mismatch on product_id={} (live={} vs target={}); repairing.",
                            product_id,
                            live_cat_id,
                            category_id,
                        )
                        upd_fn = getattr(client, "update_product_category", None)
                        if callable(upd_fn):
                            try:
                                upd_kwargs: dict[str, Any] = {"subcategory_id": subcategory_id}
                                if cataloguer_attrs:
                                    upd_kwargs["cataloguer_attributes"] = cataloguer_attrs
                                maybe_upd = upd_fn(
                                    product_id,
                                    category_id,
                                    **upd_kwargs,
                                )
                                if inspect.isawaitable(maybe_upd):
                                    await maybe_upd
                            except Exception as cat_upd_exc:
                                logger.warning(
                                    "Non-fatal post-publish category repair failed for product_id={}: {}",
                                    product_id,
                                    cat_upd_exc,
                                )
    except PanicStopError as exc:
        await _revert_opportunity_status(session_factory, opp_id, prev_status)
        return False, f"⛔ PANIC_STOP blocked publishing: {exc}"
    except (DigisellerAPIError, Exception) as exc:
        logger.error("Failed to publish opp #{}: {}", opp_id, exc)
        await _revert_opportunity_status(session_factory, opp_id, prev_status)
        return False, f"❌ Failed to publish opportunity #{opp_id}: {exc}"

    async with session_factory() as session:
        opp = await session.scalar(
            select(MarketOpportunity)
            .where(MarketOpportunity.id == opp_id)
            .with_for_update()
        )
        if opp is None:
            return False, f"❌ MarketOpportunity #{opp_id} disappeared before commit."

        if product_id > 0:
            stored_product_id = int(product_id)
        elif settings.DRY_RUN:
            stored_product_id = await _allocate_dry_run_product_id(session, opp_id)
        else:
            opp.status = prev_status
            return False, "❌ Digiseller API returned invalid product_id=0 in live mode."

        pin_ids, excl_ids = await _collect_competitor_pin_and_exclude_ids(session, opp, max_pins=5)
        listing = DigisellerListing(
            digiseller_product_id=stored_product_id,
            xbox_product_id=opp.xbox_product_id,
            current_price_usd=float(sell_price),
            is_active=True,
            category_id=category_id,
            subcategory_id=subcategory_id,
            pinned_competitor_ids=dump_competitor_id_list(pin_ids) if pin_ids else None,
            excluded_competitor_ids=dump_competitor_id_list(excl_ids) if excl_ids else None,
        )
        session.add(listing)

        floor_key = listing_floor_key(stored_product_id)
        existing_floor_row = await session.get(SystemSetting, floor_key)
        tiered_floor = compute_tiered_floor_price(
            xbox_cost,
            funding_rate,
            settings.total_fee_decimal,
            tier_reference_price_usd=sell_price,
        )
        if existing_floor_row is None:
            session.add(SystemSetting(key=floor_key, value=f"{tiered_floor:.2f}"))

        opp.suggested_sell_price_usd = float(sell_price)
        opp.expected_net_profit_usd = (
            float(net_profit) if net_profit >= Decimal("0") else None
        )
        opp.status = OpportunityStatus.published.value

        await _delete_setting(session, created_pid_key)
        await _delete_setting(session, f"{PUBLISH_DRAFT_PREFIX}{opp_id}")

    if settings.DRY_RUN:
        summary = _format_dry_run_preview_summary(
            opp_id=opp_id,
            xbox_product_id=game_data.product_id,
            stored_product_id=stored_product_id,
            sell_price=sell_price,
            net_profit=net_profit,
            copy_title_en=title_en,
            copy_title_ru=title_ru,
            copy_desc_en=desc_en,
            copy_desc_ru=desc_ru,
            cover_bytes=cover_bytes,
            portal_url=delivery_form_url,
            category_id=category_id,
            category_name=category_name,
            option_status_line=option_status_line,
        )
        nonfatal_notes = [w for w in (delivery_form_warning, option_warning) if w]
        if nonfatal_notes:
            summary = "\n".join(nonfatal_notes) + f"\n\n{summary}"
        return True, summary

    plati_url = build_plati_item_url(stored_product_id)
    portal_warn = _portal_example_warning(portal_url)
    warnings = [w for w in (portal_warn, delivery_form_warning, option_warning) if w]
    warn_block = ("\n".join(warnings) + "\n\n") if warnings else ""
    opt_live_line = (
        f"• +$2 Activation Help Option: {option_status_line}\n"
        if option_status_line
        else ""
    )
    return (
        True,
        f"✅ Published to Plati | تم النشر على Plati بنجاح\n\n"
        f"{warn_block}"
        f"• Digiseller Product ID: {stored_product_id}\n"
        f"• Plati Listing URL: {plati_url}\n"
        f"📂 Placement: {category_name} (#{category_id})\n"
        f"• Plati Category: {category_name} (ID: {category_id})\n"
        f"{opt_live_line}"
        f"• Unique Code Verification: Automatic ({delivery_form_url})\n"
        f"• Delivery Redirect URL: {delivery_form_url}\n"
        f"• Opportunity: #{opp_id} → published\n"
        f"• Xbox Store ID: {game_data.product_id}\n"
        f"• Sell Price: ${sell_price:.2f}\n"
        f"• Expected Net Profit: ${net_profit:.2f}\n"
        f"• EN Title: {title_en}\n"
        f"• RU Title: {title_ru}",
    )


async def _revert_opportunity_status(
    session_factory: SessionFactory,
    opp_id: int,
    status_value: str,
) -> None:
    try:
        async with session_factory() as session:
            opp = await session.scalar(
                select(MarketOpportunity)
                .where(MarketOpportunity.id == opp_id)
                .with_for_update()
            )
            if opp is not None and opp.status != OpportunityStatus.published.value:
                opp.status = status_value
    except Exception as exc:
        logger.error("Failed reverting opp #{} status to {}: {}", opp_id, status_value, exc)


PAUSE_BATCH_CAP = 6
PAUSE_BATCH_PACE_SECONDS = 1.2


async def pause_listings_from_alerts(
    *,
    session_factory: SessionFactory,
    digiseller_client: Optional[DigisellerClient],
    bot: Any,
    alerts: list[ListingPauseAlert],
    admin_id: Optional[int] = None,
    max_pauses: Optional[int] = PAUSE_BATCH_CAP,
    pace_delay_seconds: float = PAUSE_BATCH_PACE_SECONDS,
) -> tuple[list[int], list[tuple[int, str]]]:
    """
    Pause up to ``max_pauses`` (default 6) DigisellerListings flagged in ``alerts``
    per invocation with ``1.2s`` pacing and atomic per-listing DB commits of
    ``is_active=False`` + ``LISTING_PAUSE_REASON:{pid}``.

    Logs all pause events into ``OPS_ACTIVITY_LOG``. When ``TELEGRAM_QUIET_MODE``
    is ``True``, routine pause notifications are suppressed while unexpected API
    errors send at most 1 concise grouped error summary per run.
    """
    if not alerts:
        return [], []

    target_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID
    cap = int(max_pauses) if max_pauses is not None and int(max_pauses) > 0 else len(alerts)
    batch = list(alerts[:cap])
    remaining_alerts = max(0, len(alerts) - len(batch))

    paused_pids: list[int] = []
    paused_alerts: list[ListingPauseAlert] = []
    failed: list[tuple[int, str]] = []
    failed_lines: list[str] = []

    async with resolve_digiseller_client(digiseller_client, session_factory) as client:
        for idx, alert in enumerate(batch):
            if idx > 0 and pace_delay_seconds > 0 and not settings.DRY_RUN:
                await asyncio.sleep(pace_delay_seconds)
            pid = int(alert.digiseller_product_id)
            try:
                await client.set_product_active(pid, False)
            except Exception as exc:
                logger.error(
                    "Expiry/Margin Guard failed to pause Digiseller product_id={}: {}",
                    pid,
                    exc,
                )
                failed.append((pid, str(exc)))
                failed_lines.append(
                    f"#{pid} ({alert.title} [{alert.reason}]): {exc}"
                )
                continue

            async with session_factory() as session:
                listing = await session.scalar(
                    select(DigisellerListing)
                    .where(DigisellerListing.id == alert.listing_id)
                    .with_for_update()
                )
                if listing is None:
                    listing = await session.scalar(
                        select(DigisellerListing)
                        .where(DigisellerListing.digiseller_product_id == pid)
                        .with_for_update()
                    )
                if listing is not None:
                    listing.is_active = False
                    await save_listing_pause_reason(
                        session,
                        pid,
                        reason=alert.reason,
                        xbox_product_id=alert.xbox_product_id,
                    )
                await session.commit()

            paused_pids.append(pid)
            paused_alerts.append(alert)

    if paused_alerts:
        reasons_summary = ", ".join(
            f"#{a.digiseller_product_id}({a.reason})" for a in paused_alerts
        )
        await record_ops_activity_with_factory(
            session_factory,
            category="pause",
            level="INFO",
            message=(
                f"Paused {len(paused_alerts)} listing(s): {reasons_summary}"
                + (
                    f" [remaining_queued={remaining_alerts}]"
                    if remaining_alerts > 0
                    else ""
                )
            ),
            details={
                "paused_product_ids": paused_pids,
                "remaining_queued": remaining_alerts,
                "reasons": {
                    str(a.digiseller_product_id): a.reason for a in paused_alerts
                },
            },
        )

        if bot is not None and target_admin > 0 and not settings.TELEGRAM_QUIET_MODE:
            mode_note = (
                "\n• Mode: DRY_RUN=True (API pause simulated; DB marked inactive)"
                if settings.DRY_RUN
                else ""
            )
            if len(paused_alerts) == 1 and remaining_alerts == 0:
                alert = paused_alerts[0]
                sale_end_str = (
                    alert.sale_end_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                    if alert.sale_end_at is not None
                    else "N/A"
                )
                await send_telegram_text(
                    bot,
                    target_admin,
                    f"🚨 URGENT LISTING PAUSED | إيقاف عرض عاجل\n\n"
                    f"• Game: {alert.title} ({alert.xbox_product_id})\n"
                    f"• Digiseller Product ID: {alert.digiseller_product_id}\n"
                    f"• Reason: {alert.reason}\n"
                    f"• Detail: {alert.detail}\n"
                    f"• Listing Price: ${alert.current_listing_price_usd:.2f} | "
                    f"Xbox Cost: ${alert.current_xbox_cost_usd:.2f}\n"
                    f"• Current Net Profit: ${alert.current_net_profit_usd:.2f}\n"
                    f"• Sale End (UTC): {sale_end_str}{mode_note}",
                )
            else:
                item_lines = [
                    f"• #{a.digiseller_product_id} | {a.title} ({a.xbox_product_id}) — "
                    f"{a.reason} (${a.current_listing_price_usd:.2f}, cost ${a.current_xbox_cost_usd:.2f})"
                    for a in paused_alerts
                ]
                rem_note = (
                    f"\n⏳ Queued for next 2m tick: {remaining_alerts}"
                    if remaining_alerts > 0
                    else ""
                )
                await send_telegram_text(
                    bot,
                    target_admin,
                    f"🚨 URGENT LISTING PAUSED ({len(paused_alerts)} listings) | إيقاف عروض عاجل\n\n"
                    + "\n".join(item_lines)
                    + f"{rem_note}{mode_note}",
                )

    if failed:
        err_msg = (
            f"🚨 URGENT: Failed to pause {len(failed)} listing(s) "
            "(remained active in DB for retry):\n"
            + "\n".join(f"• {line}" for line in failed_lines[:8])
        )
        await record_ops_activity_with_factory(
            session_factory,
            category="pause",
            level="ERROR",
            message=err_msg,
            details={"failed_product_ids": [pid for pid, _ in failed]},
        )
        if bot is not None and target_admin > 0:
            await send_telegram_text(bot, target_admin, err_msg)

    return paused_pids, failed


# ------------------------------------------------------------------ #
#  Draft Helpers & Formatting                                          #
# ------------------------------------------------------------------ #


def _parse_custom_usd_price(raw_text: str) -> Decimal:
    """Parse and validate a positive finite USD price rounded to 2 decimal places."""
    raw = raw_text.strip().lstrip("$").replace(",", "").strip()
    try:
        parsed_dec = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError(
            "Invalid price format. Send a positive USD amount (e.g. 19.99) or /cancel."
        ) from exc

    if not parsed_dec.is_finite() or parsed_dec <= Decimal("0"):
        raise ValueError("Price must be greater than $0.00 (or /cancel).")

    return parsed_dec.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _parse_bilingual_override(text: str) -> tuple[Optional[str], Optional[str]]:
    """Parse plain text (applied to both EN & RU) or explicit 'EN: ...' / 'RU: ...' sections."""
    stripped = text.strip()
    if not stripped:
        raise ValueError("Value cannot be empty.")

    lines = stripped.splitlines()
    first_low = lines[0].strip().lower()
    if first_low.startswith(("en:", "ru:")):
        en_lines: list[str] = []
        ru_lines: list[str] = []
        current: Optional[str] = None
        for line in lines:
            low = line.strip().lower()
            if low.startswith("en:"):
                current = "en"
                rest = line.split(":", 1)[1].strip()
                if rest:
                    en_lines.append(rest)
            elif low.startswith("ru:"):
                current = "ru"
                rest = line.split(":", 1)[1].strip()
                if rest:
                    ru_lines.append(rest)
            elif current == "en":
                en_lines.append(line)
            elif current == "ru":
                ru_lines.append(line)

        en_val = "\n".join(en_lines).strip() or None
        ru_val = "\n".join(ru_lines).strip() or None
        if en_val is not None or ru_val is not None:
            return en_val, ru_val

    return stripped, stripped


def _format_draft_preview_text(
    *,
    opp: MarketOpportunity,
    game: XboxGame,
    draft_data: dict[str, Any],
) -> str:
    """Render the Pre-Publish Draft Preview message with live profit calculation."""
    sell_price = _d2(draft_data["sell_price_usd"])
    xbox_cost = _resolve_xbox_cost(game)
    funding_rate = Decimal(str(opp.effective_funding_rate))
    net_profit = calculate_net_profit(
        sell_price_usd=sell_price,
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        total_fee_pct=settings.total_fee_decimal,
    )
    min_profit = settings.min_net_profit_decimal
    min_safe_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        min_profit_usd=min_profit,
        total_fee_pct=settings.total_fee_decimal,
    )
    fee_label = _format_fee_pct_label(settings.total_fee_decimal)
    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    badges_str = ", ".join(COVER_BADGES)
    cover_len = int(draft_data.get("cover_bytes_len") or 0)
    raw_cat_id = draft_data.get("category_id")
    try:
        cat_id_int = int(raw_cat_id) if raw_cat_id is not None else 0
    except (TypeError, ValueError):
        cat_id_int = 0
    cat_display_id: Any = cat_id_int if cat_id_int > 0 else DEFAULT_DIGISELLER_CATEGORY_ID
    cat_name = draft_data.get("category_name") or (
        _BUILTIN_PLATI_CATEGORIES.get(cat_id_int, (None, False))[0]
        if cat_id_int > 0
        else None
    ) or DEFAULT_DIGISELLER_CATEGORY_NAME
    cat_source = draft_data.get("category_source")
    cat_source_tag = f" [{cat_source}]" if cat_source else ""

    lines = [
        f"📝 Draft Preview | معاينة المسودة قبل النشر (#{opp.id}){mode_tag}\n",
        f"🎮 {game.title} ({game.product_id})",
        f"• Plati Category: {cat_name} (ID: {cat_display_id}){cat_source_tag}",
        f"• Sell Price: ${sell_price:.2f}",
        f"• Xbox US Cost: ${xbox_cost:.2f} (rate={_format_rate_str(funding_rate)})",
        f"• Expected Net Profit (after {fee_label}% fees): ${net_profit:.2f}",
        f"• Cover Art: {cover_len:,} bytes PNG (badges: {badges_str})",
        f"• Delivery Portal URL: {draft_data.get('portal_url') or _resolve_portal_url()}",
    ]
    portal_warn = _portal_example_warning(str(draft_data.get("portal_url") or ""))
    if portal_warn:
        lines.append(f"\n{portal_warn}")
    if net_profit < min_profit:
        lines.append(
            f"\n⚠️ WARNING | تحذير: Net profit ${net_profit:.2f} is below "
            f"MIN_NET_PROFIT_USD (${min_profit:.2f})!"
        )
        lines.append(
            f"• Recommended minimum sell price for ${min_profit:.2f} profit: ${min_safe_price:.2f}"
        )
        if net_profit < Decimal("0"):
            lines.append("🚨 LOSS ALERT: Selling at this price loses money!")

    lines.extend(
        [
            "",
            f"🇬🇧 EN Title: {draft_data['title_en']}",
            f"🇷🇺 RU Title: {draft_data['title_ru']}",
            "",
            f"📄 EN Description:\n{draft_data['description_en']}",
            "",
            f"📄 RU Description:\n{draft_data['description_ru']}",
        ]
    )
    return "\n".join(lines)


async def _send_draft_cover_photo(
    bot: Any,
    chat_id: int,
    cover_bytes: bytes,
    caption: str,
) -> None:
    if bot is None or chat_id <= 0 or not cover_bytes:
        return
    photo = BufferedInputFile(cover_bytes, filename="cover.png")
    send_photo_fn = getattr(bot, "send_photo", None)
    try:
        if callable(send_photo_fn):
            await send_photo_fn(chat_id=chat_id, photo=photo, caption=caption[:1000])
        else:
            await bot(SendPhoto(chat_id=chat_id, photo=photo, caption=caption[:1000]))
    except Exception as exc:
        logger.warning("Failed sending draft cover photo preview: {}", exc)


async def _answer_or_send_text(
    message: Message,
    text: str,
    *,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    if len(text) > 3800 and getattr(message, "bot", None) is not None:
        await send_telegram_text(
            message.bot,
            int(message.chat.id),
            text,
            reply_markup=reply_markup,
        )
        return
    await message.answer(text, reply_markup=reply_markup)


def _resolve_callback_chat_id(callback: CallbackQuery) -> int:
    msg = getattr(callback, "message", None)
    if msg is not None and getattr(msg, "chat", None) is not None:
        return int(msg.chat.id)
    if getattr(callback, "from_user", None) is not None:
        return int(callback.from_user.id)
    return settings.TELEGRAM_ADMIN_ID


# ------------------------------------------------------------------ #
#  Callback & FSM Handlers                                             #
# ------------------------------------------------------------------ #


async def cb_preview_deal(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """
    Handle [👁️ معاينة وتعديل قبل النشر] (preview:{opp_id}) and legacy
    (approve:{opp_id}) without publishing blindly on the first tap.
    """
    opp_id = _parse_opp_id_from_callback(callback.data, "preview:")
    if opp_id is None:
        opp_id = _parse_opp_id_from_callback(callback.data, "approve:")
    if opp_id is None:
        await _safe_answer_callback(
            callback, "Invalid opportunity ID.", show_alert=True, bot=bot
        )
        return

    sf = resolve_session_factory(session_factory)
    async with sf() as session:
        if await is_panic_stopped(session):
            await _safe_answer_callback(callback, "PANIC_STOP active.", bot=bot)
            await _reply_callback(
                callback,
                "⛔ PANIC_STOP is active — publishing blocked. Run /resume first.\n"
                "الإيقاف الطارئ مفعل — تم منع النشر.",
                bot=bot,
            )
            return

        opp = await session.get(MarketOpportunity, opp_id)
        if opp is None:
            await _safe_answer_callback(
                callback, f"Opportunity #{opp_id} not found.", show_alert=True, bot=bot
            )
            return

        game = await session.get(XboxGame, opp.xbox_product_id)
        if game is None:
            await _safe_answer_callback(
                callback, f"XboxGame {opp.xbox_product_id} not found.", show_alert=True, bot=bot
            )
            return

        existing_listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == opp.xbox_product_id
            )
        )
        if existing_listing is not None:
            await _safe_answer_callback(callback, "Listing already exists.", bot=bot)
            await _reply_callback(
                callback,
                f"ℹ️ Listing already exists for {game.title} ({opp.xbox_product_id}) — "
                f"Digiseller Product ID: {existing_listing.digiseller_product_id}\n"
                f"🔗 {build_plati_item_url(existing_listing.digiseller_product_id)}",
                bot=bot,
            )
            return

        portal_url = _resolve_portal_url()
        comp_ids = await _collect_competitor_ids(session, opp)
        explicit_subcat_id = await _resolve_optional_subcategory_id(session)
        game_data = _build_game_data(game)
        sell_price = _d2(opp.suggested_sell_price_usd)

    await _safe_answer_callback(callback, "Preparing draft preview...", bot=bot)

    (
        category_id,
        subcategory_id,
        category_name,
        category_source,
    ) = await resolve_category_for_opportunity(
        game_title=game_data.title,
        competitor_ids=comp_ids,
        digiseller_client=digiseller_client,
        explicit_subcategory_id=explicit_subcat_id,
    )
    copy = await generate_listing_copy(game_data, portal_url)
    cover_bytes = await generate_cover_image(
        game_data.cover_image_url,
        game_data.title,
        game_data.edition,
    )

    draft_data: dict[str, Any] = {
        "opp_id": opp_id,
        "xbox_product_id": game_data.product_id,
        "game_title": game_data.title,
        "sell_price_usd": str(sell_price),
        "title_en": copy.title_en,
        "title_ru": copy.title_ru,
        "description_en": copy.description_en,
        "description_ru": copy.description_ru,
        "cover_bytes_len": len(cover_bytes),
        "portal_url": portal_url,
        "category_id": category_id,
        "subcategory_id": subcategory_id,
        "category_name": category_name,
        "category_source": category_source,
    }

    actor_uid = _extract_actor_uid(callback)
    async with sf() as session:
        await _save_publish_draft(session, opp_id, draft_data)
        if actor_uid is not None:
            await _delete_setting(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{actor_uid}")

    if state is not None:
        await state.clear()
        await state.set_state(DealDraftStates.reviewing)
        await state.update_data(**draft_data)

    bot_obj = bot or getattr(callback, "bot", None)
    target_chat = _resolve_callback_chat_id(callback)
    await _send_draft_cover_photo(
        bot_obj,
        target_chat,
        cover_bytes,
        caption=f"🖼️ Cover Preview — Opportunity #{opp_id}: {game.title}",
    )

    preview_text = _format_draft_preview_text(opp=opp, game=game, draft_data=draft_data)
    await _reply_callback(
        callback,
        preview_text,
        bot=bot_obj,
        reply_markup=build_draft_preview_keyboard(opp_id),
    )


async def cb_approve_deal(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """Backward-compatible route for legacy `approve:{opp_id}` into Draft Preview."""
    await cb_preview_deal(
        callback,
        bot=bot,
        session_factory=session_factory,
        digiseller_client=digiseller_client,
        state=state,
    )


async def cb_confirm_publish(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """Handle [🚀 تأكيد النشر الآن] (confirm_pub:{opp_id})."""
    opp_id = _parse_opp_id_from_callback(callback.data, "confirm_pub:")
    if opp_id is None:
        await _safe_answer_callback(
            callback, "Invalid opportunity ID.", show_alert=True, bot=bot
        )
        return

    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(callback)
    sell_price: Optional[Decimal] = None
    title_en: Optional[str] = None
    title_ru: Optional[str] = None
    desc_en: Optional[str] = None
    desc_ru: Optional[str] = None
    category_id: Optional[int] = None
    subcategory_id: Optional[int] = None
    category_name: Optional[str] = None

    draft: dict[str, Any] = {}
    if state is not None:
        draft = await state.get_data()
    if draft.get("opp_id") != opp_id:
        async with sf() as session:
            db_draft = await _load_publish_draft(session, opp_id)
        if db_draft is not None:
            draft = db_draft
        elif state is not None:
            await _safe_answer_callback(
                callback,
                "Draft expired or inactive. Tap Preview again.",
                show_alert=True,
                bot=bot,
            )
            await _reply_callback(
                callback,
                f"⚠️ No active draft found for Opportunity #{opp_id}. "
                "Tap [👁️ معاينة وتعديل قبل النشر] on the Deal Card first.",
                bot=bot,
            )
            return

    if draft.get("opp_id") == opp_id:
        if draft.get("sell_price_usd") is not None:
            sell_price = _d2(draft["sell_price_usd"])
        title_en = draft.get("title_en")
        title_ru = draft.get("title_ru")
        desc_en = draft.get("description_en")
        desc_ru = draft.get("description_ru")
        raw_cid = draft.get("category_id")
        if raw_cid is not None:
            try:
                cid_val = int(raw_cid)
                if cid_val > 0:
                    category_id = cid_val
            except (TypeError, ValueError):
                category_id = None
        raw_sub = draft.get("subcategory_id")
        if raw_sub is not None:
            try:
                sub_val = int(raw_sub)
                if sub_val > 0:
                    subcategory_id = sub_val
            except (TypeError, ValueError):
                subcategory_id = None
        if draft.get("category_name"):
            category_name = str(draft["category_name"])

    await _safe_answer_callback(callback, "Publishing to Plati...", bot=bot)

    ok, reply_text = await publish_opportunity_listing(
        opp_id,
        session_factory=sf,
        digiseller_client=digiseller_client,
        custom_sell_price_usd=sell_price,
        custom_title_en=title_en,
        custom_title_ru=title_ru,
        custom_description_en=desc_en,
        custom_description_ru=desc_ru,
        custom_category_id=category_id,
        custom_subcategory_id=subcategory_id,
        custom_category_name=category_name,
    )
    if ok:
        if state is not None:
            await state.clear()
        if actor_uid is not None:
            async with sf() as session:
                await _delete_setting(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{actor_uid}")
    else:
        logger.warning("Confirm publish failed for opp #{}: {}", opp_id, reply_text)
    await _reply_callback(callback, reply_text, bot=bot)


async def cb_quick_publish(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """Handle [⚡ نشر فوري] (quick_pub:{opp_id}) with live profit/breakeven guard & zero-touch setup."""
    opp_id = _parse_opp_id_from_callback(callback.data, "quick_pub:")
    if opp_id is None:
        await _safe_answer_callback(
            callback, "Invalid opportunity ID.", show_alert=True, bot=bot
        )
        return

    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(callback)
    async with sf() as session:
        if await is_panic_stopped(session):
            await _safe_answer_callback(callback, "PANIC_STOP active.", bot=bot)
            await _reply_callback(
                callback,
                "⛔ PANIC_STOP is active — publishing blocked. Run /resume first.\n"
                "الإيقاف الطارئ مفعل — تم منع النشر.",
                bot=bot,
            )
            return

        opp = await session.get(MarketOpportunity, opp_id)
        if opp is None:
            await _safe_answer_callback(
                callback, f"Opportunity #{opp_id} not found.", show_alert=True, bot=bot
            )
            return
        game = await session.get(XboxGame, opp.xbox_product_id)
        if game is None:
            await _safe_answer_callback(
                callback, f"XboxGame {opp.xbox_product_id} not found.", show_alert=True, bot=bot
            )
            return

        sell_price = _d2(opp.suggested_sell_price_usd)
        xbox_cost = _resolve_xbox_cost(game)
        funding_rate = Decimal(str(opp.effective_funding_rate))
        breakeven = calculate_breakeven_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=funding_rate,
            total_fee_pct=settings.total_fee_decimal,
        )
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=funding_rate,
            total_fee_pct=settings.total_fee_decimal,
        )
        if sell_price < breakeven or net_profit <= Decimal("0.00"):
            msg = (
                f"⛔ Safety guard blocked Quick Publish for #{opp_id}: "
                f"sell ${sell_price:.2f} <= breakeven ${breakeven:.2f} "
                f"(net profit ${net_profit:.2f})."
            )
            await _safe_answer_callback(callback, "Unsafe price vs breakeven.", show_alert=True, bot=bot)
            await _reply_callback(callback, msg, bot=bot)
            return

        portal_url = _resolve_portal_url()
        comp_ids = await _collect_competitor_ids(session, opp)
        explicit_subcat_id = await _resolve_optional_subcategory_id(session)
        game_data = _build_game_data(game)

    await _safe_answer_callback(callback, "Quick publishing to Plati...", bot=bot)

    category_id, subcategory_id, category_name, _ = await resolve_consensus_plati_category(
        game_title=game_data.title,
        competitor_ids=comp_ids,
        digiseller_client=digiseller_client,
        explicit_subcategory_id=explicit_subcat_id,
    )
    copy = await generate_listing_copy(game_data, portal_url)

    ok, reply_text = await publish_opportunity_listing(
        opp_id,
        session_factory=sf,
        digiseller_client=digiseller_client,
        custom_sell_price_usd=sell_price,
        custom_title_en=copy.title_en,
        custom_title_ru=copy.title_ru,
        custom_description_en=copy.description_en,
        custom_description_ru=copy.description_ru,
        custom_category_id=category_id,
        custom_subcategory_id=subcategory_id,
        custom_category_name=category_name,
    )
    if ok:
        if state is not None:
            await state.clear()
        if actor_uid is not None:
            async with sf() as session:
                await _delete_setting(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{actor_uid}")
    else:
        logger.warning("Quick publish failed for opp #{}: {}", opp_id, reply_text)
    await _reply_callback(callback, reply_text, bot=bot)


async def _load_active_draft_for_opp(
    callback: CallbackQuery,
    state: Optional[FSMContext],
    opp_id: Optional[int],
    *,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> Optional[dict[str, Any]]:
    if opp_id is None:
        await _safe_answer_callback(
            callback, "Invalid opportunity ID.", show_alert=True, bot=bot
        )
        return None
    draft: dict[str, Any] = await state.get_data() if state is not None else {}
    if draft.get("opp_id") != opp_id:
        sf = resolve_session_factory(session_factory)
        async with sf() as session:
            db_draft = await _load_publish_draft(session, opp_id)
        if db_draft is not None:
            draft = db_draft
            if state is not None:
                await state.update_data(**db_draft)
        elif state is None:
            return {"opp_id": opp_id}
        else:
            await _safe_answer_callback(
                callback,
                "Draft session expired. Tap Preview again.",
                show_alert=True,
                bot=bot,
            )
            await _reply_callback(
                callback,
                f"⚠️ Draft session expired for Opportunity #{opp_id}. "
                "Tap [👁️ معاينة وتعديل قبل النشر] again.",
                bot=bot,
            )
            return None
    return draft


async def cb_draft_edit_price(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [💰 تعديل السعر] (draft_edit_price:{opp_id})."""
    opp_id = _parse_opp_id_from_callback(callback.data, "draft_edit_price:")
    draft = await _load_active_draft_for_opp(
        callback, state, opp_id, bot=bot, session_factory=session_factory
    )
    if draft is None:
        return
    assert opp_id is not None

    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(callback)
    async with sf() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        game = await session.get(XboxGame, opp.xbox_product_id) if opp is not None else None
        if opp is not None and game is not None:
            await _save_admin_draft_edit(session, actor_uid, opp_id, "draft_edit_price")

    if opp is None or game is None:
        if state is not None:
            await state.clear()
        await _safe_answer_callback(
            callback, f"Opportunity #{opp_id} not found.", show_alert=True, bot=bot
        )
        return

    if state is not None:
        await state.set_state(DealDraftStates.waiting_for_price)

    xbox_cost = _resolve_xbox_cost(game)
    funding_rate = Decimal(str(opp.effective_funding_rate))
    min_safe_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        min_profit_usd=settings.min_net_profit_decimal,
        total_fee_pct=settings.total_fee_decimal,
    )
    current_draft_price = _d2(draft.get("sell_price_usd") or opp.suggested_sell_price_usd)

    await _safe_answer_callback(callback, bot=bot)
    await _reply_callback(
        callback,
        f"💰 Edit Draft Price for Opportunity #{opp_id} | تعديل سعر المسودة\n\n"
        f"🎮 {game.title} ({game.product_id})\n"
        f"• Current Draft Price: ${current_draft_price:.2f}\n"
        f"• Xbox US Cost: ${xbox_cost:.2f} (rate={_format_rate_str(funding_rate)})\n"
        f"• Min Price for ${settings.MIN_NET_PROFIT_USD:.2f} Profit: ${min_safe_price:.2f}\n\n"
        "👉 Send your custom USD sell price (e.g. 24.99) or /cancel:\n"
        "أرسل السعر الجديد بالدولار (أو /cancel للإلغاء):",
        bot=bot,
    )


async def _update_draft_and_reshow_preview(
    message: Message,
    state: Optional[FSMContext],
    session_factory: Optional[SessionFactory],
    updates: dict[str, Any],
) -> None:
    """Persist draft edits in DB & FSM, clear edit intent, and re-send Draft Preview."""
    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(message)
    draft: dict[str, Any] = await state.get_data() if state is not None else {}
    opp_id = draft.get("opp_id")

    if not isinstance(opp_id, int):
        async with sf() as session:
            edit_intent = await _load_admin_draft_edit(session, actor_uid)
            if edit_intent is not None and isinstance(edit_intent.get("opp_id"), int):
                opp_id = int(edit_intent["opp_id"])
                db_draft = await _load_publish_draft(session, opp_id)
                if db_draft is not None:
                    draft = db_draft

    if not isinstance(opp_id, int):
        if state is not None:
            await state.clear()
        await message.answer("❌ Draft session expired. Tap Preview again.")
        return

    async with sf() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        game = await session.get(XboxGame, opp.xbox_product_id) if opp is not None else None
        if opp is None or game is None:
            await _delete_setting(session, f"{PUBLISH_DRAFT_PREFIX}{opp_id}")
            if actor_uid is not None:
                await _delete_setting(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{actor_uid}")
            if state is not None:
                await state.clear()
            await message.answer(f"❌ Opportunity #{opp_id} no longer exists.")
            return

        db_draft = await _load_publish_draft(session, opp_id)
        if db_draft is not None:
            merged_draft = dict(db_draft)
            merged_draft.update(draft)
        else:
            merged_draft = dict(draft)
        if updates:
            merged_draft.update(updates)
        await _save_publish_draft(session, opp_id, merged_draft)
        if actor_uid is not None:
            await _delete_setting(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{actor_uid}")

    if state is not None:
        await state.update_data(**merged_draft)
        await state.set_state(DealDraftStates.reviewing)

    preview_text = _format_draft_preview_text(opp=opp, game=game, draft_data=merged_draft)
    await _answer_or_send_text(
        message,
        preview_text,
        reply_markup=build_draft_preview_keyboard(opp_id),
    )


async def _handle_bilingual_draft_input(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory],
    *,
    en_field: str,
    ru_field: str,
    empty_prompt: str,
) -> None:
    if not message.text:
        await message.answer(empty_prompt)
        return

    try:
        en_val, ru_val = _parse_bilingual_override(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}")
        return

    updates: dict[str, Any] = {}
    if en_val is not None:
        updates[en_field] = en_val
    if ru_val is not None:
        updates[ru_field] = ru_val
    await _update_draft_and_reshow_preview(message, state, session_factory, updates)


async def fsm_draft_price_input(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Update draft sell price in FSM, recalculate profit via pricing.py, and re-show preview."""
    if not message.text:
        await message.answer("❌ Please send a numeric USD price (e.g. 24.99) or /cancel.")
        return

    try:
        custom_price = _parse_custom_usd_price(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}")
        return

    await _update_draft_and_reshow_preview(
        message,
        state,
        session_factory,
        {"sell_price_usd": str(custom_price)},
    )


async def cb_draft_edit_title(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [📝 تعديل العنوان] (draft_edit_title:{opp_id})."""
    opp_id = _parse_opp_id_from_callback(callback.data, "draft_edit_title:")
    draft = await _load_active_draft_for_opp(
        callback, state, opp_id, bot=bot, session_factory=session_factory
    )
    if draft is None:
        return
    assert opp_id is not None

    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(callback)
    async with sf() as session:
        await _save_admin_draft_edit(session, actor_uid, opp_id, "draft_edit_title")

    if state is not None:
        await state.set_state(DealDraftStates.waiting_for_title)

    await _safe_answer_callback(callback, bot=bot)
    await _reply_callback(
        callback,
        f"📝 Edit Draft Title for Opportunity #{opp_id} | تعديل عنوان العرض\n\n"
        f"• Current EN: {draft.get('title_en', '')}\n"
        f"• Current RU: {draft.get('title_ru', '')}\n\n"
        "👉 Send the new title (applies to both EN & RU, or send two lines 'EN: ...' and 'RU: ...') or /cancel:\n"
        "أرسل العنوان الجديد (أو سطرين EN: و RU:):",
        bot=bot,
    )


async def fsm_draft_title_input(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Update draft EN/RU title in FSM/DB and re-show Draft Preview."""
    await _handle_bilingual_draft_input(
        message,
        state,
        session_factory,
        en_field="title_en",
        ru_field="title_ru",
        empty_prompt="❌ Please send the new title as text (or /cancel).",
    )


async def cb_draft_edit_desc(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [📄 تعديل الوصف] (draft_edit_desc:{opp_id})."""
    opp_id = _parse_opp_id_from_callback(callback.data, "draft_edit_desc:")
    draft = await _load_active_draft_for_opp(
        callback, state, opp_id, bot=bot, session_factory=session_factory
    )
    if draft is None:
        return
    assert opp_id is not None

    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(callback)
    async with sf() as session:
        await _save_admin_draft_edit(session, actor_uid, opp_id, "draft_edit_desc")

    if state is not None:
        await state.set_state(DealDraftStates.waiting_for_description)

    await _safe_answer_callback(callback, bot=bot)
    await _reply_callback(
        callback,
        f"📄 Edit Draft Description for Opportunity #{opp_id} | تعديل وصف العرض\n\n"
        "👉 Send the new description (applies to both EN & RU, or start with 'EN:' / 'RU:' sections) or /cancel:\n"
        "أرسل الوصف الجديد (أو ابدأ بـ EN: و RU:):",
        bot=bot,
    )


async def fsm_draft_desc_input(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Update draft EN/RU description in FSM/DB and re-show Draft Preview."""
    await _handle_bilingual_draft_input(
        message,
        state,
        session_factory,
        en_field="description_en",
        ru_field="description_ru",
        empty_prompt="❌ Please send the new description as text (or /cancel).",
    )


async def fsm_draft_edit_fallback(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> Any:
    """Recover draft edit input from DB SystemSetting when MemoryStorage reset across serverless cold start."""
    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_uid(message)
    async with sf() as session:
        edit_intent = await _load_admin_draft_edit(session, actor_uid)
        if edit_intent is None:
            return UNHANDLED
        action = str(edit_intent.get("action") or "")
        opp_id = edit_intent.get("opp_id")
        db_draft = (
            await _load_publish_draft(session, int(opp_id))
            if isinstance(opp_id, int) and opp_id > 0
            else None
        )

    if db_draft is not None and state is not None:
        await state.update_data(**db_draft)
    elif state is not None and isinstance(opp_id, int) and opp_id > 0:
        await state.update_data(opp_id=opp_id)

    if action == "draft_edit_price":
        await fsm_draft_price_input(message, state, session_factory=session_factory)
        return None
    if action == "draft_edit_title":
        await fsm_draft_title_input(message, state, session_factory=session_factory)
        return None
    if action == "draft_edit_desc":
        await fsm_draft_desc_input(message, state, session_factory=session_factory)
        return None
    return UNHANDLED


async def cb_draft_cancel(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [❌ إلغاء] (draft_cancel:{opp_id}) without altering DB opportunity status."""
    opp_id = _parse_opp_id_from_callback(callback.data, "draft_cancel:")
    actor_uid = _extract_actor_uid(callback)
    sf = resolve_session_factory(session_factory)
    async with sf() as session:
        if opp_id is not None:
            await _delete_setting(session, f"{PUBLISH_DRAFT_PREFIX}{opp_id}")
        if actor_uid is not None:
            await _delete_setting(session, f"{ADMIN_DRAFT_EDIT_PREFIX}{actor_uid}")

    if state is not None:
        await state.clear()
    await _safe_answer_callback(callback, "Draft cancelled.", bot=bot)
    await _reply_callback(
        callback,
        "❎ Draft cancelled | تم إلغاء المسودة (حالة الفرصة لم تتغير).",
        bot=bot,
    )


async def cb_edit_price(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [✏️ تعديل السعر] (edit_price:{opp_id}): enter custom price FSM."""
    opp_id = _parse_opp_id_from_callback(callback.data, "edit_price:")
    if opp_id is None:
        await _safe_answer_callback(callback, "Invalid opportunity ID.", show_alert=True, bot=bot)
        return

    sf = resolve_session_factory(session_factory)
    async with sf() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        if opp is None:
            await _safe_answer_callback(
                callback, f"Opportunity #{opp_id} not found.", show_alert=True, bot=bot
            )
            return
        if opp.status == OpportunityStatus.published.value:
            await _safe_answer_callback(callback, "Already published.", bot=bot)
            await _reply_callback(
                callback,
                f"ℹ️ Opportunity #{opp_id} is already published.",
                bot=bot,
            )
            return
        game = await session.get(XboxGame, opp.xbox_product_id)

    if game is None:
        await _safe_answer_callback(callback, "XboxGame not found.", show_alert=True, bot=bot)
        return

    if state is not None:
        await state.clear()
        await state.set_state(DealEditStates.waiting_for_custom_price)
        await state.update_data(opp_id=opp_id)

    xbox_cost = _resolve_xbox_cost(game)
    funding_rate = Decimal(str(opp.effective_funding_rate))
    min_safe_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        min_profit_usd=settings.min_net_profit_decimal,
        total_fee_pct=settings.total_fee_decimal,
    )

    await _safe_answer_callback(callback, bot=bot)
    await _reply_callback(
        callback,
        f"✏️ Edit Sell Price for Opportunity #{opp_id} | تعديل سعر البيع\n\n"
        f"🎮 {game.title} ({game.product_id})\n"
        f"• Xbox US Cost: ${xbox_cost:.2f} (rate={_format_rate_str(funding_rate)})\n"
        f"• Current Suggested Price: ${opp.suggested_sell_price_usd:.2f}\n"
        f"• Lowest Plati Competitor: ${opp.lowest_plati_key_price_usd:.2f}\n"
        f"• Min Price for ${settings.MIN_NET_PROFIT_USD:.2f} Profit: ${min_safe_price:.2f}\n\n"
        "👉 Send your custom USD sell price (e.g. 24.99) or /cancel:\n"
        "أرسل السعر المخصص بالدولار (أو /cancel للإلغاء):",
        bot=bot,
    )


async def fsm_custom_price_input(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Validate custom USD price, recalculate profit via pricing.py, warn if < $3.50."""
    if not message.text:
        await message.answer("❌ Please send a numeric USD price (e.g. 24.99) or /cancel.")
        return

    try:
        custom_price = _parse_custom_usd_price(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}")
        return
    data = await state.get_data()
    opp_id = data.get("opp_id")
    if not isinstance(opp_id, int):
        await state.clear()
        await message.answer("❌ Price edit session expired. Click Edit Price again.")
        return

    sf = resolve_session_factory(session_factory)
    async with sf() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        if opp is None:
            await state.clear()
            await message.answer(f"❌ Opportunity #{opp_id} no longer exists.")
            return
        game = await session.get(XboxGame, opp.xbox_product_id)
        if game is None:
            await state.clear()
            await message.answer(f"❌ XboxGame {opp.xbox_product_id} no longer exists.")
            return

    xbox_cost = _resolve_xbox_cost(game)
    funding_rate = Decimal(str(opp.effective_funding_rate))
    net_profit = calculate_net_profit(
        sell_price_usd=custom_price,
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        total_fee_pct=settings.total_fee_decimal,
    )
    min_profit = settings.min_net_profit_decimal
    min_safe_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=funding_rate,
        min_profit_usd=min_profit,
        total_fee_pct=settings.total_fee_decimal,
    )

    await state.set_state(DealEditStates.confirm_custom_price)
    await state.update_data(opp_id=opp_id, custom_price_usd=str(custom_price))

    lines = [
        f"🧮 Custom Price Recalculation | إعادة حساب الربح (#{opp_id})\n",
        f"🎮 {game.title} ({game.product_id})",
        f"• Custom Sell Price: ${custom_price:.2f}",
        f"• Xbox US Price: ${xbox_cost:.2f} (rate={_format_rate_str(funding_rate)})",
        f"• Expected Net Profit (after {_format_fee_pct_label(settings.total_fee_decimal)}% fees): ${net_profit:.2f}",
    ]

    if net_profit < min_profit:
        lines.append(
            f"\n⚠️ WARNING | تحذير: Net profit ${net_profit:.2f} is below "
            f"MIN_NET_PROFIT_USD (${min_profit:.2f})!"
        )
        lines.append(f"• Recommended minimum sell price for ${min_profit:.2f} profit: ${min_safe_price:.2f}")
        if net_profit < Decimal("0"):
            lines.append("🚨 LOSS ALERT: Selling at this price loses money!")

    lines.append("\nConfirm publishing at this price? | هل تؤكد النشر بهذا السعر؟")

    await message.answer(
        "\n".join(lines),
        reply_markup=build_price_confirm_keyboard(opp_id, custom_price),
    )


async def cb_confirm_custom_price(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """Handle [✅ تأكيد النشر] (confirm_price:{opp_id}:{price})."""
    if not callback.data or not callback.data.startswith("confirm_price:"):
        await _safe_answer_callback(callback, "Invalid confirmation payload.", show_alert=True, bot=bot)
        return

    parts = callback.data.split(":")
    try:
        opp_id = int(parts[1])
    except (IndexError, ValueError):
        await _safe_answer_callback(callback, "Invalid opportunity ID.", show_alert=True, bot=bot)
        return

    custom_price: Optional[Decimal] = None
    if len(parts) >= 3 and parts[2].strip():
        try:
            custom_price = _d2(parts[2].strip())
        except (InvalidOperation, ValueError):
            custom_price = None

    if custom_price is None and state is not None:
        fsm_data = await state.get_data()
        raw_fsm_price = fsm_data.get("custom_price_usd")
        if raw_fsm_price is not None:
            try:
                custom_price = _d2(raw_fsm_price)
            except (InvalidOperation, ValueError):
                custom_price = None

    if custom_price is None or custom_price <= Decimal("0"):
        await _safe_answer_callback(
            callback, "Missing custom price. Please click Edit Price again.", show_alert=True, bot=bot
        )
        return

    if state is not None:
        await state.clear()

    sf = resolve_session_factory(session_factory)
    await _safe_answer_callback(callback, "Publishing at custom price...", bot=bot)
    _, reply_text = await publish_opportunity_listing(
        opp_id,
        session_factory=sf,
        digiseller_client=digiseller_client,
        custom_sell_price_usd=custom_price,
    )
    await _reply_callback(callback, reply_text, bot=bot)


async def fsm_confirm_custom_price_text(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """Allow text confirmation ('confirm'/'yes'/'نعم') in confirm_custom_price state."""
    if not message.text:
        return
    token = message.text.strip().lower()
    if token in {"no", "cancel", "abort", "لا", "الغاء", "إلغاء"}:
        await state.clear()
        await message.answer("❎ Custom price publish cancelled | تم إلغاء النشر.")
        return

    if token not in {"yes", "y", "confirm", "ok", "publish", "نعم", "تأكيد", "نشر"}:
        await message.answer(
            "👉 Click [✅ تأكيد النشر] or reply 'confirm' to publish, or send /cancel."
        )
        return

    data = await state.get_data()
    opp_id = data.get("opp_id")
    raw_price = data.get("custom_price_usd")
    await state.clear()

    if not isinstance(opp_id, int) or raw_price is None:
        await message.answer("❌ Price confirmation session expired.")
        return

    sf = resolve_session_factory(session_factory)
    _, reply_text = await publish_opportunity_listing(
        opp_id,
        session_factory=sf,
        digiseller_client=digiseller_client,
        custom_sell_price_usd=_d2(raw_price),
    )
    await message.answer(reply_text)


async def cb_cancel_edit(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
) -> None:
    """Handle [❌ إلغاء] (cancel_edit:{opp_id})."""
    if state is not None:
        await state.clear()
    await _safe_answer_callback(callback, "Cancelled.", bot=bot)
    await _reply_callback(callback, "❎ Price edit cancelled | تم إلغاء تعديل السعر.", bot=bot)


async def cb_ignore_7d(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """Handle [⏳ تجاهل 7 أيام] (ignore7d:{opp_id})."""
    opp_id = _parse_opp_id_from_callback(callback.data, "ignore7d:")
    if opp_id is None:
        await _safe_answer_callback(callback, "Invalid opportunity ID.", show_alert=True, bot=bot)
        return

    if state is not None:
        await state.clear()

    sf = resolve_session_factory(session_factory)
    until_dt = datetime.now(tz=timezone.utc) + timedelta(days=IGNORE_DAYS)

    async with sf() as session:
        opp = await session.scalar(
            select(MarketOpportunity)
            .where(MarketOpportunity.id == opp_id)
            .with_for_update()
        )
        if opp is None:
            await _safe_answer_callback(
                callback, f"Opportunity #{opp_id} not found.", show_alert=True, bot=bot
            )
            return
        if opp.status == OpportunityStatus.published.value:
            await _safe_answer_callback(callback, "Already published.", bot=bot)
            await _reply_callback(
                callback,
                f"ℹ️ Opportunity #{opp_id} is already published and was not ignored.",
                bot=bot,
            )
            return
        opp.status = OpportunityStatus.ignored_until.value
        opp.ignored_until = until_dt
        xbox_pid = opp.xbox_product_id

    await _safe_answer_callback(callback, "Ignored for 7 days.", bot=bot)
    await _reply_callback(
        callback,
        f"⏳ Opportunity #{opp_id} ({xbox_pid}) ignored for 7 days "
        f"(until {until_dt.strftime('%Y-%m-%d %H:%M UTC')}).\n"
        f"تم تجاهل الفرصة #{opp_id} لمدة 7 أيام.",
        bot=bot,
    )


async def _reject_opportunity(
    opp_id: int,
    *,
    session_factory: SessionFactory,
) -> tuple[bool, str]:
    async with session_factory() as session:
        opp = await session.scalar(
            select(MarketOpportunity)
            .where(MarketOpportunity.id == opp_id)
            .with_for_update()
        )
        if opp is None:
            return False, f"❌ Opportunity #{opp_id} not found."
        if opp.status == OpportunityStatus.published.value:
            return (
                False,
                f"ℹ️ Opportunity #{opp_id} is already published and cannot be rejected.",
            )
        opp.status = OpportunityStatus.rejected.value
        xbox_pid = opp.xbox_product_id

    return (
        True,
        f"❌ Opportunity #{opp_id} ({xbox_pid}) marked as rejected.\n"
        f"تم رفض الفرصة #{opp_id}.",
    )


async def cb_reject_deal(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """Handle [❌ رفض] (reject:{opp_id})."""
    opp_id = _parse_opp_id_from_callback(callback.data, "reject:")
    if opp_id is None:
        await _safe_answer_callback(callback, "Invalid opportunity ID.", show_alert=True, bot=bot)
        return

    if state is not None:
        await state.clear()

    sf = resolve_session_factory(session_factory)
    ok, reply_text = await _reject_opportunity(opp_id, session_factory=sf)
    await _safe_answer_callback(callback, "Rejected." if ok else reply_text, bot=bot)
    await _reply_callback(callback, reply_text, bot=bot)


async def cmd_approve_opportunity(
    message: Message,
    command: CommandObject,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """/approve <opportunity_id> convenience command (CONTRACTS.md §5.1)."""
    raw = (command.args or "").strip()
    try:
        opp_id = int(raw)
        if opp_id <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Usage: /approve <opportunity_id>")
        return

    sf = resolve_session_factory(session_factory)
    _, reply_text = await publish_opportunity_listing(
        opp_id,
        session_factory=sf,
        digiseller_client=digiseller_client,
    )
    await send_telegram_text(message.bot, message.chat.id, reply_text) if (
        len(reply_text) > 3800 and message.bot is not None
    ) else await message.answer(reply_text)


async def cmd_reject_opportunity(
    message: Message,
    command: CommandObject,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/reject <opportunity_id> convenience command (CONTRACTS.md §5.1)."""
    raw = (command.args or "").strip()
    try:
        opp_id = int(raw)
        if opp_id <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Usage: /reject <opportunity_id>")
        return

    sf = resolve_session_factory(session_factory)
    _, reply_text = await _reject_opportunity(opp_id, session_factory=sf)
    await message.answer(reply_text)


# ------------------------------------------------------------------ #
#  Router Builder                                                      #
# ------------------------------------------------------------------ #


def build_deal_cards_router(admin_id: Optional[int] = None) -> Router:
    """Create a Router handling Deal Card inline callbacks and price-edit FSM."""
    router = Router(name="deal_cards")
    admin_filter = AdminOnlyFilter(admin_id=admin_id)
    router.message.filter(admin_filter)
    router.callback_query.filter(admin_filter)

    # Inline button callbacks
    router.callback_query.register(cb_preview_deal, F.data.startswith("preview:"))
    router.callback_query.register(cb_quick_publish, F.data.startswith("quick_pub:"))
    router.callback_query.register(cb_approve_deal, F.data.startswith("approve:"))
    router.callback_query.register(cb_confirm_publish, F.data.startswith("confirm_pub:"))
    router.callback_query.register(
        cb_draft_edit_price, F.data.startswith("draft_edit_price:")
    )
    router.callback_query.register(
        cb_draft_edit_title, F.data.startswith("draft_edit_title:")
    )
    router.callback_query.register(
        cb_draft_edit_desc, F.data.startswith("draft_edit_desc:")
    )
    router.callback_query.register(cb_draft_cancel, F.data.startswith("draft_cancel:"))
    router.callback_query.register(cb_edit_price, F.data.startswith("edit_price:"))
    router.callback_query.register(
        cb_confirm_custom_price, F.data.startswith("confirm_price:")
    )
    router.callback_query.register(cb_cancel_edit, F.data.startswith("cancel_edit:"))
    router.callback_query.register(cb_ignore_7d, F.data.startswith("ignore7d:"))
    router.callback_query.register(cb_reject_deal, F.data.startswith("reject:"))

    # Convenience slash commands matching CONTRACTS.md §5.1
    router.message.register(cmd_approve_opportunity, Command("approve"))
    router.message.register(cmd_reject_opportunity, Command("reject"))

    # FSM state handlers for custom sell price editing and pre-publish draft editing
    non_cmd = ~F.text.startswith("/")
    router.message.register(
        fsm_custom_price_input,
        StateFilter(DealEditStates.waiting_for_custom_price),
        non_cmd,
    )
    router.message.register(
        fsm_confirm_custom_price_text,
        StateFilter(DealEditStates.confirm_custom_price),
        non_cmd,
    )
    router.message.register(
        fsm_draft_price_input,
        StateFilter(DealDraftStates.waiting_for_price),
        non_cmd,
    )
    router.message.register(
        fsm_draft_title_input,
        StateFilter(DealDraftStates.waiting_for_title),
        non_cmd,
    )
    router.message.register(
        fsm_draft_desc_input,
        StateFilter(DealDraftStates.waiting_for_description),
        non_cmd,
    )
    router.message.register(
        fsm_draft_edit_fallback,
        StateFilter(None),
        non_cmd,
    )

    return router
