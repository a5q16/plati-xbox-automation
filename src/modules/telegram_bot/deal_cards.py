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
import time
from typing import Any, Optional
from urllib.parse import quote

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
    generate_cover_image,
    generate_listing_copy,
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
DEFAULT_DIGISELLER_CATEGORY_ID = 20884
IGNORE_DAYS = 7

PUBLISH_DRAFT_PREFIX = "PUBLISH_DRAFT:"
PUBLISH_DRAFT_TTL_SECONDS = 86400  # 24 hours
ADMIN_DRAFT_EDIT_PREFIX = "ADMIN_DRAFT_EDIT:"
ADMIN_DRAFT_EDIT_TTL_SECONDS = 3600  # 1 hour
PUBLISH_CREATED_PID_PREFIX = "PUBLISH_CREATED_PID:"
_ADMIN_MANUAL_CODE_PREFIX = "ADMIN_MANUAL_CODE:"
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
    **kwargs: Any,
) -> Any:
    """Invoke a Digiseller follow-up call, retrying once after 2.0s on ``product-0`` lag."""
    try:
        res = fn(*args, **kwargs)
        if inspect.isawaitable(res):
            return await res
        return res
    except PanicStopError:
        raise
    except Exception as exc:
        if not _is_product_not_found_error(exc):
            raise
        logger.warning(
            "{} hit Digiseller product-0 / indexing lag ({}); retrying once after {:.1f}s...",
            action_name,
            exc,
            DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS,
        )
        await asyncio.sleep(DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS)
        res = fn(*args, **kwargs)
        if inspect.isawaitable(res):
            return await res
        return res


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


async def _resolve_category_ids(session: Any) -> tuple[int, Optional[int]]:
    raw_cat = await resolve_runtime_setting(
        session,
        "DIGISELLER_CATEGORY_ID",
        default=str(DEFAULT_DIGISELLER_CATEGORY_ID),
    )
    try:
        category_id = int(raw_cat)
    except ValueError:
        category_id = DEFAULT_DIGISELLER_CATEGORY_ID

    raw_sub = await resolve_runtime_setting(session, "DIGISELLER_SUBCATEGORY_ID", default="")
    subcategory_id: Optional[int] = None
    if raw_sub:
        try:
            subcategory_id = int(raw_sub)
        except ValueError:
            subcategory_id = None
    return category_id, subcategory_id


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
) -> str:
    badges_str = ", ".join(COVER_BADGES)
    desc_en_snippet = copy_desc_en[:500] + ("..." if len(copy_desc_en) > 500 else "")
    desc_ru_snippet = copy_desc_ru[:500] + ("..." if len(copy_desc_ru) > 500 else "")
    plati_url = build_plati_item_url(stored_product_id)
    portal_warn = _portal_example_warning(portal_url)
    warn_block = f"{portal_warn}\n\n" if portal_warn else ""
    return (
        f"🧪 [DRY_RUN PREVIEW] Listing Prepared | معاينة النشر (وضع المحاكاة)\n\n"
        f"{warn_block}"
        f"• Opportunity: #{opp_id} → published\n"
        f"• Xbox Store ID: {xbox_product_id}\n"
        f"• Digiseller Product ID: {stored_product_id} (simulated — no live Plati product created)\n"
        f"• Plati Listing URL (DRY_RUN): {plati_url}\n"
        f"• Category ID: {category_id} | Auto-Code Count: -1 (unlimited)\n"
        f"• Delivery Redirect URL: {portal_url}\n"
        f"• Sell Price: ${sell_price:.2f} | Expected Net Profit: ${net_profit:.2f}\n"
        f"• Cover Art: {len(cover_bytes):,} bytes PNG (badges: {badges_str})\n\n"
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
        category_id, subcategory_id = await _resolve_category_ids(session)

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
    try:
        async with resolve_digiseller_client(digiseller_client, session_factory) as client:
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
                product_id = await client.create_uniquefixed_product(
                    name=title_en,
                    price_usd=sell_price,
                    category_id=category_id,
                    description=desc_en,
                    subcategory_id=subcategory_id,
                    image_url=game_data.cover_image_url,
                    name_ru=title_ru,
                    description_ru=desc_ru,
                )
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
                    await _call_with_product0_retry(
                        "create_activation_help_option",
                        opt_fn,
                        product_id,
                        extra_price_usd=Decimal("2.00"),
                    )
                except PanicStopError:
                    raise
                except Exception as opt_exc:
                    logger.warning(
                        "Non-fatal create_activation_help_option failure for opp #{} product_id={}: {}",
                        opp_id,
                        product_id,
                        opt_exc,
                    )
                    option_warning = (
                        f"⚠️ Optional +$2 Activation Help parameter failed (non-fatal): {opt_exc}"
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

        listing = DigisellerListing(
            digiseller_product_id=stored_product_id,
            xbox_product_id=opp.xbox_product_id,
            current_price_usd=float(sell_price),
            is_active=True,
            category_id=category_id,
            subcategory_id=subcategory_id,
        )
        session.add(listing)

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
        )
        nonfatal_notes = [w for w in (delivery_form_warning, option_warning) if w]
        if nonfatal_notes:
            summary = "\n".join(nonfatal_notes) + f"\n\n{summary}"
        return True, summary

    plati_url = build_plati_item_url(stored_product_id)
    portal_warn = _portal_example_warning(portal_url)
    warnings = [w for w in (portal_warn, delivery_form_warning, option_warning) if w]
    warn_block = ("\n".join(warnings) + "\n\n") if warnings else ""
    return (
        True,
        f"✅ Published to Plati | تم النشر على Plati بنجاح\n\n"
        f"{warn_block}"
        f"• Digiseller Product ID: {stored_product_id}\n"
        f"• Plati Listing URL: {plati_url}\n"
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


async def pause_listings_from_alerts(
    *,
    session_factory: SessionFactory,
    digiseller_client: Optional[DigisellerClient],
    bot: Any,
    alerts: list[ListingPauseAlert],
    admin_id: Optional[int] = None,
) -> tuple[list[int], list[tuple[int, str]]]:
    """
    Pause every DigisellerListing flagged in ``alerts`` via DigisellerClient,
    mark ``is_active=False`` in DB, and send an urgent Telegram alert to admin.
    """
    if not alerts:
        return [], []

    target_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID
    paused_pids: list[int] = []
    failed: list[tuple[int, str]] = []

    async with resolve_digiseller_client(digiseller_client, session_factory) as client:
        for alert in alerts:
            pid = alert.digiseller_product_id
            try:
                await client.set_product_active(pid, False)
            except Exception as exc:
                logger.error(
                    "Expiry/Margin Guard failed to pause Digiseller product_id={}: {}",
                    pid,
                    exc,
                )
                failed.append((pid, str(exc)))
                if bot is not None and target_admin > 0:
                    await send_telegram_text(
                        bot,
                        target_admin,
                        f"🚨 URGENT: Failed to pause listing #{pid} ({alert.title})\n"
                        f"• Reason: {alert.reason} — {alert.detail}\n"
                        f"• Error: {exc}\n"
                        "Listing remains active in DB for retry!",
                    )
                continue

            async with session_factory() as session:
                listing = await session.scalar(
                    select(DigisellerListing)
                    .where(DigisellerListing.id == alert.listing_id)
                    .with_for_update()
                )
                if listing is not None:
                    listing.is_active = False

            paused_pids.append(pid)
            sale_end_str = (
                alert.sale_end_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                if alert.sale_end_at is not None
                else "N/A"
            )
            mode_note = "\n• Mode: DRY_RUN=True (API pause simulated; DB marked inactive)" if settings.DRY_RUN else ""
            if bot is not None and target_admin > 0:
                await send_telegram_text(
                    bot,
                    target_admin,
                    f"🚨 URGENT LISTING PAUSED | إيقاف عرض عاجل\n\n"
                    f"• Game: {alert.title} ({alert.xbox_product_id})\n"
                    f"• Digiseller Product ID: {pid}\n"
                    f"• Reason: {alert.reason}\n"
                    f"• Detail: {alert.detail}\n"
                    f"• Listing Price: ${alert.current_listing_price_usd:.2f} | "
                    f"Xbox Cost: ${alert.current_xbox_cost_usd:.2f}\n"
                    f"• Current Net Profit: ${alert.current_net_profit_usd:.2f}\n"
                    f"• Sale End (UTC): {sale_end_str}{mode_note}",
                )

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

    lines = [
        f"📝 Draft Preview | معاينة المسودة قبل النشر (#{opp.id}){mode_tag}\n",
        f"🎮 {game.title} ({game.product_id})",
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
        category_id, _ = await _resolve_category_ids(session)
        game_data = _build_game_data(game)
        sell_price = _d2(opp.suggested_sell_price_usd)

    await _safe_answer_callback(callback, "Preparing draft preview...", bot=bot)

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
    _ = digiseller_client
    await cb_preview_deal(
        callback,
        bot=bot,
        session_factory=session_factory,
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
