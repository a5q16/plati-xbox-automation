"""
src/modules/ms_gifter_worker/assisted_fulfillment.py
====================================================
Assisted Manual Fulfillment + Outlook OAuth2 Auto-Capture workflow (Module E).

Replaces full Playwright auto-purchasing with a safer, ban-free workflow:
  1. ``dispatch_assisted_order`` locks the Order, verifies idempotency and
     PANIC_STOP, selects the safest MSAccount via ``select_best_ms_account()``,
     and sends an interactive Admin Fulfillment Card to Telegram with
     tap-to-copy account credentials and direct Xbox US Store link.
  2. Inline Telegram callbacks let the admin:
       - Auto-pull the 25-char Xbox gift key from Outlook OAuth2 (up to 3m / 10s)
       - Paste the 25-char key manually via FSM
       - Fetch the latest Microsoft login security OTP via Outlook OAuth2
       - Switch to the next eligible MSAccount and refresh the card
  3. ``complete_order_delivery`` atomically persists the delivered key, updates
     MSAccount balance & 24h/14d quotas, posts the key + bilingual RU/EN bonus
     gift & honest-review invite to Digiseller order chat, and confirms to admin.
"""

from __future__ import annotations

import asyncio
import html
import inspect
import json
import re
import time
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, AsyncGenerator, Awaitable, Callable, Optional
from urllib.parse import quote

import httpx
from aiogram import F, Router
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.filters import BaseFilter, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.methods import SendMessage
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    TelegramObject,
    Update,
)
from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.exceptions import (
    OrderAlreadyProcessedError,
    OrderNotFoundError,
    PanicStopError,
)
from src.modules.ms_gifter_worker.account_selector import (
    is_account_over_soft_quota,
    select_eligible_ms_account,
)
from src.db.models import (
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MSAccountStatus,
    Order,
    OrderStatus,
    SystemSetting,
    XboxGame,
)
from src.db.session import get_session
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import (
    DigisellerClient,
    is_real_digiseller_unique_code,
)
from src.modules.ms_gifter_worker.account_parser import (
    decrypt_account_password,
    decrypt_account_secret,
    is_direct_proxy_url,
)
from src.modules.ms_gifter_worker.outlook_oauth import (
    DEFAULT_LOOKBACK_MINUTES,
    OutlookOAuthReader,
    XBOX_KEY_FULL_RE,
)

SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

_TWO_DP = Decimal("0.01")
XBOX_STORE_URL_TEMPLATE = "https://www.xbox.com/en-US/games/store/-/{product_id}"
MS_ORDER_HISTORY_URL = "https://account.microsoft.com/billing/orders"
DEFAULT_PULL_TIMEOUT_SECONDS = 180.0
DEFAULT_PULL_INTERVAL_SECONDS = 10.0
ADMIN_MANUAL_CODE_PREFIX = "ADMIN_MANUAL_CODE:"
_ADMIN_DRAFT_EDIT_PREFIX = "ADMIN_DRAFT_EDIT:"
_ADMIN_CHAT_REPLY_PREFIX = "ADMIN_CHAT_REPLY:"
MANUAL_CODE_TTL_SECONDS = 3600
MANUAL_DELIVERED_IN_CHAT = "MANUAL_DELIVERED_IN_CHAT"
AUDIT_DELIVERIES_KEY = "AUDIT_DELIVERIES"
AUDIT_DELIVERIES_MAX = 100

_ACTIVE_PULL_ORDERS: set[int] = set()
_REAL_XBOX_ID_RE = re.compile(r"^(?=.*[A-Z])(?=.*\d)[A-Z0-9]{12}$")


def is_real_xbox_product_id(xbox_product_id: Optional[str]) -> bool:
    """Return True for a real 12-char Microsoft Store ID (not synthetic MANUAL/M... placeholders)."""
    cleaned = (xbox_product_id or "").strip().upper()
    if not cleaned or cleaned.startswith("MANUAL") or re.fullmatch(r"M\d{11}", cleaned):
        return False
    return bool(_REAL_XBOX_ID_RE.fullmatch(cleaned))


class FulfillmentStates(StatesGroup):
    """FSM states for assisted order fulfillment."""

    waiting_for_manual_code = State()


class _AdminOnlyFilter(BaseFilter):
    """Router filter ensuring only ``TELEGRAM_ADMIN_ID`` matches."""

    def __init__(self, admin_id: Optional[int] = None) -> None:
        self._admin_id = admin_id

    async def __call__(self, event: TelegramObject) -> bool:
        expected_id = settings.TELEGRAM_ADMIN_ID if self._admin_id is None else self._admin_id
        target: Any = event.event if isinstance(event, Update) else event
        from_user = getattr(target, "from_user", None) if target is not None else None
        user_id = getattr(from_user, "id", None) if from_user is not None else None
        return (
            isinstance(user_id, int)
            and not isinstance(user_id, bool)
            and expected_id > 0
            and user_id == expected_id
        )


def resolve_session_factory(session_factory: Optional[SessionFactory]) -> SessionFactory:
    return session_factory if session_factory is not None else get_session


async def is_panic_stopped(session: AsyncSession) -> bool:
    setting = await session.get(SystemSetting, "PANIC_STOP")
    return setting is not None and setting.value.strip().lower() == "true"


@asynccontextmanager
async def resolve_digiseller_client(
    digiseller_client: Optional[DigisellerClient],
    session_factory: SessionFactory,
) -> AsyncGenerator[DigisellerClient, None]:
    if digiseller_client is not None:
        yield digiseller_client
        return

    async def _panic_checker() -> bool:
        async with session_factory() as session:
            return await is_panic_stopped(session)

    auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
    async with httpx.AsyncClient(timeout=20.0) as http:
        yield DigisellerClient(auth, http, panic_checker=_panic_checker)


# ------------------------------------------------------------------ #
#  Helpers & Formatting                                                #
# ------------------------------------------------------------------ #


def _d2(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(_TWO_DP, rounding=ROUND_HALF_UP)


def _resolve_xbox_price(game: Optional[XboxGame], fallback_sell_price: float = 0.0) -> Decimal:
    if game is None:
        return _d2(fallback_sell_price)
    if game.is_on_sale and game.us_sale_price_usd is not None:
        return _d2(game.us_sale_price_usd)
    return _d2(game.us_list_price_usd)


def normalize_and_validate_xbox_key(raw_key: str) -> str:
    """Normalize and strictly validate a 25-character Xbox redemption key."""
    normalized = raw_key.strip().upper()
    if not XBOX_KEY_FULL_RE.fullmatch(normalized):
        raise ValueError(
            "Invalid Xbox key format. Expected XXXXX-XXXXX-XXXXX-XXXXX-XXXXX (25 alphanumeric chars)."
        )
    return normalized


def build_xbox_store_url(
    xbox_product_id: str,
    *,
    game_title: Optional[str] = None,
) -> str:
    """Build direct Xbox Store URL for real 12-char IDs, else Microsoft Store search link."""
    cleaned_id = (xbox_product_id or "").strip()
    if is_real_xbox_product_id(cleaned_id):
        return XBOX_STORE_URL_TEMPLATE.format(product_id=cleaned_id)
    query = (game_title or cleaned_id or "Xbox").strip()
    return f"https://www.xbox.com/en-US/games/search?q={quote(query[:120])}"


def _get_account_auth_type(
    account: MSAccount,
    *,
    encryption_key: Optional[bytes] = None,
) -> str:
    try:
        payload = decrypt_account_secret(account, key=encryption_key)
        return str(payload.get("type") or "unknown")
    except Exception:
        return "unknown"


def _is_manual_account(
    account: MSAccount,
    *,
    encryption_key: Optional[bytes] = None,
) -> bool:
    return _get_account_auth_type(account, encryption_key=encryption_key) == "manual"


def build_order_chat_button(invoice_id: Optional[str]) -> Optional[InlineKeyboardButton]:
    """Build the [💬 رسالة للعميل في الشات] inline button when ``invoice_id`` fits Telegram callback limits."""
    clean_inv = (invoice_id or "").strip()
    if not clean_inv:
        return None
    cb_data = f"order_chat:{clean_inv}"
    if len(cb_data.encode("utf-8")) > 64:
        return None
    return InlineKeyboardButton(
        text="💬 رسالة للعميل في الشات",
        callback_data=cb_data,
    )


def build_order_chat_keyboard(invoice_id: Optional[str]) -> Optional[InlineKeyboardMarkup]:
    """Build a single-button inline keyboard to reply to a buyer in Digiseller chat."""
    btn = build_order_chat_button(invoice_id)
    if btn is None:
        return None
    return InlineKeyboardMarkup(inline_keyboard=[[btn]])


def build_fulfillment_keyboard(
    order_id: int,
    account_id: int,
    *,
    xbox_product_id: Optional[str] = None,
    game_title: Optional[str] = None,
    is_manual: Optional[bool] = None,
    auth_type: Optional[str] = None,
    invoice_id: Optional[str] = None,
) -> InlineKeyboardMarkup:
    """
    Build the mobile-first inline keyboard for an Admin Fulfillment Card:
      - Top direct URL buttons: Xbox US Store (or search link) + Microsoft Order History
      - Primary actions for all accounts: manual code entry & switch account
      - Secondary Outlook OAuth2 actions: only when account auth_type == 'outlook_oauth2'
      - Quick buyer Digiseller chat reply button: order_chat:{invoice_id}
    """
    rows: list[list[InlineKeyboardButton]] = []

    if (xbox_product_id and xbox_product_id.strip()) or game_title:
        is_real = is_real_xbox_product_id(xbox_product_id)
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        "🎮 فتح صفحة اللعبة على Xbox US"
                        if is_real
                        else "🔍 بحث عن اللعبة على Xbox US Store"
                    ),
                    url=build_xbox_store_url(
                        xbox_product_id or "", game_title=game_title
                    ),
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="🧾 فتح Order History لنسخ الكود",
                url=MS_ORDER_HISTORY_URL,
            )
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text="✍️ إدخال الكود يدوياً",
                callback_data=f"manual_code:{order_id}",
            ),
            InlineKeyboardButton(
                text="🔄 تبديل الحساب",
                callback_data=f"switch_acc:{order_id}",
            ),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text="✅ تم التسليم يدوياً (بدون إرسال رسالة)",
                callback_data=f"manual_done:{order_id}",
            )
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text="👨👩👧 إرسال عرض Family للعميل",
                callback_data=f"send_family_offer:{order_id}",
            )
        ]
    )

    if auth_type is not None:
        show_oauth = auth_type == "outlook_oauth2"
    elif is_manual is not None:
        show_oauth = not is_manual
    else:
        show_oauth = True

    if show_oauth:
        rows.append(
            [
                InlineKeyboardButton(
                    text="📡 سحب الكود تلقائياً من Outlook",
                    callback_data=f"pull_code:{order_id}",
                ),
                InlineKeyboardButton(
                    text="🔐 كود تحقق الدخول",
                    callback_data=f"get_otp:{account_id}",
                ),
            ]
        )

    chat_btn = build_order_chat_button(invoice_id)
    if chat_btn is not None:
        rows.append([chat_btn])

    return InlineKeyboardMarkup(inline_keyboard=rows)


def format_unique_code_badge(unique_code: Optional[str]) -> str:
    """Render the 1-line unique_code verification badge for Admin Fulfillment Cards."""
    if is_real_digiseller_unique_code(unique_code):
        clean = (unique_code or "").strip().upper()
        masked = f"{clean[:4]}...{clean[-4:]}"
        return f"🔐 Unique Code: VERIFIED ({html.escape(masked)})"
    return (
        "⚠️ Unique Code: NOT CAPTURED YET "
        "(wait for auto-redirect or ask buyer in chat before releasing key)"
    )


def format_fulfillment_card(
    *,
    order: Order,
    game: XboxGame,
    account: MSAccount,
    xbox_price_usd: Decimal,
    decrypted_password: str,
    is_manual: Optional[bool] = None,
) -> str:
    """Render the HTML-formatted Admin Fulfillment Card with tap-to-copy credentials."""
    store_url = build_xbox_store_url(order.xbox_product_id, game_title=game.title)
    store_label = (
        "🔗 <b>Xbox Store URL:</b>"
        if is_real_xbox_product_id(order.xbox_product_id)
        else "🔍 <b>Microsoft Store Search:</b>"
    )
    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    edition_label = f" ({html.escape(game.edition)})" if game.edition else ""
    manual_mode = _is_manual_account(account) if is_manual is None else is_manual
    unique_code_badge = format_unique_code_badge(order.unique_code)

    extra_account_lines: list[str] = []
    if manual_mode:
        extra_account_lines.append(
            "🔐 <b>Auth Mode:</b> Manual (بدون Outlook OAuth — أدخل الكود يدوياً بعد الشراء)"
        )
    if is_direct_proxy_url(account.proxy_url):
        extra_account_lines.append("🌐 <b>Proxy:</b> Direct / Manual (بدون بروكسي)")
    if is_account_over_soft_quota(account):
        extra_account_lines.append(
            f"⚠️ Soft Gift Quota Reached ({account.gifts_sent_24h}/{account.gifts_sent_14d}) — "
            "Try normal Gift first; if MS blocks it, click the Family Delivery button below."
        )
    elif getattr(account, "cooldown_until", None) is not None:
        cd = account.cooldown_until
        if cd.tzinfo is None:
            cd = cd.replace(tzinfo=timezone.utc)
        if cd > datetime.now(tz=timezone.utc):
            extra_account_lines.append(
                f"⚠️ Soft Cooldown Active (until {cd.strftime('%H:%M UTC')}) — "
                "Try normal Gift first; if MS blocks it, click the Family Delivery button below."
            )
    extra_block = (
        ("\n" + "\n".join(extra_account_lines)) if extra_account_lines else ""
    )

    return (
        f"🎁 <b>Order Fulfillment Card #{order.id}{mode_tag} | بطاقة تنفيذ الطلب</b>\n\n"
        f"🧾 <b>Order ID:</b> #{order.id}\n"
        f"📄 <b>Invoice ID:</b> <code>{html.escape(order.invoice_id)}</code>\n"
        f"{unique_code_badge}\n"
        f"🎮 <b>Game:</b> {html.escape(game.title)}{edition_label}\n"
        f"💵 <b>Xbox US Price:</b> ${xbox_price_usd:.2f}\n"
        f"{store_label} {html.escape(store_url)}\n\n"
        f"👤 <b>Assigned MS Account:</b> #{account.id}\n"
        f"📧 <b>Email:</b> <code>{html.escape(account.email)}</code>\n"
        f"🔑 <b>Password:</b> <code>{html.escape(decrypted_password)}</code>\n"
        f"💰 <b>Remaining Balance:</b> ${account.balance_usd:.2f}\n"
        f"📊 <b>Gifts Quota (24h/14d):</b> "
        f"{account.gifts_sent_24h}/{settings.MAX_GIFTS_PER_ACCOUNT_24H} / "
        f"{account.gifts_sent_14d}/{settings.MAX_GIFTS_PER_ACCOUNT_14D} "
        f"(gifts_24h/14d: {account.gifts_sent_24h}/{account.gifts_sent_14d})"
        f"{extra_block}\n\n"
        f"📝 <b>خطوات التنفيذ السريعة:</b> اشترِ الهدية لإيميل نفس الحساب ← افتح Order History ← انسخ الكود واضغط إدخال الكود يدوياً.\n\n"
        f"⚠️ <b>Reminder:</b> Send gift to this account's OWN email to prevent account linking.\n"
        f"أرسل الهدية إلى بريد هذا الحساب نفسه لتجنب ربط الحسابات."
    )


def format_digiseller_delivery_message(
    xbox_key: str,
    *,
    game_title: Optional[str] = None,
) -> str:
    """Build clean separated EN + RU order-chat message containing the Xbox key, redemption guide & honest-review invite."""
    resolved_title = (game_title or "").strip() or "Xbox Digital Game (US)"
    return (
        "🇬🇧 ENGLISH VERSION\n"
        f"🎮 Game: {resolved_title}\n"
        "🔑 Your 25-Digit Xbox US Key:\n"
        f"{xbox_key}\n\n"
        "📌 How to Activate:\n\n"
        "Open https://redeem.microsoft.com and sign in to your Microsoft / Xbox account.\n\n"
        "Enable a US VPN during activation (required only while redeeming the code).\n\n"
        "Enter the 25-character key and confirm — the game stays in your library permanently.\n\n"
        "⭐ Feedback:\n"
        "If everything worked smoothly, please open your order page and switch to the Feedback tab to leave an honest review — it really helps our store!\n\n"
        "━━━━━━━━━━━━━━━━━━━━\n\n"
        "🇷🇺 RUSSIAN VERSION\n"
        f"🎮 Игра: {resolved_title}\n"
        "🔑 Ваш цифровой ключ Xbox US (25 символов):\n"
        f"{xbox_key}\n\n"
        "📌 Инструкция по активации:\n\n"
        "Откройте https://redeem.microsoft.com и войдите в свой аккаунт Microsoft / Xbox.\n\n"
        "Включите US VPN на момент активации (нужен только для погашения кода).\n\n"
        "Введите 25-значный ключ и подтвердите — игра навсегда закрепится за вашим аккаунтом.\n\n"
        "⭐ Отзыв:\n"
        "Если всё прошло успешно, перейдите на страницу заказа и откройте вкладку «Отзыв», чтобы оставить честный отзыв — это очень помогает нашему магазину!"
    )


def format_family_delivery_offer_message(xbox_url: str) -> str:
    """Build the separated EN/RU Microsoft Family delivery offer message."""
    return (
        "🇬🇧 ENGLISH VERSION\n"
        "Hello! Thank you for your order.\n"
        "We are experiencing a temporary Microsoft Store issue issuing 25-digit gift codes for this title, so we can deliver your game immediately via official Microsoft Family — 100% safe and directly onto your own personal Xbox account.\n\n"
        "✅ Why this is completely safe:\n"
        "• NO password or account access needed (we only need your email address).\n"
        "• We pay using our own payment method — the game is added permanently to your personal Microsoft / Xbox library with a full, comprehensive guarantee against any error.\n"
        "• We will send you the official Microsoft Order Number and remove your account from the family group right after activation.\n\n"
        "📌 Quick Delivery Steps (please follow in exact order):\n"
        "1. Reply here with your Microsoft / Xbox email address (email ONLY, never your password).\n"
        "2. Accept the Microsoft Family invitation sent to your email and let us know in chat.\n"
        '3. IMPORTANT: Please WAIT for our message saying "You can open the Xbox link" before opening the link below (so we can enable the purchase request setting first).\n'
        f"4. Once we confirm, open this official Xbox link: {xbox_url}\n"
        '   Sign in to your account → click "Buy" → click "Ask now".\n'
        '   💡 Note: If clicking "Buy" asks you to enter a bank card instead of showing "Ask now", simply sign out of your account, open the Xbox link again in an Incognito / Private browser window, and sign back in — the "Ask now" button will appear.\n'
        '5. Once you click "Ask now", we will approve your purchase request as the Family Organizer and pay with our own payment method immediately!\n'
        "(Note: The purchase receipt stays in our order history, so we will send you the official Order Number here in chat.)\n\n"
        "━━━━━━━━━━━━━━━━━━━━\n\n"
        "🇷🇺 RUSSIAN VERSION\n"
        "Здравствуйте! Спасибо за ваш заказ.\n"
        "Сейчас со стороны серверов Microsoft наблюдаются временные проблемы с выпуском 25-значных подарочных кодов для этой игры, поэтому мы готовы выдать игру моментально через официальную функцию Microsoft Family — полностью безопасно и напрямую на ваш личный аккаунт Xbox.\n\n"
        "✅ Почему это абсолютно безопасно:\n"
        "• Пароль и доступ к вашему аккаунту НЕ требуются (нужна только почта).\n"
        "• Мы оплачиваем покупку нашим собственным способом оплаты — игра навсегда добавляется в вашу личную библиотеку Microsoft / Xbox с полной и комплексной гарантией от любых ошибок.\n"
        "• Мы отправим вам официальный номер заказа Microsoft и сразу удалим ваш аккаунт из семейной группы после получения игры.\n\n"
        "📌 Инструкция по получению (строго по порядку):\n"
        "1. Напишите в этот чат только email вашего аккаунта Microsoft / Xbox (без пароля).\n"
        "2. Примите приглашение в Microsoft Family, которое придёт вам на почту, и сообщите нам в чат.\n"
        "3. ВАЖНО: Пожалуйста, ДОЖДИТЕСЬ нашего сообщения «You can open the Xbox link» («Можете открывать ссылку Xbox») перед тем, как переходить по ссылке ниже (нам нужно сначала активировать запрос на покупку).\n"
        f"4. После нашего подтверждения откройте официальную страницу игры: {xbox_url}\n"
        "   Войдите в свой аккаунт → нажмите «Купить» (Buy) → нажмите «Запросить» (Ask now).\n"
        "   💡 Важно: Если после нажатия «Купить» сайт просит ввести данные банковской карты вместо кнопки «Ask now», просто выйдите из аккаунта, откройте эту ссылку заново в окне Инкогнито (приватном режиме браузера) и снова войдите в свой аккаунт — кнопка «Ask now» сразу появится.\n"
        "5. Как только вы нажмёте «Ask now», мы одобрим ваш запрос на покупку как организатор семьи и сразу оплатим игру нашим способом оплаты!\n"
        "(Примечание: чек покупки отображается в нашей истории заказов, поэтому официальный номер заказа мы сразу продублируем вам в этом чате.)"
    )


async def _send_html_message(
    bot: Any,
    chat_id: int,
    text: str,
    *,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> Any:
    if bot is None or chat_id <= 0:
        return None
    send_fn = getattr(bot, "send_message", None)
    if callable(send_fn):
        return await send_fn(
            chat_id=chat_id,
            text=text,
            reply_markup=reply_markup,
            parse_mode="HTML",
        )
    return await bot(
        SendMessage(
            chat_id=chat_id,
            text=text,
            reply_markup=reply_markup,
            parse_mode="HTML",
        )
    )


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


def _resolve_target_chat_id(
    callback: CallbackQuery,
    admin_id: Optional[int] = None,
) -> int:
    msg = getattr(callback, "message", None)
    if msg is not None and getattr(msg, "chat", None) is not None:
        return int(msg.chat.id)
    if getattr(callback, "from_user", None) is not None:
        return int(callback.from_user.id)
    return admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID


async def _reply_callback_text(
    callback: CallbackQuery,
    text: str,
    *,
    bot: Any = None,
    parse_mode: Optional[str] = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    admin_id: Optional[int] = None,
) -> None:
    msg = getattr(callback, "message", None)
    if (
        msg is not None
        and hasattr(msg, "answer")
        and getattr(msg, "bot", None) is not None
    ):
        await msg.answer(text, parse_mode=parse_mode, reply_markup=reply_markup)
        return

    bot_obj = bot or getattr(callback, "bot", None)
    chat_id = _resolve_target_chat_id(callback, admin_id=admin_id)
    if bot_obj is None or chat_id <= 0:
        return

    send_fn = getattr(bot_obj, "send_message", None)
    if callable(send_fn):
        await send_fn(
            chat_id=chat_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
        )
    else:
        await bot_obj(
            SendMessage(
                chat_id=chat_id,
                text=text,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
            )
        )


def _parse_positive_int_suffix(data: Optional[str], prefix: str) -> Optional[int]:
    if not data or not data.startswith(prefix):
        return None
    raw = data[len(prefix) :].strip()
    try:
        val = int(raw)
        return val if val > 0 else None
    except ValueError:
        return None


# ------------------------------------------------------------------ #
#  Core Assisted Fulfillment Services                                  #
# ------------------------------------------------------------------ #


async def dispatch_assisted_order(
    session: AsyncSession,
    order_id: int,
    bot: Any,
    *,
    chat_id: Optional[int] = None,
    exclude_account_ids: Optional[set[int]] = None,
    encryption_key: Optional[bytes] = None,
) -> Optional[int]:
    """
    Lock ``Order``, enforce idempotency and ``PANIC_STOP``, select the safest
    eligible ``MSAccount`` via ``select_best_ms_account()``, mark the order as
    ``processing``, and send an Admin Fulfillment Card to ``TELEGRAM_ADMIN_ID``.

    Returns:
        Assigned ``MSAccount.id`` if dispatched, or ``None`` if aborted /
        already terminal / no eligible account available.
    """
    order = await session.scalar(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    if order is None:
        logger.warning("dispatch_assisted_order: Order #{} not found.", order_id)
        return None

    if order.status in (OrderStatus.delivered.value, OrderStatus.refunded.value):
        logger.info(
            "dispatch_assisted_order: Order #{} already in terminal state '{}'; skipping.",
            order_id,
            order.status,
        )
        return None

    target_chat_id = chat_id if chat_id is not None else settings.TELEGRAM_ADMIN_ID

    if await is_panic_stopped(session):
        logger.warning(
            "dispatch_assisted_order: PANIC_STOP active, aborting Order #{}.",
            order_id,
        )
        await _send_html_message(
            bot,
            target_chat_id,
            f"⛔ <b>PANIC_STOP active</b> — Order #{order.id} (Invoice <code>{html.escape(order.invoice_id)}</code>) dispatch aborted.",
        )
        return None

    game = await session.get(XboxGame, order.xbox_product_id)
    if game is None:
        logger.error(
            "dispatch_assisted_order: XboxGame {} missing for Order #{}.",
            order.xbox_product_id,
            order_id,
        )
        order.status = OrderStatus.manual_fallback.value
        order.error_log = f"XboxGame {order.xbox_product_id} not found in DB."
        await session.flush()
        return None

    xbox_price = _resolve_xbox_price(game, fallback_sell_price=order.sell_price_usd)

    accounts = (
        await session.scalars(select(MSAccount).order_by(MSAccount.id.asc()))
    ).all()
    if exclude_account_ids:
        candidates = [acc for acc in accounts if acc.id not in exclude_account_ids]
    else:
        candidates = list(accounts)

    best_account = select_eligible_ms_account(
        candidates,
        required_amount_usd=xbox_price,
        max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
        max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
        max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
    )

    if best_account is None:
        order.status = OrderStatus.manual_fallback.value
        order.error_log = (
            f"No eligible MSAccount found for ${xbox_price:.2f} "
            f"(excluded={sorted(exclude_account_ids) if exclude_account_ids else []})."
        )
        await session.flush()
        logger.warning(
            "dispatch_assisted_order: No eligible MSAccount for Order #{} (${:.2f}).",
            order_id,
            xbox_price,
        )
        await _send_html_message(
            bot,
            target_chat_id,
            f"⚠️ <b>No Eligible MS Account</b> for Order #{order.id} "
            f"(<code>{html.escape(game.title)}</code>, ${xbox_price:.2f}).\n"
            "Order moved to <code>manual_fallback</code>.",
        )
        return None

    decrypted_password = decrypt_account_password(best_account, key=encryption_key)
    order.assigned_ms_account_id = best_account.id
    order.status = OrderStatus.processing.value
    order.error_log = None
    await session.flush()

    auth_type = _get_account_auth_type(best_account, encryption_key=encryption_key)
    is_manual = auth_type == "manual"
    card_text = format_fulfillment_card(
        order=order,
        game=game,
        account=best_account,
        xbox_price_usd=xbox_price,
        decrypted_password=decrypted_password,
        is_manual=is_manual,
    )
    keyboard = build_fulfillment_keyboard(
        order.id,
        best_account.id,
        xbox_product_id=order.xbox_product_id,
        game_title=game.title,
        is_manual=is_manual,
        auth_type=auth_type,
        invoice_id=order.invoice_id,
    )
    await _send_html_message(bot, target_chat_id, card_text, reply_markup=keyboard)

    logger.info(
        "Dispatched Order #{} (invoice={}) to MSAccount #{} (DRY_RUN={}).",
        order.id,
        order.invoice_id,
        best_account.id,
        settings.DRY_RUN,
    )
    return int(best_account.id)


async def switch_order_account(
    session: AsyncSession,
    order_id: int,
    *,
    encryption_key: Optional[bytes] = None,
) -> tuple[Order, XboxGame, MSAccount, Decimal, str]:
    """
    Exclude the currently assigned ``MSAccount`` on ``order_id``, select the
    next safest eligible account via ``select_best_ms_account()``, and persist
    the reassignment.

    Raises:
        OrderNotFoundError, OrderAlreadyProcessedError, PanicStopError, ValueError
    """
    order = await session.scalar(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    if order is None:
        raise OrderNotFoundError(f"Order #{order_id} not found.")
    if order.status in (OrderStatus.delivered.value, OrderStatus.refunded.value):
        raise OrderAlreadyProcessedError(
            f"Order #{order_id} is already '{order.status}' and cannot switch accounts."
        )
    if await is_panic_stopped(session):
        raise PanicStopError("PANIC_STOP is active; account switch blocked.")

    game = await session.get(XboxGame, order.xbox_product_id)
    if game is None:
        raise ValueError(f"XboxGame {order.xbox_product_id} not found.")

    xbox_price = _resolve_xbox_price(game, fallback_sell_price=order.sell_price_usd)
    excluded_id = order.assigned_ms_account_id

    accounts = (
        await session.scalars(select(MSAccount).order_by(MSAccount.id.asc()))
    ).all()
    candidates = [acc for acc in accounts if acc.id != excluded_id]

    next_account = select_eligible_ms_account(
        candidates,
        required_amount_usd=xbox_price,
        max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
        max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
        max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
    )
    if next_account is None:
        raise ValueError(
            "No other eligible MS account available (insufficient active account balance)."
        )

    decrypted_password = decrypt_account_password(next_account, key=encryption_key)
    order.assigned_ms_account_id = next_account.id
    order.status = OrderStatus.processing.value
    order.error_log = None
    await session.flush()

    return order, game, next_account, xbox_price, decrypted_password


async def _record_delivery_audit(
    session: AsyncSession,
    *,
    order: Order,
    account: Optional[MSAccount],
    stocked_lot: Optional[InventoryLot],
    xbox_cost: Decimal,
    delivery_mode: str,
    delivered_at: datetime,
) -> None:
    """Append a bounded delivery accounting entry into SystemSetting('AUDIT_DELIVERIES')."""
    entry = {
        "order_id": int(order.id),
        "invoice_id": str(order.invoice_id),
        "xbox_product_id": str(order.xbox_product_id),
        "xbox_cost_usd": float(xbox_cost),
        "ms_account_id": int(account.id) if account is not None else None,
        "ms_balance_after_usd": float(account.balance_usd) if account is not None else None,
        "inventory_lot_id": int(stocked_lot.id) if stocked_lot is not None else None,
        "delivery_mode": delivery_mode,
        "delivered_at": delivered_at.isoformat(),
    }
    row = await session.get(SystemSetting, AUDIT_DELIVERIES_KEY)
    entries: list[dict[str, Any]] = []
    if row is not None and row.value:
        try:
            loaded = json.loads(row.value)
            if isinstance(loaded, list):
                entries = [item for item in loaded if isinstance(item, dict)]
        except ValueError:
            entries = []
    entries.append(entry)
    if len(entries) > AUDIT_DELIVERIES_MAX:
        entries = entries[-AUDIT_DELIVERIES_MAX:]
    serialized = json.dumps(entries, separators=(",", ":"))
    if row is None:
        session.add(SystemSetting(key=AUDIT_DELIVERIES_KEY, value=serialized))
    else:
        row.value = serialized


async def _apply_delivery_accounting(
    session: AsyncSession,
    order_id: int,
    *,
    delivered_key_value: str,
    delivery_mode: str,
) -> Optional[tuple[Order, str, Optional[InventoryLot], Optional[DigisellerListing], Optional[MSAccount]]]:
    """
    Lock ``Order`` (``FOR UPDATE``), enforce idempotency, apply stocked-lot or
    ``MSAccount`` balance & 24h/14d quota accounting, persist ``delivered`` state,
    and record the audit trail. Returns ``None`` if already ``delivered``.
    """
    order = await session.scalar(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    if order is None:
        raise OrderNotFoundError(f"Order #{order_id} not found.")

    if order.status == OrderStatus.delivered.value:
        logger.info(
            "{}: Order #{} already delivered; idempotent no-op.",
            delivery_mode,
            order_id,
        )
        return None

    if order.status == OrderStatus.refunded.value:
        raise OrderAlreadyProcessedError(
            f"Order #{order_id} is refunded and cannot be delivered."
        )

    game = await session.get(XboxGame, order.xbox_product_id)
    xbox_price = _resolve_xbox_price(game, fallback_sell_price=order.sell_price_usd)

    listing = await session.scalar(
        select(DigisellerListing).where(
            DigisellerListing.digiseller_product_id == order.digiseller_product_id
        )
    )
    if listing is None:
        listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == order.xbox_product_id
            )
        )

    stocked_lot: Optional[InventoryLot] = None
    if (
        listing is not None
        and (listing.fulfillment_mode or "on_demand").strip().lower() == "stocked"
        and listing.inventory_lot_id is not None
    ):
        stocked_lot = await session.scalar(
            select(InventoryLot)
            .where(InventoryLot.id == listing.inventory_lot_id)
            .with_for_update()
        )
        if stocked_lot is not None:
            stocked_lot.quantity_remaining = max(
                0, int(stocked_lot.quantity_remaining) - 1
            )

    now_utc = datetime.now(tz=timezone.utc)
    account: Optional[MSAccount] = None
    if order.assigned_ms_account_id is not None:
        account = await session.scalar(
            select(MSAccount)
            .where(MSAccount.id == order.assigned_ms_account_id)
            .with_for_update()
        )
        if account is not None:
            new_balance = (Decimal(str(account.balance_usd)) - xbox_price).quantize(
                _TWO_DP, rounding=ROUND_HALF_UP
            )
            if new_balance < Decimal("0.00"):
                logger.warning(
                    "MSAccount #{} balance (${:.2f}) went below $0.00 after ${:.2f} charge; clamping to 0.00",
                    account.id,
                    account.balance_usd,
                    xbox_price,
                )
                new_balance = Decimal("0.00")
            account.balance_usd = float(new_balance)
            account.gifts_sent_24h += 1
            account.gifts_sent_14d += 1
            account.last_gift_at = now_utc
            if new_balance < Decimal("1.00"):
                account.status = MSAccountStatus.disabled.value
                account.notes = "retired_zeroed"
                logger.info(
                    "Auto-retired MSAccount #{} ({}) due to remaining dust balance ${:.2f} < $1.00",
                    account.id,
                    account.email,
                    new_balance,
                )

    order.delivered_xbox_key = delivered_key_value
    order.status = OrderStatus.delivered.value
    order.error_log = None
    order.updated_at = now_utc
    if hasattr(type(order), "delivered_at"):
        setattr(order, "delivered_at", now_utc)

    await _record_delivery_audit(
        session,
        order=order,
        account=account,
        stocked_lot=stocked_lot,
        xbox_cost=xbox_price,
        delivery_mode=delivery_mode,
        delivered_at=now_utc,
    )
    await session.flush()

    game_title = game.title if game is not None else order.xbox_product_id
    return order, game_title, stocked_lot, listing, account


async def _confirm_unique_code_on_digiseller(
    client: Any,
    order: Order,
) -> tuple[bool, Optional[bool], Optional[str]]:
    """Confirm Digiseller unique_code delivery when ``order.unique_code`` is a real 16-char hex code."""
    has_real = is_real_digiseller_unique_code(order.unique_code)
    if not has_real:
        return False, None, None
    real_code = (order.unique_code or "").strip().upper()
    confirm_fn = getattr(client, "confirm_unique_code_delivery", None)
    if not callable(confirm_fn):
        return True, None, None
    try:
        res = confirm_fn(real_code)
        confirmed = bool(await res if inspect.isawaitable(res) else res)
        if confirmed:
            return True, True, None
        err_attr = getattr(client, "last_confirm_error", None)
        err_msg = (
            err_attr.strip()
            if isinstance(err_attr, str) and err_attr.strip()
            else "Digiseller returned unconfirmed/error status"
        )
        return True, False, err_msg
    except Exception as exc:
        logger.warning(
            "confirm_unique_code_delivery failed for Order #{} (code={}***): {}",
            order.id,
            real_code[:6],
            exc,
        )
        return True, False, str(exc)


def _format_delivery_status_blocks(
    account: Optional[MSAccount],
    stocked_lot: Optional[InventoryLot],
    listing: Optional[DigisellerListing],
    order: Order,
    has_real_unique_code: bool,
    unique_code_confirmed: Optional[bool],
    unique_code_confirm_error: Optional[str],
) -> tuple[str, str, str]:
    """Build shared MS account, stocked lot, and Digiseller unique-code summary fragments."""
    retire_notice = ""
    if account is not None and account.notes == "retired_zeroed":
        retire_notice = (
            f"\n♻️ <b>Account Auto-Retired | تم تصفير وتعطيل الحساب تلقائياً:</b> "
            f"MS Account #{account.id} remaining balance dropped below $1.00 "
            f"(${account.balance_usd:.2f}) → status=<code>disabled</code> "
            f"(<code>retired_zeroed</code>)."
        )
    acc_summary = (
        f"• <b>MS Account:</b> #{account.id} | Balance: ${account.balance_usd:.2f} | "
        f"gifts_24h/14d: {account.gifts_sent_24h}/{account.gifts_sent_14d}{retire_notice}"
        if account is not None
        else (
            "• <b>MS Account:</b> N/A (Pre-purchased Stock)"
            if stocked_lot is not None
            else "• <b>MS Account:</b> N/A"
        )
    )
    stock_notice = ""
    if stocked_lot is not None:
        lot_digi_pid = (
            listing.digiseller_product_id
            if listing is not None
            else order.digiseller_product_id
        )
        stock_notice = (
            f"\n• <b>Stock Lot:</b> #{stocked_lot.id} | Remaining: "
            f"{stocked_lot.quantity_remaining}/{stocked_lot.quantity_total}"
        )
        if stocked_lot.quantity_remaining == 0:
            stock_notice += (
                f"\n⚠️ <b>Low-Stock / Lot Exhausted (0 remaining) | نفد مخزون المفاتيح:</b> "
                f"Inventory Lot #{stocked_lot.id} for listing #{lot_digi_pid} has reached <b>0</b> keys. "
                f"Switch back via <code>/set_stock {lot_digi_pid} on_demand</code> or restock."
            )
    if has_real_unique_code:
        if unique_code_confirmed is True:
            uc_status_line = (
                "\n• <b>Digiseller Delivery:</b> ✅ Digiseller Delivery Confirmed"
            )
        elif unique_code_confirmed is False:
            err_suffix = (
                f" ({html.escape(unique_code_confirm_error)})"
                if unique_code_confirm_error
                else ""
            )
            uc_status_line = (
                f"\n• <b>Digiseller Delivery:</b> ⚠️ Confirmation failed{err_suffix}"
            )
        else:
            uc_status_line = ""
    else:
        uc_status_line = (
            "\n• <b>Digiseller Unique Code:</b> ⚠️ Placeholder only — not yet confirmed on Digiseller"
        )
    return acc_summary, stock_notice, uc_status_line


async def complete_order_delivery(
    session: AsyncSession,
    order_id: int,
    xbox_key: str,
    digiseller_client: Optional[DigisellerClient],
    bot: Any,
    *,
    chat_id: Optional[int] = None,
) -> bool:
    """
    Atomically finalize delivery for ``order_id`` with strict idempotency:
      1. Validate 25-char Xbox key format.
      2. Lock ``Order`` (``FOR UPDATE``); return ``False`` immediately if already
         ``delivered`` (never double-deduct or double-deliver).
      3. Lock assigned ``MSAccount`` (``FOR UPDATE``), deduct Xbox US price from
         ``balance_usd``, increment ``gifts_sent_24h`` / ``gifts_sent_14d``,
         and update ``last_gift_at``.
      4. Set ``Order.delivered_xbox_key`` and ``Order.status = 'delivered'``.
      5. Post key + clean EN/RU activation guide & honest-review invite to Digiseller
         order chat via ``digiseller_client.reply_to_chat(invoice_id, ...)``.
      6. Confirm delivery to admin on Telegram.

    Returns:
        ``True`` if delivered by this call, ``False`` if already ``delivered``.
    """
    normalized_key = normalize_and_validate_xbox_key(xbox_key)

    accounting_res = await _apply_delivery_accounting(
        session,
        order_id,
        delivered_key_value=normalized_key,
        delivery_mode="complete_order_delivery",
    )
    if accounting_res is None:
        return False

    order, game_title, stocked_lot, listing, account = accounting_res
    chat_message = format_digiseller_delivery_message(
        normalized_key,
        game_title=game_title,
    )

    chat_delivery_ok = True
    chat_error: Optional[str] = None
    has_real_unique_code = is_real_digiseller_unique_code(order.unique_code)
    unique_code_confirmed: Optional[bool] = None
    unique_code_confirm_error: Optional[str] = None

    async def _run_digiseller_post_delivery(client: DigisellerClient) -> None:
        nonlocal chat_delivery_ok, chat_error, has_real_unique_code, unique_code_confirmed, unique_code_confirm_error
        try:
            await client.reply_to_chat(order.invoice_id, chat_message)
        except Exception as exc:
            chat_delivery_ok = False
            chat_error = str(exc)
            order.error_log = f"Digiseller chat post failed: {chat_error}"
            await session.flush()
            logger.error(
                "complete_order_delivery: Digiseller reply_to_chat failed for Order #{} (invoice={}): {}",
                order.id,
                order.invoice_id,
                exc,
            )

        (
            has_real_unique_code,
            unique_code_confirmed,
            unique_code_confirm_error,
        ) = await _confirm_unique_code_on_digiseller(client, order)

    if digiseller_client is not None:
        await _run_digiseller_post_delivery(digiseller_client)
    else:
        from src.db.session import get_session

        async with resolve_digiseller_client(None, get_session) as managed_client:
            await _run_digiseller_post_delivery(managed_client)

    target_chat_id = chat_id if chat_id is not None else settings.TELEGRAM_ADMIN_ID
    acc_summary, stock_notice, uc_status_line = _format_delivery_status_blocks(
        account,
        stocked_lot,
        listing,
        order,
        has_real_unique_code,
        unique_code_confirmed,
        unique_code_confirm_error,
    )
    dry_note = " [DRY_RUN]" if settings.DRY_RUN else ""

    if chat_delivery_ok:
        chat_note = "Key + EN/RU guide & honest review invite posted 💬"
        confirm_text = (
            f"✅ <b>Order #{order.id} Delivered{dry_note} | تم تسليم الطلب بنجاح</b>\n\n"
            f"• <b>Invoice ID:</b> <code>{html.escape(order.invoice_id)}</code>\n"
            f"• <b>Game:</b> {html.escape(game_title)}\n"
            f"• <b>Xbox Key:</b> <code>{html.escape(normalized_key)}</code>\n"
            f"{acc_summary}{stock_notice}\n"
            f"• <b>Digiseller Chat:</b> {chat_note}"
            f"{uc_status_line}"
        )
    else:
        confirm_text = (
            f"⚠️ <b>Order #{order.id} Saved as Delivered, Digiseller Chat Failed</b>\n\n"
            f"• <b>Invoice ID:</b> <code>{html.escape(order.invoice_id)}</code>\n"
            f"• <b>Xbox Key:</b> <code>{html.escape(normalized_key)}</code>\n"
            f"{acc_summary}{stock_notice}\n"
            f"• <b>Error:</b> {html.escape(chat_error or 'Unknown')}\n"
            "👉 Please send the key manually in Digiseller order chat."
            f"{uc_status_line}"
        )

    await _send_html_message(
        bot,
        target_chat_id,
        confirm_text,
        reply_markup=build_order_chat_keyboard(order.invoice_id),
    )
    return True


async def complete_manual_order_without_chat(
    session: AsyncSession,
    order_id: int,
    digiseller_client: Optional[DigisellerClient],
    bot: Any,
    *,
    chat_id: Optional[int] = None,
) -> bool:
    """
    Finalize a 100% manual delivery completed directly in Digiseller chat:
      1. Idempotent check: returns ``False`` immediately if already ``delivered``.
      2. Sets ``status = 'delivered'`` and sentinel ``delivered_xbox_key = 'MANUAL_DELIVERED_IN_CHAT'``.
      3. Runs the exact same accounting algorithm as ``complete_order_delivery()``
         (MSAccount balance/quota/auto-retire, stocked InventoryLot decrement, audit trail).
      4. NEVER sends any message to Digiseller order chat.
      5. If ``order.unique_code`` is a real 16-char uppercase hex Digiseller code,
         calls ``confirm_unique_code_delivery`` (respecting ``DRY_RUN``).
      6. Sends concise Telegram confirmation summarizing balance, quota, and Digiseller status.
    """
    accounting_res = await _apply_delivery_accounting(
        session,
        order_id,
        delivered_key_value=MANUAL_DELIVERED_IN_CHAT,
        delivery_mode="complete_manual_order_without_chat",
    )
    if accounting_res is None:
        return False

    order, game_title, stocked_lot, listing, account = accounting_res
    has_real_unique_code = is_real_digiseller_unique_code(order.unique_code)
    unique_code_confirmed: Optional[bool] = None
    unique_code_confirm_error: Optional[str] = None

    if has_real_unique_code:
        if digiseller_client is not None:
            (
                has_real_unique_code,
                unique_code_confirmed,
                unique_code_confirm_error,
            ) = await _confirm_unique_code_on_digiseller(digiseller_client, order)
        else:
            from src.db.session import get_session

            async with resolve_digiseller_client(None, get_session) as managed_client:
                (
                    has_real_unique_code,
                    unique_code_confirmed,
                    unique_code_confirm_error,
                ) = await _confirm_unique_code_on_digiseller(managed_client, order)

    target_chat_id = chat_id if chat_id is not None else settings.TELEGRAM_ADMIN_ID
    acc_summary, stock_notice, uc_status_line = _format_delivery_status_blocks(
        account,
        stocked_lot,
        listing,
        order,
        has_real_unique_code,
        unique_code_confirmed,
        unique_code_confirm_error,
    )
    dry_note = " [DRY_RUN]" if settings.DRY_RUN else ""
    confirm_text = (
        f"✅ <b>Order #{order.id} Marked Delivered (Manual — No Chat Sent){dry_note}</b>\n"
        f"تم تسجيل التسليم اليدوي بنجاح (بدون إرسال رسالة شات)\n\n"
        f"• <b>Invoice ID:</b> <code>{html.escape(order.invoice_id)}</code>\n"
        f"• <b>Game:</b> {html.escape(game_title)}\n"
        f"• <b>Delivery Mode:</b> Manual in Digiseller Chat (no message sent)\n"
        f"{acc_summary}{stock_notice}"
        f"{uc_status_line}"
    )
    await _send_html_message(
        bot,
        target_chat_id,
        confirm_text,
        reply_markup=build_order_chat_keyboard(order.invoice_id),
    )
    return True


async def send_family_delivery_offer(
    session: AsyncSession,
    order_id: int,
    digiseller_client: Optional[DigisellerClient],
    bot: Any,
    *,
    chat_id: Optional[int] = None,
) -> bool:
    """
    Send the separated EN/RU Microsoft Family delivery offer directly to the
    buyer's Digiseller order chat and confirm to the admin on Telegram.
    """
    order = await session.get(Order, order_id)
    if order is None:
        raise OrderNotFoundError(f"Order #{order_id} not found.")
    if order.status in (OrderStatus.delivered.value, OrderStatus.refunded.value):
        raise OrderAlreadyProcessedError(
            f"Order #{order_id} is already '{order.status}' and cannot receive a Family offer."
        )
    if await is_panic_stopped(session):
        raise PanicStopError("PANIC_STOP is active; Family delivery offer blocked.")

    game = await session.get(XboxGame, order.xbox_product_id)
    product_id = game.product_id if game is not None else order.xbox_product_id
    game_title = game.title if game is not None else None
    xbox_url = build_xbox_store_url(product_id, game_title=game_title)
    offer_message = format_family_delivery_offer_message(xbox_url)

    invoice_id = getattr(order, "digiseller_invoice_id", None) or order.invoice_id
    if digiseller_client is not None:
        await digiseller_client.reply_to_chat(invoice_id, offer_message)
    else:
        from src.db.session import get_session

        async with resolve_digiseller_client(None, get_session) as managed_client:
            await managed_client.reply_to_chat(invoice_id, offer_message)

    target_chat_id = chat_id if chat_id is not None else settings.TELEGRAM_ADMIN_ID
    dry_note = "\n• Mode: DRY_RUN=True (simulated)" if settings.DRY_RUN else ""
    confirm_text = (
        f"✅ Family Delivery offer sent to buyer in Digiseller Chat for Order #{order.id}. "
        f'Remember to tell the buyer "You can open the Xbox link" after enabling Ask-to-buy, '
        f"then click [✅ تم التسليم يدوياً] once approved."
        f"{dry_note}"
    )
    await _send_html_message(
        bot,
        target_chat_id,
        confirm_text,
        reply_markup=build_order_chat_keyboard(invoice_id),
    )
    logger.info(
        "Sent Microsoft Family delivery offer for Order #{} (invoice={}, DRY_RUN={}).",
        order.id,
        invoice_id,
        settings.DRY_RUN,
    )
    return True


async def poll_and_deliver_xbox_code(
    order_id: int,
    *,
    session_factory: SessionFactory,
    bot: Any,
    digiseller_client: Optional[DigisellerClient] = None,
    outlook_reader: Optional[OutlookOAuthReader] = None,
    timeout_seconds: float = DEFAULT_PULL_TIMEOUT_SECONDS,
    poll_interval_seconds: float = DEFAULT_PULL_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    chat_id: Optional[int] = None,
) -> Optional[str]:
    """
    Poll ``OutlookOAuthReader.fetch_latest_xbox_gift_code`` up to
    ``timeout_seconds`` (default 3 min) every ``poll_interval_seconds`` (10s)
    and call ``complete_order_delivery`` once captured.
    """
    reader = outlook_reader or OutlookOAuthReader()
    since_utc = datetime.now(tz=timezone.utc) - timedelta(
        minutes=DEFAULT_LOOKBACK_MINUTES
    )
    deadline = time.monotonic() + max(0.0, timeout_seconds)

    while True:
        async with session_factory() as session:
            if await is_panic_stopped(session):
                raise PanicStopError("PANIC_STOP is active; Outlook polling aborted.")

            order = await session.get(Order, order_id)
            if order is None:
                raise OrderNotFoundError(f"Order #{order_id} not found.")
            if order.status == OrderStatus.delivered.value:
                return order.delivered_xbox_key
            if order.status == OrderStatus.refunded.value:
                raise OrderAlreadyProcessedError(f"Order #{order_id} was refunded.")
            if order.assigned_ms_account_id is None:
                raise ValueError(f"Order #{order_id} has no assigned MS account.")

            account = await session.get(MSAccount, order.assigned_ms_account_id)
            if account is None:
                raise ValueError(
                    f"Assigned MSAccount #{order.assigned_ms_account_id} not found."
                )
            if _is_manual_account(account):
                logger.info(
                    "poll_and_deliver_xbox_code: Order #{} assigned to manual MSAccount #{}; skipping Outlook polling.",
                    order_id,
                    account.id,
                )
                return None
            game = await session.get(XboxGame, order.xbox_product_id)
            game_title = game.title if game is not None else None

        code = await reader.fetch_latest_xbox_gift_code(
            account,
            expected_game_title=game_title,
            since_utc=since_utc,
        )
        if code is not None:
            async with session_factory() as session:
                async with resolve_digiseller_client(
                    digiseller_client, session_factory
                ) as client:
                    await complete_order_delivery(
                        session,
                        order_id,
                        code,
                        client,
                        bot,
                        chat_id=chat_id,
                    )
            return code

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        await sleep_fn(min(poll_interval_seconds, remaining))


# ------------------------------------------------------------------ #
#  Telegram Callback & FSM Handlers                                    #
# ------------------------------------------------------------------ #


async def cb_pull_code(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    outlook_reader: Optional[OutlookOAuthReader] = None,
    state: Optional[FSMContext] = None,
    *,
    timeout_seconds: float = DEFAULT_PULL_TIMEOUT_SECONDS,
    poll_interval_seconds: float = DEFAULT_PULL_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> None:
    """Handle [📡 سحب الكود تلقائياً من Outlook] (pull_code:{order_id})."""
    order_id = _parse_positive_int_suffix(callback.data, "pull_code:")
    if order_id is None:
        await _safe_answer_callback(
            callback, "Invalid order ID.", show_alert=True, bot=bot
        )
        return

    if order_id in _ACTIVE_PULL_ORDERS:
        await _safe_answer_callback(
            callback,
            f"Already polling Outlook for Order #{order_id}.",
            show_alert=True,
            bot=bot,
        )
        return

    if state is not None:
        await state.clear()

    sf = resolve_session_factory(session_factory)
    bot_obj = bot or getattr(callback, "bot", None)
    target_chat_id = _resolve_target_chat_id(callback)

    # Gracefully handle manual/non-OAuth accounts without throwing an OAuth error
    async with sf() as session:
        order_obj = await session.get(Order, order_id)
        if order_obj is not None and order_obj.assigned_ms_account_id is not None:
            assigned_acc = await session.get(MSAccount, order_obj.assigned_ms_account_id)
            if assigned_acc is not None and _is_manual_account(assigned_acc):
                await _safe_answer_callback(
                    callback,
                    "ℹ️ Manual account: enter Xbox key manually.",
                    bot=bot_obj,
                )
                await _reply_callback_text(
                    callback,
                    f"ℹ️ <b>MSAccount #{assigned_acc.id} is a Manual account</b> (no Outlook OAuth2).\n"
                    "الحساب يدوي ولا يدعم سحب الكود تلقائياً من Outlook.\n"
                    "👉 Use [✍️ إدخال الكود يدوياً] after purchasing the gift or [🔄 تبديل الحساب].",
                    bot=bot_obj,
                    parse_mode="HTML",
                    reply_markup=build_fulfillment_keyboard(
                        order_id,
                        assigned_acc.id,
                        xbox_product_id=order_obj.xbox_product_id,
                        is_manual=True,
                        auth_type="manual",
                        invoice_id=order_obj.invoice_id,
                    ),
                )
                return

    await _safe_answer_callback(
        callback, "📡 Checking Outlook for Xbox gift code...", bot=bot_obj
    )

    _ACTIVE_PULL_ORDERS.add(order_id)
    try:
        captured_code = await poll_and_deliver_xbox_code(
            order_id,
            session_factory=sf,
            bot=bot_obj,
            digiseller_client=digiseller_client,
            outlook_reader=outlook_reader,
            timeout_seconds=timeout_seconds,
            poll_interval_seconds=poll_interval_seconds,
            sleep_fn=sleep_fn,
            chat_id=target_chat_id,
        )
    except (OrderNotFoundError, OrderAlreadyProcessedError, PanicStopError, Exception) as exc:
        logger.error("pull_code failed for Order #{}: {}", order_id, exc)
        await _reply_callback_text(
            callback,
            f"❌ Outlook auto-capture failed for Order #{order_id}: {exc}",
            bot=bot_obj,
        )
        return
    finally:
        _ACTIVE_PULL_ORDERS.discard(order_id)

    if captured_code is None:
        await _reply_callback_text(
            callback,
            f"⏳ No Xbox gift code arrived in Outlook within 3 minutes for Order #{order_id}.\n"
            "Click [📡 سحب الكود تلقائياً من Outlook] to retry or [✍️ إدخال الكود يدوياً] to paste manually.",
            bot=bot_obj,
        )


def _extract_actor_user_id(obj: Any) -> Optional[int]:
    from_user = getattr(obj, "from_user", None)
    uid = getattr(from_user, "id", None) if from_user is not None else None
    if isinstance(uid, int) and uid > 0:
        return uid
    if settings.TELEGRAM_ADMIN_ID > 0:
        return int(settings.TELEGRAM_ADMIN_ID)
    return None


async def _save_manual_code_intent(
    session: AsyncSession,
    admin_id: int,
    order_id: int,
) -> None:
    payload = json.dumps(
        {"order_id": int(order_id), "expires_at": time.time() + MANUAL_CODE_TTL_SECONDS}
    )
    key = f"{ADMIN_MANUAL_CODE_PREFIX}{admin_id}"
    row = await session.get(SystemSetting, key)
    if row is None:
        session.add(SystemSetting(key=key, value=payload))
    else:
        row.value = payload
    for stale_prefix in (_ADMIN_DRAFT_EDIT_PREFIX, _ADMIN_CHAT_REPLY_PREFIX):
        stale_row = await session.get(SystemSetting, f"{stale_prefix}{admin_id}")
        if stale_row is not None:
            await session.delete(stale_row)


async def _load_manual_code_intent(
    session: AsyncSession,
    admin_id: Optional[int],
) -> Optional[int]:
    if admin_id is None:
        return None
    row = await session.get(SystemSetting, f"{ADMIN_MANUAL_CODE_PREFIX}{admin_id}")
    if row is None or not row.value:
        return None
    try:
        data = json.loads(row.value)
        expires_at = float(data.get("expires_at") or 0.0)
        order_id = int(data.get("order_id") or 0)
    except Exception:
        await session.delete(row)
        return None
    if expires_at < time.time() or order_id <= 0:
        await session.delete(row)
        return None
    return order_id


async def _clear_manual_code_intent(
    session: AsyncSession,
    admin_id: Optional[int],
) -> None:
    if admin_id is None:
        return
    row = await session.get(SystemSetting, f"{ADMIN_MANUAL_CODE_PREFIX}{admin_id}")
    if row is not None:
        await session.delete(row)


async def cb_manual_code(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [✍️ إدخال الكود يدوياً] (manual_code:{order_id})."""
    order_id = _parse_positive_int_suffix(callback.data, "manual_code:")
    if order_id is None:
        await _safe_answer_callback(
            callback, "Invalid order ID.", show_alert=True, bot=bot
        )
        return

    actor_uid = _extract_actor_user_id(callback)
    sf = resolve_session_factory(session_factory)
    async with sf() as session:
        order = await session.get(Order, order_id)
        if order is None:
            await _safe_answer_callback(
                callback, f"Order #{order_id} not found.", show_alert=True, bot=bot
            )
            return
        if order.status in (OrderStatus.delivered.value, OrderStatus.refunded.value):
            await _safe_answer_callback(
                callback, f"Order #{order_id} is already {order.status}.", bot=bot
            )
            await _reply_callback_text(
                callback,
                f"ℹ️ Order #{order_id} is already {order.status}.",
                bot=bot,
            )
            return
        if actor_uid is not None:
            await _save_manual_code_intent(session, actor_uid, order_id)
            await session.flush()

    if state is not None:
        await state.clear()
        await state.set_state(FulfillmentStates.waiting_for_manual_code)
        await state.update_data(order_id=order_id)

    await _safe_answer_callback(callback, bot=bot)
    await _reply_callback_text(
        callback,
        f"✍️ Manual Key Entry for Order #{order_id} | إدخال الكود يدوياً\n\n"
        "Paste the 25-character Xbox gift code (XXXXX-XXXXX-XXXXX-XXXXX-XXXXX) or send /cancel:\n"
        "أرسل كود الإكس بوكس المكون من 25 حرفاً (أو /cancel للإلغاء):",
        bot=bot,
    )


async def fsm_manual_code_input(
    message: Message,
    state: FSMContext,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> Any:
    """Validate pasted 25-char Xbox code and complete order delivery."""
    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_user_id(message)

    data = await state.get_data() if state is not None else {}
    order_id = data.get("order_id")
    if not isinstance(order_id, int) or order_id <= 0:
        async with sf() as session:
            order_id = await _load_manual_code_intent(session, actor_uid)
            await session.flush()

    if not isinstance(order_id, int) or order_id <= 0:
        if state is not None:
            await state.clear()
        await message.answer("❌ Manual delivery session expired. Click the button again.")
        return None

    if not message.text:
        await message.answer(
            "❌ Please send the 25-char Xbox code as text (or /cancel)."
        )
        return None

    try:
        normalized_key = normalize_and_validate_xbox_key(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}\nTry again or send /cancel.")
        return None

    if state is not None:
        await state.clear()

    bot_obj = bot or getattr(message, "bot", None)
    target_chat_id = (
        int(message.chat.id)
        if getattr(message, "chat", None) is not None and isinstance(message.chat.id, int)
        else settings.TELEGRAM_ADMIN_ID
    )

    try:
        async with sf() as session:
            async with resolve_digiseller_client(digiseller_client, sf) as client:
                delivered = await complete_order_delivery(
                    session,
                    order_id,
                    normalized_key,
                    client,
                    bot_obj,
                    chat_id=target_chat_id,
                )
            await _clear_manual_code_intent(session, actor_uid)
            await session.flush()
        if not delivered:
            await message.answer(
                f"ℹ️ Order #{order_id} was already delivered; no duplicate changes made."
            )
    except (OrderNotFoundError, OrderAlreadyProcessedError, Exception) as exc:
        logger.error("Manual code delivery failed for Order #{}: {}", order_id, exc)
        await message.answer(f"❌ Failed to deliver Order #{order_id}: {exc}")
    return None


async def fsm_manual_code_fallback(
    message: Message,
    state: FSMContext,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> Any:
    """Recover manual code delivery from DB intent if FSM RAM reset after cold start."""
    sf = resolve_session_factory(session_factory)
    actor_uid = _extract_actor_user_id(message)
    async with sf() as session:
        order_id = await _load_manual_code_intent(session, actor_uid)
        await session.flush()
    if order_id is None:
        return UNHANDLED
    return await fsm_manual_code_input(
        message,
        state,
        bot=bot,
        session_factory=session_factory,
        digiseller_client=digiseller_client,
    )


async def cb_get_otp(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    outlook_reader: Optional[OutlookOAuthReader] = None,
) -> None:
    """Handle [🔐 كود تحقق الدخول] (get_otp:{account_id})."""
    account_id = _parse_positive_int_suffix(callback.data, "get_otp:")
    if account_id is None:
        await _safe_answer_callback(
            callback, "Invalid account ID.", show_alert=True, bot=bot
        )
        return

    sf = resolve_session_factory(session_factory)
    async with sf() as session:
        account = await session.get(MSAccount, account_id)

    if account is None:
        await _safe_answer_callback(
            callback, f"MSAccount #{account_id} not found.", show_alert=True, bot=bot
        )
        return

    bot_obj = bot or getattr(callback, "bot", None)
    if _is_manual_account(account):
        await _safe_answer_callback(
            callback,
            "ℹ️ Manual account (no Outlook OAuth2).",
            bot=bot_obj,
        )
        await _reply_callback_text(
            callback,
            f"ℹ️ <b>MSAccount #{account.id}</b> (<code>{html.escape(account.email)}</code>) "
            "is a <b>Manual</b> account without Outlook OAuth2/TOTP.\n"
            "الحساب يدوي — يرجى إتمام التحقق يدوياً من البريد أو تغيير الحساب.",
            bot=bot_obj,
            parse_mode="HTML",
        )
        return

    await _safe_answer_callback(callback, "🔐 Fetching Microsoft OTP...", bot=bot_obj)

    reader = outlook_reader or OutlookOAuthReader()
    try:
        otp = await reader.fetch_latest_security_otp(account)
    except Exception as exc:
        logger.error("OTP fetch failed for MSAccount #{}: {}", account_id, exc)
        await _reply_callback_text(
            callback,
            f"❌ Failed to fetch login OTP for MSAccount #{account_id}: {exc}",
            bot=bot_obj,
        )
        return

    if otp is None:
        await _reply_callback_text(
            callback,
            f"⏳ No Microsoft security OTP email found in the last 15 minutes for "
            f"MSAccount #{account_id} (<code>{html.escape(account.email)}</code>).",
            bot=bot_obj,
            parse_mode="HTML",
        )
        return

    mode_note = " [DRY_RUN]" if settings.DRY_RUN else ""
    await _reply_callback_text(
        callback,
        f"🔐 <b>Microsoft Login OTP{mode_note} | رمز تحقق الدخول</b>\n\n"
        f"• <b>Account:</b> #{account.id} (<code>{html.escape(account.email)}</code>)\n"
        f"• <b>Code:</b> <code>{html.escape(otp)}</code>",
        bot=bot_obj,
        parse_mode="HTML",
    )


async def cb_switch_acc(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    state: Optional[FSMContext] = None,
) -> None:
    """Handle [🔄 تبديل الحساب] (switch_acc:{order_id})."""
    order_id = _parse_positive_int_suffix(callback.data, "switch_acc:")
    if order_id is None:
        await _safe_answer_callback(
            callback, "Invalid order ID.", show_alert=True, bot=bot
        )
        return

    if state is not None:
        await state.clear()

    sf = resolve_session_factory(session_factory)
    bot_obj = bot or getattr(callback, "bot", None)

    try:
        async with sf() as session:
            order, game, next_acc, xbox_price, dec_pass = await switch_order_account(
                session, order_id
            )
    except (OrderNotFoundError, OrderAlreadyProcessedError, PanicStopError, ValueError) as exc:
        await _safe_answer_callback(callback, str(exc)[:180], show_alert=True, bot=bot_obj)
        await _reply_callback_text(callback, f"⚠️ {exc}", bot=bot_obj)
        return

    auth_type = _get_account_auth_type(next_acc)
    is_manual = auth_type == "manual"
    new_text = format_fulfillment_card(
        order=order,
        game=game,
        account=next_acc,
        xbox_price_usd=xbox_price,
        decrypted_password=dec_pass,
        is_manual=is_manual,
    )
    new_markup = build_fulfillment_keyboard(
        order.id,
        next_acc.id,
        xbox_product_id=order.xbox_product_id,
        game_title=game.title,
        is_manual=is_manual,
        auth_type=auth_type,
        invoice_id=order.invoice_id,
    )

    await _safe_answer_callback(
        callback, f"🔄 Switched to MSAccount #{next_acc.id}", bot=bot_obj
    )

    msg = getattr(callback, "message", None)
    if (
        msg is not None
        and hasattr(msg, "edit_text")
        and getattr(msg, "bot", None) is not None
    ):
        try:
            await msg.edit_text(
                new_text, reply_markup=new_markup, parse_mode="HTML"
            )
            return
        except Exception as exc:
            logger.debug("edit_text failed during switch_acc, sending fresh card: {}", exc)

    edit_fn = getattr(bot_obj, "edit_message_text", None)
    if callable(edit_fn) and msg is not None and getattr(msg, "chat", None) is not None:
        try:
            await edit_fn(
                chat_id=int(msg.chat.id),
                message_id=int(msg.message_id),
                text=new_text,
                reply_markup=new_markup,
                parse_mode="HTML",
            )
            return
        except Exception as exc:
            logger.debug("bot.edit_message_text failed during switch_acc: {}", exc)

    target_chat_id = _resolve_target_chat_id(callback)
    await _send_html_message(
        bot_obj, target_chat_id, new_text, reply_markup=new_markup
    )


# ------------------------------------------------------------------ #
#  Router Builder                                                      #
# ------------------------------------------------------------------ #


def build_fulfillment_router(admin_id: Optional[int] = None) -> Router:
    """Create a Router handling Assisted Fulfillment inline callbacks and manual-key FSM."""
    router = Router(name="assisted_fulfillment")
    admin_filter = _AdminOnlyFilter(admin_id=admin_id)
    router.message.filter(admin_filter)
    router.callback_query.filter(admin_filter)

    router.callback_query.register(cb_pull_code, F.data.startswith("pull_code:"))
    router.callback_query.register(cb_manual_code, F.data.startswith("manual_code:"))
    router.callback_query.register(cb_get_otp, F.data.startswith("get_otp:"))
    router.callback_query.register(cb_switch_acc, F.data.startswith("switch_acc:"))

    non_cmd = ~F.text.startswith("/")
    router.message.register(
        fsm_manual_code_input,
        StateFilter(FulfillmentStates.waiting_for_manual_code),
        non_cmd,
    )
    router.message.register(
        fsm_manual_code_fallback,
        StateFilter(None),
        non_cmd,
    )

    return router
