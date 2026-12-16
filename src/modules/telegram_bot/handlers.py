"""
src/modules/telegram_bot/handlers.py
====================================
Admin command handlers and FSM flows for Module C (CONTRACTS.md §5 & §8).

Part 1 implements operational admin commands:
  - /start, /help
  - /status
  - /accounts
  - /add_acc (interactive FSM + key=value args, encrypted password & TOTP)
  - /update_rate
  - /update_balance
  - /panic_stop
  - /resume
  - /cancel
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
import inspect
import json
import math
import os
import re
import shlex
import time
from typing import Any, Optional, Sequence
from urllib.parse import quote, urlparse

import httpx
from aiogram import F, Router
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.filters import Command, CommandObject, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.crypto import encrypt, get_encryption_key
from src.core.exceptions import OrderAlreadyProcessedError, OrderNotFoundError, PanicStopError
from src.core.pricing import (
    calculate_min_sell_price,
    calculate_net_profit,
)
from src.core.schemas import CompetitorListing, XboxGameData
from src.db.models import (
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    Order,
    OrderStatus,
    SteamBonusKey,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner._editions import extract_edition
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import (
    LISTING_FLOOR_PREFIX,
    REPRICE_PAUSED_PREFIX,
    RepricerService,
    build_reprice_alert_keyboard,
    calculate_breakeven_sell_price,
    dump_competitor_id_list,
    format_reprice_summary,
    is_reprice_paused_value,
    listing_floor_key,
    parse_competitor_id_list,
    parse_listing_floor,
    parse_plati_comp_cache,
    plati_comp_cache_key,
    record_repricer_audit,
    reprice_paused_key,
    save_plati_comp_cache,
    save_reprice_signatures,
)
from src.modules.market_scanner.scanner_service import (
    DEFAULT_SCAN_TIMEOUT_SECONDS,
    LAST_REACTIVATION_CHECK_KEY,
    REACTIVATION_BATCH_STATE_KEY,
    SCAN_LOCK_BUSY_MESSAGE,
    _scan_lease_held,
    ScanProgress,
    ScannerService,
    acquire_scan_lease,
    clear_listing_pause_reason,
    compute_effective_funding_rate,
    diagnose_account_coverage,
    fetch_live_digiseller_active_map,
    get_listing_stock_count,
    is_reactivation_candidate_listing,
    is_stocked_listing,
    listing_pause_reason_key,
    pace_bulk_status_call,
    parse_listing_pause_reason,
    release_scan_lease,
    resolve_listing_cost_and_rate,
    score_deal,
    upsert_xbox_games,
)
from src.modules.ms_gifter_worker.assisted_fulfillment import (
    complete_manual_order_without_chat,
    send_family_delivery_offer,
)
from src.modules.market_scanner.xbox_catalog import (
    XboxCatalogClient,
    search_xbox_product_by_title,
)
from src.modules.ms_gifter_worker.account_parser import (
    bulk_import_accounts,
    decode_secret_payload,
    detect_account_auth_type,
    encode_manual_secret,
    is_direct_proxy_url,
    is_skip_token,
    make_direct_proxy_url,
    parse_balance_usd as _parse_balance_usd,
    parse_funding_rate as _parse_funding_rate,
    validate_email as _validate_email,
    validate_password as _validate_password,
    validate_proxy_url as _validate_proxy_url,
    validate_totp_secret as _validate_totp_secret,
)
from src.modules.telegram_bot._helpers import (
    SessionFactory,
    is_panic_stopped,
    resolve_digiseller_client,
    resolve_scanner_service,
    resolve_session_factory,
    send_telegram_text,
)
from src.modules.telegram_bot.deal_cards import (
    _format_fee_pct_label,
    _format_sale_countdown,
    build_deal_card_keyboard,
    build_plati_item_url,
    build_plati_search_url,
    build_xbox_store_url,
    format_competitor_ladder,
    format_deal_card,
    pause_listings_from_alerts,
    send_deal_card,
)
from src.modules.telegram_bot.guards import AdminOnlyFilter

OPEN_ORDER_STATUSES: tuple[str, ...] = (
    OrderStatus.new.value,
    OrderStatus.awaiting_code.value,
    OrderStatus.processing.value,
    OrderStatus.manual_fallback.value,
)

STATUS_BADGES: dict[str, str] = {
    MSAccountStatus.active.value: "🟢",
    MSAccountStatus.cooldown.value: "🟡",
    MSAccountStatus.disabled.value: "⚪",
    MSAccountStatus.banned.value: "🔴",
}

AUTH_MODE_LABELS: dict[str, str] = {
    "manual": "Manual",
    "outlook_oauth2": "OAuth2",
    "totp": "TOTP",
    "unknown": "Unknown",
}

DIRECT_PROXY_DISPLAY = "Direct / Manual (بدون بروكسي)"
_DIRECT_PROXY_SENTINEL = "__DIRECT_PROXY__"

ADD_ACC_FIELD_ORDER: tuple[str, ...] = (
    "email",
    "password",
    "totp_secret",
    "proxy_url",
    "balance_usd",
    "funding_rate",
)

ADD_ACC_KEY_ALIASES: dict[str, str] = {
    "email": "email",
    "password": "password",
    "pass": "password",
    "pwd": "password",
    "totp_secret": "totp_secret",
    "totp": "totp_secret",
    "2fa": "totp_secret",
    "proxy_url": "proxy_url",
    "proxy": "proxy_url",
    "balance_usd": "balance_usd",
    "balance": "balance_usd",
    "funding_rate": "funding_rate",
    "rate": "funding_rate",
}


class AddAccountStates(StatesGroup):
    """FSM states for adding an MS account step by step."""

    email = State()
    password = State()
    totp_secret = State()
    proxy_url = State()
    balance_usd = State()
    funding_rate = State()


class ImportAccountsStates(StatesGroup):
    """FSM state for bulk importing Outlook OAuth2 / TOTP accounts."""

    waiting_for_lines = State()


class AddSteamKeysStates(StatesGroup):
    """FSM state for bulk importing Steam bonus keys."""

    waiting_for_keys = State()


class ManualLinkStates(StatesGroup):
    """FSM state for manually linking an unmatched /auto_sync listing to an Xbox ID or US cost."""

    waiting_for_target = State()


STATE_BY_FIELD: dict[str, State] = {
    "email": AddAccountStates.email,
    "password": AddAccountStates.password,
    "totp_secret": AddAccountStates.totp_secret,
    "proxy_url": AddAccountStates.proxy_url,
    "balance_usd": AddAccountStates.balance_usd,
    "funding_rate": AddAccountStates.funding_rate,
}


class DuplicateAccountFieldError(ValueError):
    """Raised when email or proxy_url already exists on an MSAccount."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


# ------------------------------------------------------------------ #
#  Formatting & Masking Helpers                                        #
# ------------------------------------------------------------------ #


def mask_email(email: str) -> str:
    """Mask the local part of an email address for safe admin display."""
    cleaned = email.strip()
    if "@" not in cleaned:
        return f"{cleaned[:2]}***" if len(cleaned) > 2 else "***"
    local, domain = cleaned.split("@", 1)
    if len(local) <= 1:
        masked_local = "*"
    elif len(local) == 2:
        masked_local = f"{local[0]}*"
    else:
        masked_local = f"{local[:2]}***"
    return f"{masked_local}@{domain}"


def mask_proxy_url(proxy_url: str) -> str:
    """Mask username/password inside a proxy URL while keeping host:port visible."""
    if is_direct_proxy_url(proxy_url):
        return DIRECT_PROXY_DISPLAY
    try:
        parsed = urlparse(proxy_url.strip())
    except ValueError:
        return "***"
    host = parsed.hostname or "?"
    port = f":{parsed.port}" if parsed.port else ""
    auth = "***@" if (parsed.username or parsed.password) else ""
    scheme = f"{parsed.scheme}://" if parsed.scheme else ""
    return f"{scheme}{auth}{host}{port}"


def _format_auth_mode_label(account: MSAccount) -> str:
    return AUTH_MODE_LABELS.get(detect_account_auth_type(account), "Unknown")


def format_rate(rate: float) -> str:
    """Format funding rate cleanly without trailing zeros."""
    return f"{rate:.4f}".rstrip("0").rstrip(".")


def format_status_banner(dry_run: bool, panic_stop: bool) -> str:
    """Build bilingual live status banner for DRY_RUN and PANIC_STOP."""
    dry_label = "ON (محاكاة — لا عمليات حقيقية)" if dry_run else "OFF (إنتاج — حقيقي)"
    panic_label = "ACTIVE ⛔ (متوقف)" if panic_stop else "OFF ✅ (يعمل)"
    return (
        f"🛡 Live Status | الحالة المباشرة\n"
        f"• DRY_RUN: {dry_run} — {dry_label}\n"
        f"• PANIC_STOP: {panic_stop} — {panic_label}"
    )


async def send_long_message(
    message: Message,
    text: str,
    max_len: int = 3800,
    *,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    """Send text, splitting on line boundaries if it exceeds Telegram's limit."""
    if len(text) <= max_len:
        if reply_markup is not None:
            await message.answer(text, reply_markup=reply_markup)
        else:
            await message.answer(text)
        return

    lines = text.splitlines()
    chunks: list[str] = []
    chunk: list[str] = []
    chunk_len = 0
    for line in lines:
        added_len = len(line) + (1 if chunk else 0)
        if chunk and chunk_len + added_len > max_len:
            chunks.append("\n".join(chunk))
            chunk = [line]
            chunk_len = len(line)
        else:
            chunk.append(line)
            chunk_len += added_len
    if chunk:
        chunks.append("\n".join(chunk))

    for idx, chunk_text in enumerate(chunks):
        is_last = idx == len(chunks) - 1
        if is_last and reply_markup is not None:
            await message.answer(chunk_text, reply_markup=reply_markup)
        else:
            await message.answer(chunk_text)


# ------------------------------------------------------------------ #
#  DB & Client Helpers                                                 #
# ------------------------------------------------------------------ #

_resolve_session_factory = resolve_session_factory
_resolve_digiseller_client = resolve_digiseller_client


async def upsert_system_setting(
    session: AsyncSession,
    key: str,
    value: str,
) -> SystemSetting:
    """Insert or update a SystemSetting row."""
    setting = await session.get(SystemSetting, key)
    if setting is None:
        setting = SystemSetting(key=key, value=value)
        session.add(setting)
    else:
        setting.value = value
    return setting


async def get_default_funding_rate(session: AsyncSession) -> float:
    """Read DEFAULT_FUNDING_RATE from SystemSetting or fall back to settings."""
    setting = await session.get(SystemSetting, "DEFAULT_FUNDING_RATE")
    if setting is not None:
        try:
            val = float(setting.value.strip())
            if math.isfinite(val) and 0.0 < val <= 1.0:
                return val
        except ValueError:
            logger.warning("Invalid DEFAULT_FUNDING_RATE in DB: {!r}", setting.value)
    return float(settings.DEFAULT_FUNDING_RATE)


# ------------------------------------------------------------------ #
#  Validation & Parsing Helpers (delegated to account_parser.py)       #
# ------------------------------------------------------------------ #


def _parse_kv_args(args_text: str) -> dict[str, str]:
    """Parse space-separated key=value arguments for /add_acc."""
    try:
        tokens = shlex.split(args_text)
    except ValueError:
        tokens = args_text.split()

    parsed: dict[str, str] = {}
    for token in tokens:
        if "=" not in token:
            raise ValueError(
                f"Unexpected token {token!r}. Use key=value format or run /add_acc without arguments."
            )
        raw_key, raw_val = token.split("=", 1)
        canonical_key = ADD_ACC_KEY_ALIASES.get(raw_key.strip().lower())
        if canonical_key is None:
            raise ValueError(
                f"Unknown field {raw_key!r}. Allowed: email, password, totp_secret, proxy_url, balance_usd, funding_rate."
            )
        parsed[canonical_key] = raw_val
    return parsed


def _parse_target_and_value(
    args_text: Optional[str],
    *,
    id_keys: tuple[str, ...],
    val_keys: tuple[str, ...],
    allow_default: bool = False,
) -> tuple[str | int, float]:
    """Parse `<account_id|default> <float>` in positional or key=value format."""
    if not args_text or not args_text.strip():
        raise ValueError("Missing arguments.")

    try:
        tokens = shlex.split(args_text)
    except ValueError:
        tokens = args_text.split()

    target_raw: Optional[str] = None
    val_raw: Optional[str] = None

    if any("=" in tok for tok in tokens):
        for tok in tokens:
            if "=" not in tok:
                raise ValueError(f"Unexpected token {tok!r}.")
            k, v = tok.split("=", 1)
            k_low = k.strip().lower()
            if k_low in id_keys:
                target_raw = v.strip()
            elif k_low in val_keys:
                val_raw = v.strip()
            else:
                raise ValueError(f"Unknown parameter {k!r}.")
    else:
        if len(tokens) != 2:
            raise ValueError("Expected exactly 2 arguments.")
        target_raw, val_raw = tokens[0].strip(), tokens[1].strip()

    if not target_raw or val_raw is None:
        raise ValueError("Missing target or value.")

    if allow_default and target_raw.lower() == "default":
        target: str | int = "default"
    else:
        try:
            account_id = int(target_raw)
        except ValueError as exc:
            expected = "<account_id|default>" if allow_default else "<account_id>"
            raise ValueError(f"Invalid {expected}: {target_raw!r}") from exc
        if account_id <= 0:
            raise ValueError("account_id must be a positive integer.")
        target = account_id

    try:
        num_val = float(val_raw.lstrip("$"))
    except ValueError as exc:
        raise ValueError(f"Invalid numeric value: {val_raw!r}") from exc
    if not math.isfinite(num_val):
        raise ValueError("Value must be finite.")

    return target, num_val


def _high_balance_warning(balance_usd: float) -> Optional[str]:
    if balance_usd > settings.MAX_ACCOUNT_BALANCE_USD:
        return (
            f"⚠️ WARNING | تحذير: Balance ${balance_usd:.2f} exceeds "
            f"MAX_ACCOUNT_BALANCE_USD (${settings.MAX_ACCOUNT_BALANCE_USD:.2f})."
        )
    return None


async def _ensure_account_fields_unique(
    session: AsyncSession,
    *,
    email: Optional[str] = None,
    proxy_url: Optional[str] = None,
) -> None:
    """Check DB for duplicate email or proxy_url before saving."""
    if email is not None:
        existing_email = await session.scalar(
            select(MSAccount).where(func.lower(MSAccount.email) == email.lower())
        )
        if existing_email is not None:
            raise DuplicateAccountFieldError(
                "email",
                f"❌ Duplicate email | البريد مسجل مسبقاً: {mask_email(email)} (ID #{existing_email.id}).",
            )

    if proxy_url is not None:
        existing_proxy = await session.scalar(
            select(MSAccount).where(MSAccount.proxy_url == proxy_url)
        )
        if existing_proxy is not None:
            raise DuplicateAccountFieldError(
                "proxy_url",
                f"❌ Duplicate proxy_url | البروكسي مستخدم مسبقاً لحساب #{existing_proxy.id} "
                f"({mask_proxy_url(proxy_url)}).",
            )


async def _create_ms_account(
    session: AsyncSession,
    *,
    email: str,
    password: str,
    totp_secret: str,
    proxy_url: str,
    balance_usd: float,
    funding_rate: float,
) -> MSAccount:
    """Validate uniqueness, encrypt credentials, and persist a new MSAccount."""
    await _ensure_account_fields_unique(session, email=email, proxy_url=proxy_url)

    key = get_encryption_key()
    encrypted_password = encrypt(password, key)
    encrypted_totp_secret = encrypt(totp_secret, key)

    account = MSAccount(
        email=email,
        encrypted_password=encrypted_password,
        encrypted_totp_secret=encrypted_totp_secret,
        proxy_url=proxy_url,
        balance_usd=balance_usd,
        funding_rate=funding_rate,
        status=MSAccountStatus.active.value,
    )
    session.add(account)
    await session.flush()
    return account


def _prompt_for_add_acc_field(field: str, default_rate: float) -> str:
    prompts = {
        "email": (
            "1/6 📧 Send Microsoft account email (or /cancel):\n"
            "أرسل البريد الإلكتروني لحساب مايكروسوفت:"
        ),
        "password": (
            "2/6 🔒 Send account password (encrypted immediately with Fernet):\n"
            "أرسل كلمة المرور (سيتم تشفيرها فوراً):"
        ),
        "totp_secret": (
            "3/6 🔐 Send TOTP 2FA secret key (encrypted immediately with Fernet),\n"
            "or send 'skip', 'no', 'none', or '-' for a standard/old account (Manual):\n"
            "أرسل مفتاح التحقق الثنائي TOTP (أو أرسل skip / - للحسابات القديمة بدون 2FA):"
        ),
        "proxy_url": (
            "4/6 🌐 Send static US proxy URL (e.g. socks5://user:pass@host:port),\n"
            "or send 'skip', 'no', 'none', or '-' for Direct / no proxy:\n"
            "أرسل رابط البروكسي الثابت (أو أرسل skip / - للعمل بدون بروكسي):"
        ),
        "balance_usd": (
            f"5/6 💵 Send current USD balance (e.g. 250.00; max recommended ${settings.MAX_ACCOUNT_BALANCE_USD:.2f}):\n"
            "أرسل الرصيد الحالي بالدولار:"
        ),
        "funding_rate": (
            f"6/6 📈 Send funding rate in (0, 1] (e.g. 0.85, or send 'default' for {format_rate(default_rate)}):\n"
            "أرسل نسبة تكلفة التمويل (أو 'default' للافتراضي):"
        ),
    }
    return prompts[field]


def _reply_markup_for_add_acc_field(field: str) -> Optional[InlineKeyboardMarkup]:
    if field == "totp_secret":
        return InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="⏭️ تخطي (حساب عادي / Manual)",
                        callback_data="add_acc_skip:totp_secret",
                    )
                ]
            ]
        )
    if field == "proxy_url":
        return InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="⏭️ تخطي (بدون بروكسي / Direct)",
                        callback_data="add_acc_skip:proxy_url",
                    )
                ]
            ]
        )
    return None


# ------------------------------------------------------------------ #
#  Command Handlers                                                    #
# ------------------------------------------------------------------ #


async def cmd_start_or_help(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/start and /help: list admin commands with live DRY_RUN & PANIC_STOP banner."""
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        panic = await is_panic_stopped(session)

    banner = format_status_banner(settings.DRY_RUN, panic)
    text = (
        f"🤖 Plati Arbitrage Admin Bot | لوحة تحكم الإدارة\n\n"
        f"{banner}\n\n"
        f"📋 Admin Commands | الأوامر المتاحة:\n"
        f"• /status — System health, balances, rates, listings & orders | ملخص النظام\n"
        f"• /accounts — List MS accounts (masked email, balance, quotas) | قائمة الحسابات\n"
        f"• /add_acc — Add MS account (interactive wizard or key=value) | إضافة حساب\n"
        f"  Example: /add_acc email=... password=... totp_secret=... proxy_url=... balance_usd=500 funding_rate=0.85\n"
        f"• /import_accs — Bulk import Outlook OAuth2 / TOTP accounts | استيراد حسابات بالجملة\n"
        f"• /add_steam_keys — Bulk add Steam bonus keys | إضافة مفاتيح Steam للمكافآت\n"
        f"• /update_rate <account_id|default> <rate> — Update funding rate (0 < rate <= 1) | تحديث النسبة\n"
        f"• /update_balance <account_id> <balance_usd> — Update balance after top-up | تحديث الرصيد\n"
        f"• /refill_plan — Calculate smallest gift card top-up to drain dust accounts | خطة تصفير الرصيد المتبقي\n"
        f"• /retire_acc <account_id> — Retire/disable an MS account manually | إيقاف وتقاعد الحساب\n"
        f"• /scan [refresh] — Run immediate market scan (add 'refresh' to re-fetch Xbox Store) | فحص السوق الآن\n"
        f"• /check <game title> — Instant check 1 game on Xbox US vs Plati.market | فحص لعبة محددة الآن\n"
        f"• /listings — Show active & paused listings, stop-loss floors & net profits | العروض النشطة والمتوقفة\n"
        f"• /unpause <pid> — Verify live Xbox US price, balance & breakeven and re-enable a listing | إعادة تفعيل عرض\n"
        f"• /unpause_all — Re-evaluate & reactivate all eligible auto-paused listings | إعادة تفعيل جميع العروض المؤهلة\n"
        f"• /set_floor <id> <price|auto> — Set custom stop-loss floor USD (or 'auto') | تعيين حد السعر الأدنى\n"
        f"• /set_stock <id> <qty> <unit_cost_usd> [on_demand] — Set stocked key lot & unit cost | تعيين مخزون المفاتيح\n"
        f"• /pin_comp <pid> <comp_id...|clear> — Pin trusted competitors | تثبيت المنافسين الموثوقين\n"
        f"• /exclude_comp <pid> <comp_id...|clear> — Exclude competitors from repricing | استبعاد منافس\n"
        f"• /sync_listings — List live Plati products & tracking status | مزامنة إعلانات Plati\n"
        f"• /link <id> <price|url> — Link listing in 1 step for Fulfillment + Repricer | ربط إعلان بخطوة واحدة\n"
        f"• /auto_sync — Review untracked Plati listings & opt-in track/ignore | مراجعة ومزامنة الإعلانات\n"
        f"• /unignore <id...> — Remove listing ID(s) from /auto_sync ignore list | إزالة من التجاهل\n"
        f"• /ignore_partner <id...> — Bulk-ignore partner listings & pause tracking | تجاهل إعلانات الشريك\n"
        f"• /reprice — Run competitive auto-repricer now | تحديث الأسعار الآن\n"
        f"• /fix_categories — Audit & fix Plati catalog categories | فحص وإصلاح أقسام Plati\n"
        f"• /reprice_off <pid> — Pause auto-repricer for a listing (keep fulfillment active) | إيقاف التسعير الآلي\n"
        f"• /reprice_on <pid> — Resume auto-repricer for a listing | استئناف التسعير الآلي\n"
        f"• /chat <invoice_id> <message> — Send message to buyer in Digiseller order chat | مراسلة العميل في الشات\n"
        f"• /panic_stop [reason] — Halt operations & pause active listings | إيقاف طارئ\n"
        f"• /resume — Clear PANIC_STOP (does not re-enable old listings) | استئناف التشغيل\n"
        f"• /cancel — Cancel active /add_acc wizard | إلغاء الإدخال الحالي"
    )
    await message.answer(text)


_ADMIN_DRAFT_EDIT_PREFIX = "ADMIN_DRAFT_EDIT:"
_ADMIN_MANUAL_CODE_PREFIX = "ADMIN_MANUAL_CODE:"
ADMIN_CHAT_REPLY_PREFIX = "ADMIN_CHAT_REPLY:"
ADMIN_CHAT_REPLY_TTL_SECONDS = 1800  # 30 minutes


async def cmd_cancel(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/cancel: clear any active FSM state and persisted admin edit/manual-code/chat intents."""
    current = await state.get_state()
    await state.clear()

    cleared_db = False
    uid = getattr(getattr(message, "from_user", None), "id", None)
    if uid is not None:
        try:
            sf = _resolve_session_factory(session_factory)
            async with sf() as session:
                for prefix in (
                    _ADMIN_DRAFT_EDIT_PREFIX,
                    _ADMIN_MANUAL_CODE_PREFIX,
                    ADMIN_CHAT_REPLY_PREFIX,
                ):
                    row = await session.get(SystemSetting, f"{prefix}{uid}")
                    if row is not None:
                        await session.delete(row)
                        cleared_db = True
                if cleared_db:
                    await session.flush()
        except Exception:
            pass

    if current is None and not cleared_db:
        await message.answer("ℹ️ No active operation to cancel | لا توجد عملية نشطة.")
    else:
        await message.answer("❎ Operation cancelled | تم إلغاء العملية.")


async def cmd_status(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/status: show active MS accounts, balance, min/max rate, listings, orders, flags."""
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        panic = await is_panic_stopped(session)
        default_rate = await get_default_funding_rate(session)

        active_accounts = (
            await session.scalars(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).all()
        total_accounts = await session.scalar(select(func.count(MSAccount.id))) or 0

        active_listings_count = (
            await session.scalar(
                select(func.count(DigisellerListing.id)).where(
                    DigisellerListing.is_active.is_(True)
                )
            )
            or 0
        )

        order_rows = (
            await session.execute(
                select(Order.status, func.count(Order.id))
                .where(Order.status.in_(OPEN_ORDER_STATUSES))
                .group_by(Order.status)
            )
        ).all()

        steam_keys_available = (
            await session.scalar(
                select(func.count(SteamBonusKey.id)).where(
                    SteamBonusKey.is_used.is_(False)
                )
            )
            or 0
        )
        steam_keys_total = (
            await session.scalar(select(func.count(SteamBonusKey.id))) or 0
        )

    active_count = len(active_accounts)
    total_balance = sum(acc.balance_usd for acc in active_accounts)
    if active_accounts:
        min_rate = min(acc.funding_rate for acc in active_accounts)
        max_rate = max(acc.funding_rate for acc in active_accounts)
        rate_summary = f"{format_rate(min_rate)} – {format_rate(max_rate)}"
    else:
        rate_summary = "N/A"

    orders_by_status = {status: 0 for status in OPEN_ORDER_STATUSES}
    for status_name, count in order_rows:
        orders_by_status[str(status_name)] = int(count)
    total_open_orders = sum(orders_by_status.values())

    order_lines = "\n".join(
        f"  • {status_name}: {orders_by_status[status_name]}"
        for status_name in OPEN_ORDER_STATUSES
    )
    banner = format_status_banner(settings.DRY_RUN, panic)

    text = (
        f"📊 System Status | حالة النظام\n\n"
        f"{banner}\n\n"
        f"🏦 MS Accounts | حسابات مايكروسوفت:\n"
        f"• Active accounts: {active_count} (total: {total_accounts})\n"
        f"• Total available balance: ${total_balance:.2f}\n"
        f"• Funding rate (min / max): {rate_summary}\n"
        f"• Default funding rate: {format_rate(default_rate)}\n\n"
        f"🛒 Digiseller Listings | العروض النشطة:\n"
        f"• Active listings: {active_listings_count}\n\n"
        f"🎁 Steam Bonus Keys | مفاتيح المكافآت:\n"
        f"• Available stock: {steam_keys_available} (total: {steam_keys_total})\n\n"
        f"📦 Open Orders | الطلبات المفتوحة ({total_open_orders}):\n"
        f"{order_lines}"
    )
    await message.answer(text)


async def cmd_accounts(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/accounts: list all MSAccount rows with masked email, balance, rate, quotas, status."""
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        accounts = (
            await session.scalars(select(MSAccount).order_by(MSAccount.id.asc()))
        ).all()

    if not accounts:
        await message.answer(
            "📭 No MS accounts registered yet. Use /add_acc to add one.\n"
            "لا توجد حسابات مايكروسوفت مسجلة بعد."
        )
        return

    lines = [f"🏦 MS Accounts ({len(accounts)}) | قائمة الحسابات:\n"]
    for acc in accounts:
        badge = STATUS_BADGES.get(acc.status, "❔")
        bal_warn = " ⚠️" if acc.balance_usd > settings.MAX_ACCOUNT_BALANCE_USD else ""
        auth_mode = _format_auth_mode_label(acc)
        proxy_display = mask_proxy_url(acc.proxy_url)
        lines.append(
            f"{badge} #{acc.id} | {mask_email(acc.email)} | "
            f"${acc.balance_usd:.2f}{bal_warn} | rate={format_rate(acc.funding_rate)} | "
            f"Auth: {auth_mode} | Proxy: {proxy_display} | "
            f"gifts_24h/14d: {acc.gifts_sent_24h}/{acc.gifts_sent_14d} "
            f"(max {settings.MAX_GIFTS_PER_ACCOUNT_24H}/{settings.MAX_GIFTS_PER_ACCOUNT_14D}) | "
            f"status={acc.status}"
        )

    await send_long_message(message, "\n".join(lines))


def _resolve_direct_proxy_if_needed(data: dict[str, Any]) -> dict[str, Any]:
    """Resolve _DIRECT_PROXY_SENTINEL into direct://{email} once email is known."""
    if data.get("proxy_url") == _DIRECT_PROXY_SENTINEL and data.get("email"):
        resolved = dict(data)
        resolved["proxy_url"] = make_direct_proxy_url(str(data["email"]))
        return resolved
    return data


async def _send_wizard_message(
    target_message: Optional[Message],
    text: str,
    *,
    bot: Any = None,
    chat_id: Optional[int] = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    if (
        target_message is not None
        and hasattr(target_message, "answer")
        and getattr(target_message, "bot", None) is not None
    ):
        await target_message.answer(text, reply_markup=reply_markup)
        return
    bot_obj = bot or (getattr(target_message, "bot", None) if target_message is not None else None)
    target_chat = chat_id
    if target_chat is None and target_message is not None and getattr(target_message, "chat", None) is not None:
        target_chat = int(target_message.chat.id)
    if bot_obj is not None and target_chat is not None and target_chat > 0:
        from aiogram.methods import SendMessage

        send_fn = getattr(bot_obj, "send_message", None)
        if callable(send_fn):
            await send_fn(chat_id=target_chat, text=text, reply_markup=reply_markup)
        else:
            await bot_obj(SendMessage(chat_id=target_chat, text=text, reply_markup=reply_markup))


async def _finalize_account_creation(
    message: Optional[Message],
    state: FSMContext,
    session_factory: SessionFactory,
    data: dict[str, Any],
    *,
    bot: Any = None,
    chat_id: Optional[int] = None,
) -> None:
    """Persist validated MSAccount fields with encryption and send admin confirmation."""
    data = _resolve_direct_proxy_if_needed(data)
    email = data["email"]
    password = data["password"]
    totp_secret = data["totp_secret"]
    proxy_url = data["proxy_url"]
    balance_usd = float(data.get("balance_usd", 0.0))

    try:
        async with session_factory() as session:
            funding_rate = (
                float(data["funding_rate"])
                if "funding_rate" in data and data["funding_rate"] is not None
                else await get_default_funding_rate(session)
            )
            account = await _create_ms_account(
                session,
                email=email,
                password=password,
                totp_secret=totp_secret,
                proxy_url=proxy_url,
                balance_usd=balance_usd,
                funding_rate=funding_rate,
            )
    except DuplicateAccountFieldError as exc:
        await state.clear()
        await _send_wizard_message(message, str(exc), bot=bot, chat_id=chat_id)
        return
    except IntegrityError as exc:
        await state.clear()
        logger.warning("IntegrityError creating MSAccount: {}", exc)
        await _send_wizard_message(
            message,
            "❌ Duplicate email or proxy_url rejected by database constraint.\n"
            "البريد الإلكتروني أو البروكسي مسجل مسبقاً.",
            bot=bot,
            chat_id=chat_id,
        )
        return
    except ValueError as exc:
        await state.clear()
        logger.error("Failed to encrypt MSAccount credentials: {}", exc)
        await _send_wizard_message(
            message,
            f"❌ Failed to save account (encryption configuration error): {exc}\n"
            "تعذر تشفير البيانات — تأكد من إعداد ENCRYPTION_KEY.",
            bot=bot,
            chat_id=chat_id,
        )
        return

    await state.clear()

    is_manual_auth = False
    try:
        is_manual_auth = decode_secret_payload(totp_secret).get("type") == "manual"
    except Exception:
        pass
    cred_line = (
        "• Auth Mode: Manual (بدون 2FA/OAuth — Password encrypted with Fernet 🔐)"
        if is_manual_auth
        else "• Credentials: Password & TOTP encrypted with Fernet 🔐"
    )

    lines = [
        "✅ MS Account added successfully | تمت إضافة الحساب بنجاح\n",
        f"• ID: #{account.id}",
        f"• Email: {mask_email(account.email)}",
        f"• Proxy: {mask_proxy_url(account.proxy_url)}",
        f"• Balance: ${account.balance_usd:.2f}",
        f"• Funding Rate: {format_rate(account.funding_rate)}",
        f"• Status: {account.status}",
        cred_line,
    ]
    warning = _high_balance_warning(account.balance_usd)
    if warning:
        lines.append(f"\n{warning}")

    await _send_wizard_message(message, "\n".join(lines), bot=bot, chat_id=chat_id)


async def _advance_add_acc_wizard(
    message: Optional[Message],
    state: FSMContext,
    session_factory: SessionFactory,
    *,
    updated_fields: dict[str, Any],
    extra_notice: Optional[str] = None,
    bot: Any = None,
    chat_id: Optional[int] = None,
) -> None:
    """Update FSM data, prompt for the next missing field, or finalize creation."""
    await state.update_data(**updated_fields)
    data = _resolve_direct_proxy_if_needed(await state.get_data())
    if data.get("proxy_url") != (await state.get_data()).get("proxy_url"):
        await state.update_data(proxy_url=data["proxy_url"])

    next_field = next((f for f in ADD_ACC_FIELD_ORDER if f not in data), None)
    if next_field is None:
        await _finalize_account_creation(
            message, state, session_factory, data, bot=bot, chat_id=chat_id
        )
        return

    async with session_factory() as session:
        default_rate = await get_default_funding_rate(session)

    await state.set_state(STATE_BY_FIELD[next_field])
    prompt = _prompt_for_add_acc_field(next_field, default_rate)
    if extra_notice:
        prompt = f"{extra_notice}\n\n{prompt}"
    markup = _reply_markup_for_add_acc_field(next_field)
    await _send_wizard_message(
        message, prompt, bot=bot, chat_id=chat_id, reply_markup=markup
    )


async def cmd_add_acc(
    message: Message,
    command: CommandObject,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/add_acc: start interactive FSM wizard or parse key=value arguments."""
    sf = _resolve_session_factory(session_factory)
    await state.clear()

    args_text = (command.args or "").strip()
    if not args_text:
        async with sf() as session:
            default_rate = await get_default_funding_rate(session)
        await state.set_state(AddAccountStates.email)
        await message.answer(
            "➕ Add MS Account Wizard | معالج إضافة حساب مايكروسوفت\n\n"
            + _prompt_for_add_acc_field("email", default_rate)
        )
        return

    try:
        raw_kv = _parse_kv_args(args_text)
        validated: dict[str, Any] = {}
        if "email" in raw_kv:
            validated["email"] = _validate_email(raw_kv["email"])
        if "password" in raw_kv:
            validated["password"] = _validate_password(raw_kv["password"])
        if "totp_secret" in raw_kv:
            if is_skip_token(raw_kv["totp_secret"]):
                validated["totp_secret"] = encode_manual_secret()
            else:
                validated["totp_secret"] = _validate_totp_secret(raw_kv["totp_secret"])
        if "proxy_url" in raw_kv:
            if is_skip_token(raw_kv["proxy_url"]):
                if "email" in validated:
                    validated["proxy_url"] = make_direct_proxy_url(validated["email"])
                else:
                    validated["proxy_url"] = _DIRECT_PROXY_SENTINEL
            else:
                validated["proxy_url"] = _validate_proxy_url(raw_kv["proxy_url"])
        if "balance_usd" in raw_kv:
            validated["balance_usd"] = _parse_balance_usd(raw_kv["balance_usd"])
        if "funding_rate" in raw_kv:
            validated["funding_rate"] = _parse_funding_rate(raw_kv["funding_rate"])
    except ValueError as exc:
        await message.answer(f"❌ Invalid /add_acc argument: {exc}")
        return

    # Pre-check duplicates for any supplied email / proxy_url
    proxy_for_dup = (
        None
        if validated.get("proxy_url") == _DIRECT_PROXY_SENTINEL
        else validated.get("proxy_url")
    )
    try:
        async with sf() as session:
            await _ensure_account_fields_unique(
                session,
                email=validated.get("email"),
                proxy_url=proxy_for_dup,
            )
    except DuplicateAccountFieldError as exc:
        await message.answer(str(exc))
        return

    required = ("email", "password", "totp_secret", "proxy_url")
    if all(field in validated for field in required):
        validated.setdefault("balance_usd", 0.0)
        await _finalize_account_creation(message, state, sf, validated)
        return

    notice = None
    if "balance_usd" in validated:
        notice = _high_balance_warning(validated["balance_usd"])
    await _advance_add_acc_wizard(
        message,
        state,
        sf,
        updated_fields=validated,
        extra_notice=notice,
    )


async def fsm_add_acc_email(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    if not message.text:
        await message.answer("❌ Please send the email as text (or /cancel).")
        return
    try:
        email = _validate_email(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}")
        return

    sf = _resolve_session_factory(session_factory)
    try:
        async with sf() as session:
            await _ensure_account_fields_unique(session, email=email)
    except DuplicateAccountFieldError as exc:
        await message.answer(f"{exc}\nSend a different email or /cancel.")
        return

    await _advance_add_acc_wizard(message, state, sf, updated_fields={"email": email})


async def fsm_add_acc_password(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    if not message.text:
        await message.answer("❌ Please send the password as text (or /cancel).")
        return
    try:
        password = _validate_password(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}")
        return

    sf = _resolve_session_factory(session_factory)
    await _advance_add_acc_wizard(message, state, sf, updated_fields={"password": password})


async def fsm_add_acc_totp(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    if not message.text:
        await message.answer(
            "❌ Please send the TOTP secret as text, send 'skip', or /cancel."
        )
        return
    if is_skip_token(message.text):
        totp_secret = encode_manual_secret()
    else:
        try:
            totp_secret = _validate_totp_secret(message.text)
        except ValueError as exc:
            await message.answer(f"❌ {exc}")
            return

    sf = _resolve_session_factory(session_factory)
    await _advance_add_acc_wizard(
        message, state, sf, updated_fields={"totp_secret": totp_secret}
    )


async def fsm_add_acc_proxy(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    if not message.text:
        await message.answer(
            "❌ Please send the proxy URL as text, send 'skip', or /cancel."
        )
        return

    sf = _resolve_session_factory(session_factory)
    if is_skip_token(message.text):
        data = await state.get_data()
        email = data.get("email")
        if not email:
            await message.answer("❌ Missing account email in wizard. Please restart /add_acc.")
            await state.clear()
            return
        proxy_url = make_direct_proxy_url(str(email))
    else:
        try:
            proxy_url = _validate_proxy_url(message.text)
        except ValueError as exc:
            await message.answer(f"❌ {exc}")
            return

    try:
        async with sf() as session:
            await _ensure_account_fields_unique(session, proxy_url=proxy_url)
    except DuplicateAccountFieldError as exc:
        await message.answer(f"{exc}\nSend a different proxy URL or /cancel.")
        return

    await _advance_add_acc_wizard(
        message, state, sf, updated_fields={"proxy_url": proxy_url}
    )


async def cb_add_acc_skip(
    callback: CallbackQuery,
    state: FSMContext,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle inline skip buttons for optional TOTP / Proxy steps in /add_acc."""
    data_str = callback.data or ""
    field = data_str.split(":", 1)[1].strip() if ":" in data_str else ""
    current_state = await state.get_state()
    sf = _resolve_session_factory(session_factory)

    bot_obj = bot or getattr(callback, "bot", None)
    msg = getattr(callback, "message", None)
    msg_obj = msg if isinstance(msg, Message) else None
    chat_id: Optional[int] = None
    if msg_obj is not None and getattr(msg_obj, "chat", None) is not None:
        chat_id = int(msg_obj.chat.id)
    elif getattr(callback, "from_user", None) is not None:
        chat_id = int(callback.from_user.id)

    async def _answer_cb(text: Optional[str] = None) -> None:
        if getattr(callback, "bot", None) is not None or bot_obj is not None:
            try:
                await callback.answer(text=text)
            except Exception:
                pass

    if field == "totp_secret" and current_state == AddAccountStates.totp_secret.state:
        await _answer_cb("Skipped 2FA (Manual)")
        await _advance_add_acc_wizard(
            msg_obj,
            state,
            sf,
            updated_fields={"totp_secret": encode_manual_secret()},
            bot=bot_obj,
            chat_id=chat_id,
        )
        return

    if field == "proxy_url" and current_state == AddAccountStates.proxy_url.state:
        fsm_data = await state.get_data()
        email = fsm_data.get("email")
        if not email:
            await _answer_cb("Session expired.")
            await state.clear()
            return
        proxy_url = make_direct_proxy_url(str(email))
        try:
            async with sf() as session:
                await _ensure_account_fields_unique(session, proxy_url=proxy_url)
        except DuplicateAccountFieldError as exc:
            await _answer_cb("Duplicate proxy.")
            await _send_wizard_message(msg_obj, str(exc), bot=bot_obj, chat_id=chat_id)
            return

        await _answer_cb("Skipped Proxy (Direct)")
        await _advance_add_acc_wizard(
            msg_obj,
            state,
            sf,
            updated_fields={"proxy_url": proxy_url},
            bot=bot_obj,
            chat_id=chat_id,
        )
        return

    await _answer_cb("This step is no longer active.")


async def fsm_add_acc_balance(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    if not message.text:
        await message.answer("❌ Please send the USD balance as a number (or /cancel).")
        return
    try:
        balance_usd = _parse_balance_usd(message.text)
    except ValueError as exc:
        await message.answer(f"❌ {exc}")
        return

    sf = _resolve_session_factory(session_factory)
    warning = _high_balance_warning(balance_usd)
    await _advance_add_acc_wizard(
        message,
        state,
        sf,
        updated_fields={"balance_usd": balance_usd},
        extra_notice=warning,
    )


async def fsm_add_acc_rate(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    if not message.text:
        await message.answer("❌ Please send the funding rate as a number (or /cancel).")
        return

    sf = _resolve_session_factory(session_factory)
    raw = message.text.strip()
    if raw.lower() in {"default", "skip", "-"}:
        async with sf() as session:
            rate = await get_default_funding_rate(session)
    else:
        try:
            rate = _parse_funding_rate(raw)
        except ValueError as exc:
            await message.answer(f"❌ {exc}")
            return

    await _advance_add_acc_wizard(
        message, state, sf, updated_fields={"funding_rate": rate}
    )


async def _run_bulk_import(
    message: Message,
    raw_text: str,
    session_factory: SessionFactory,
) -> None:
    """Validate, encrypt, and bulk-insert MS accounts from pasted lines."""
    try:
        async with session_factory() as session:
            result = await bulk_import_accounts(session, raw_text)
    except ValueError as exc:
        logger.error("Bulk account import failed (encryption/config): {}", exc)
        await message.answer(
            f"❌ Failed to import accounts: {exc}\n"
            "تعذر استيراد الحسابات — تأكد من إعداد ENCRYPTION_KEY."
        )
        return
    except IntegrityError as exc:
        logger.warning("IntegrityError during /import_accs: {}", exc)
        await message.answer(
            "❌ Duplicate email or proxy_url rejected by database constraint.\n"
            "البريد الإلكتروني أو البروكسي مسجل مسبقاً."
        )
        return

    if not result.imported and not result.errors:
        await message.answer(
            "ℹ️ No account lines found. Paste one or more lines or /cancel.\n"
            "لم يتم العثور على أسطر حسابات صالحة."
        )
        return

    lines = [
        f"📥 Bulk Account Import Complete | اكتمل استيراد الحسابات\n",
        f"• Imported | تم استيراد: {len(result.imported)}",
        f"• Skipped/Errors | مرفوض/مكرر: {len(result.errors)}",
    ]

    if result.imported:
        lines.append("\n✅ Imported Accounts:")
        for acc in result.imported:
            warn = " ⚠️" if acc.balance_usd > settings.MAX_ACCOUNT_BALANCE_USD else ""
            lines.append(
                f"  • #{acc.id} | {mask_email(acc.email)} | "
                f"{mask_proxy_url(acc.proxy_url)} | "
                f"${acc.balance_usd:.2f}{warn} | rate={format_rate(acc.funding_rate)}"
            )

    if result.errors:
        lines.append("\n⚠️ Skipped Lines:")
        for err in result.errors:
            lines.append(f"  • Line {err.line_number} ({err.email_hint}): {err.reason}")

    await send_long_message(message, "\n".join(lines))


async def cmd_import_accs(
    message: Message,
    command: CommandObject,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """
    /import_accs: bulk-import Outlook OAuth2 or TOTP accounts.

    Accepts inline multi-line args or enters FSM to accept pasted lines:
      email|pass|refresh_token|client_id|proxy_url|balance_usd|funding_rate
    """
    sf = _resolve_session_factory(session_factory)
    await state.clear()

    args_text = (command.args or "").strip()
    if args_text:
        await _run_bulk_import(message, args_text, sf)
        return

    await state.set_state(ImportAccountsStates.waiting_for_lines)
    await message.answer(
        "📥 Bulk Import MS Accounts | استيراد حسابات مايكروسوفت بالجملة\n\n"
        "Paste one or multiple lines (or /cancel):\n"
        "email|pass|refresh_token|client_id|proxy_url|balance_usd|funding_rate\n\n"
        "Example:\n"
        "user1@outlook.com|P@ss123|M.C501_...|9e5f94bc-...|socks5://u:p@1.2.3.4:1080|250.00|0.85\n\n"
        "Also supports standard TOTP:\n"
        "user2@live.com|P@ss456|JBSWY3DPEHPK3PXP|http://u:p@5.6.7.8:8080|100.00|0.86",
    )


async def fsm_import_accs_lines(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle pasted multi-line accounts in ImportAccountsStates.waiting_for_lines."""
    if not message.text or not message.text.strip():
        await message.answer("❌ Please paste account lines as text (or /cancel).")
        return

    sf = _resolve_session_factory(session_factory)
    await state.clear()
    await _run_bulk_import(message, message.text, sf)


async def import_steam_bonus_keys(
    session: AsyncSession,
    raw_text: str,
) -> tuple[list[str], list[str], int]:
    """
    Parse one-per-line Steam bonus keys, skip duplicates (DB + batch), and
    persist new ``SteamBonusKey`` rows.

    Returns:
        ``(added_keys, skipped_keys, available_stock_after)``
    """
    candidates: list[str] = []
    for raw_line in raw_text.splitlines():
        cleaned = raw_line.strip()
        if not cleaned or cleaned.startswith("#"):
            continue
        candidates.append(cleaned)

    if not candidates:
        available = (
            await session.scalar(
                select(func.count(SteamBonusKey.id)).where(
                    SteamBonusKey.is_used.is_(False)
                )
            )
            or 0
        )
        return [], [], int(available)

    existing_vals = set(
        (await session.scalars(select(SteamBonusKey.key_value))).all()
    )
    existing_lower = {v.lower() for v in existing_vals}
    seen_batch_lower: set[str] = set()

    added: list[str] = []
    skipped: list[str] = []

    for key_val in candidates:
        if len(key_val) > 64:
            skipped.append(key_val)
            continue
        low = key_val.lower()
        if low in existing_lower or low in seen_batch_lower:
            skipped.append(key_val)
            continue
        seen_batch_lower.add(low)
        session.add(SteamBonusKey(key_value=key_val, is_used=False))
        added.append(key_val)

    await session.flush()

    available_after = (
        await session.scalar(
            select(func.count(SteamBonusKey.id)).where(
                SteamBonusKey.is_used.is_(False)
            )
        )
        or 0
    )
    return added, skipped, int(available_after)


async def _run_steam_keys_import(
    message: Message,
    raw_text: str,
    session_factory: SessionFactory,
) -> None:
    try:
        async with session_factory() as session:
            added, skipped, available = await import_steam_bonus_keys(
                session, raw_text
            )
    except IntegrityError as exc:
        logger.warning("IntegrityError during /add_steam_keys: {}", exc)
        await message.answer(
            "❌ Duplicate Steam key rejected by database constraint."
        )
        return

    if not added and not skipped:
        await message.answer(
            "ℹ️ No Steam keys found. Paste one key per line or /cancel."
        )
        return

    await message.answer(
        f"🎁 Steam Bonus Keys Updated | تم تحديث مخزون مفاتيح Steam\n\n"
        f"• Added | تمت إضافة: {len(added)}\n"
        f"• Skipped (duplicates/invalid) | مكرر/مرفوض: {len(skipped)}\n"
        f"• Available stock | المتاح حالياً: {available}"
    )


async def cmd_add_steam_keys(
    message: Message,
    command: CommandObject,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/add_steam_keys: stock the SteamBonusKey table (one key per line)."""
    sf = _resolve_session_factory(session_factory)
    await state.clear()

    args_text = (command.args or "").strip()
    if args_text:
        await _run_steam_keys_import(message, args_text, sf)
        return

    await state.set_state(AddSteamKeysStates.waiting_for_keys)
    await message.answer(
        "🎁 Add Steam Bonus Keys | إضافة مفاتيح Steam للمكافآت\n\n"
        "Paste one Steam key per line (or /cancel):\n"
        "أرسل مفاتيح Steam (مفتاح واحد في كل سطر):"
    )


async def fsm_add_steam_keys(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle pasted Steam keys in AddSteamKeysStates.waiting_for_keys."""
    if not message.text or not message.text.strip():
        await message.answer("❌ Please paste Steam keys as text (or /cancel).")
        return

    sf = _resolve_session_factory(session_factory)
    await state.clear()
    await _run_steam_keys_import(message, message.text, sf)


async def cmd_update_rate(
    message: Message,
    command: CommandObject,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/update_rate <account_id|default> <rate>: update account or default funding rate."""
    try:
        target, rate = _parse_target_and_value(
            command.args,
            id_keys=("account_id", "id", "target"),
            val_keys=("rate", "funding_rate"),
            allow_default=True,
        )
        if rate <= 0.0 or rate > 1.0:
            raise ValueError("Funding rate must satisfy 0 < rate <= 1.")
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Usage | الاستخدام:\n"
            "• /update_rate <account_id|default> <rate>\n"
            "• /update_rate account_id=3 rate=0.87"
        )
        return

    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        if target == "default":
            await upsert_system_setting(
                session, "DEFAULT_FUNDING_RATE", format_rate(rate)
            )
            await message.answer(
                f"✅ Default funding rate updated | تم تحديث نسبة التمويل الافتراضية\n"
                f"• SystemSetting['DEFAULT_FUNDING_RATE'] = {format_rate(rate)}"
            )
            return

        account = await session.scalar(
            select(MSAccount).where(MSAccount.id == target).with_for_update()
        )
        if account is None:
            await message.answer(
                f"❌ MSAccount #{target} not found | الحساب #{target} غير موجود."
            )
            return

        old_rate = account.funding_rate
        account.funding_rate = rate
        masked = mask_email(account.email)

    await message.answer(
        f"✅ Funding rate updated | تم تحديث نسبة الحساب\n"
        f"• Account: #{target} ({masked})\n"
        f"• Rate: {format_rate(old_rate)} → {format_rate(rate)}"
    )


async def cmd_update_balance(
    message: Message,
    command: CommandObject,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/update_balance <account_id> <balance_usd>: update account USD balance."""
    try:
        target, balance_usd = _parse_target_and_value(
            command.args,
            id_keys=("account_id", "id"),
            val_keys=("balance_usd", "balance"),
            allow_default=False,
        )
        if balance_usd < 0.0:
            raise ValueError("Balance must be >= 0 USD.")
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Usage | الاستخدام:\n"
            "• /update_balance <account_id> <balance_usd>\n"
            "• /update_balance account_id=3 balance_usd=450.00"
        )
        return

    assert isinstance(target, int)
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        account = await session.scalar(
            select(MSAccount).where(MSAccount.id == target).with_for_update()
        )
        if account is None:
            await message.answer(
                f"❌ MSAccount #{target} not found | الحساب #{target} غير موجود."
            )
            return

        old_balance = account.balance_usd
        account.balance_usd = balance_usd
        masked = mask_email(account.email)
        if balance_usd > old_balance:
            for key in (LAST_REACTIVATION_CHECK_KEY, REACTIVATION_BATCH_STATE_KEY):
                row = await session.get(SystemSetting, key)
                if row is not None:
                    await session.delete(row)

    lines = [
        "✅ Account balance updated | تم تحديث رصيد الحساب",
        f"• Account: #{target} ({masked})",
        f"• Balance: ${old_balance:.2f} → ${balance_usd:.2f}",
    ]
    warning = _high_balance_warning(balance_usd)
    if warning:
        lines.append(f"\n{warning}")

    await message.answer("\n".join(lines))


_GIFT_CARD_DENOMINATIONS: tuple[int, ...] = (5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 60, 70, 75, 100)
_DUST_BALANCE_CEILING_USD = Decimal("25.00")
_RETIRE_THRESHOLD_USD = Decimal("1.00")


def _find_best_refill_option(
    *,
    balance: Decimal,
    funding_rate: Decimal,
    listing_candidates: list[tuple[DigisellerListing, XboxGame, Decimal]],
    fee_pct: Decimal,
    min_profit: Decimal,
) -> Optional[tuple[bool, int, Decimal, Decimal, Decimal, XboxGame]]:
    """
    Find the best (zero_out_ok, card_usd, remainder, net_profit, xbox_cost, game) plan
    for topping up a dust MS account to buy one profitable listed game and drain < $1.00.
    """
    exact_matches: list[tuple[int, Decimal, Decimal, Decimal, XboxGame]] = []
    fallback_matches: list[tuple[int, Decimal, Decimal, Decimal, XboxGame]] = []

    for listing, game, xbox_cost in listing_candidates:
        sell_price = Decimal(str(listing.current_price_usd)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=funding_rate,
            total_fee_pct=fee_pct,
        )
        if net_profit <= Decimal("0.00"):
            continue
        meets_min = net_profit >= min_profit
        for card_usd in _GIFT_CARD_DENOMINATIONS:
            new_balance = balance + Decimal(str(card_usd))
            if new_balance < xbox_cost:
                continue
            remainder = (new_balance - xbox_cost).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            entry = (card_usd, remainder, -net_profit, xbox_cost, game)
            if remainder < _RETIRE_THRESHOLD_USD and meets_min:
                exact_matches.append(entry)
            elif remainder < _RETIRE_THRESHOLD_USD:
                fallback_matches.append(entry)
            elif meets_min:
                fallback_matches.append(entry)

    if exact_matches:
        exact_matches.sort(key=lambda item: (item[0], item[1], item[2]))
        card_usd, remainder, neg_profit, xbox_cost, game = exact_matches[0]
        return (True, card_usd, remainder, -neg_profit, xbox_cost, game)

    if fallback_matches:
        fallback_matches.sort(key=lambda item: (item[1] >= _RETIRE_THRESHOLD_USD, item[0], item[1], item[2]))
        card_usd, remainder, neg_profit, xbox_cost, game = fallback_matches[0]
        return (remainder < _RETIRE_THRESHOLD_USD, card_usd, remainder, -neg_profit, xbox_cost, game)

    return None


async def cmd_refill_plan(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """
    /refill_plan:
      Inspect active MS accounts with dust balances ($1.00 <= balance < $25.00 or
      unable to cover the cheapest active listing) and suggest the smallest USD gift card
      top-up needed to fulfill one profitable active listing and drain balance < $1.00.
    """
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        active_accounts = list(
            await session.scalars(
                select(MSAccount)
                .where(MSAccount.status == MSAccountStatus.active.value)
                .order_by(MSAccount.balance_usd.asc(), MSAccount.id.asc())
            )
        )
        listing_rows = list(
            (
                await session.execute(
                    select(DigisellerListing, XboxGame)
                    .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                    .where(DigisellerListing.is_active.is_(True))
                    .order_by(DigisellerListing.id.asc())
                )
            ).all()
        )

    if not active_accounts:
        await message.answer("⚪ No active MS accounts found | لا توجد حسابات مايكروسوفت نشطة.")
        return

    listing_candidates: list[tuple[DigisellerListing, XboxGame, Decimal]] = []
    for listing, game in listing_rows:
        raw_cost = (
            game.us_sale_price_usd
            if game.is_on_sale and game.us_sale_price_usd is not None
            else game.us_list_price_usd
        )
        if raw_cost is None:
            continue
        xbox_cost = Decimal(str(raw_cost)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if xbox_cost > Decimal("0.00"):
            listing_candidates.append((listing, game, xbox_cost))

    cheapest_cost = min((item[2] for item in listing_candidates), default=None)
    dust_accounts: list[MSAccount] = []
    for acc in active_accounts:
        bal = Decimal(str(acc.balance_usd)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if bal < _DUST_BALANCE_CEILING_USD or (cheapest_cost is not None and bal < cheapest_cost):
            dust_accounts.append(acc)

    if not dust_accounts:
        cheapest_str = f"${cheapest_cost:.2f}" if cheapest_cost is not None else "N/A"
        await message.answer(
            "✅ No dust accounts found | لا توجد حسابات بأرصدة متبقية صغيرة.\n"
            f"All active accounts are >= $25.00 and cover cheapest active listing ({cheapest_str})."
        )
        return

    fee_pct = settings.total_fee_decimal
    min_profit = settings.min_net_profit_decimal
    lines = ["🧮 Gift Card Refill & Zero-Out Plan | خطة شحن وتصفير الحسابات:\n"]

    for acc in dust_accounts:
        bal = Decimal(str(acc.balance_usd)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        masked = mask_email(acc.email)
        if bal < _RETIRE_THRESHOLD_USD:
            lines.append(
                f"• #{acc.id} ({masked}) | Balance: ${bal:.2f}\n"
                f"  ♻️ Ready to retire now (< $1.00) — run /retire_acc {acc.id}"
            )
            continue

        if not listing_candidates:
            lines.append(
                f"• #{acc.id} ({masked}) | Balance: ${bal:.2f}\n"
                "  ℹ️ No active listings in DB to match against yet."
            )
            continue

        acc_rate = Decimal(str(acc.funding_rate))
        plan = _find_best_refill_option(
            balance=bal,
            funding_rate=acc_rate,
            listing_candidates=listing_candidates,
            fee_pct=fee_pct,
            min_profit=min_profit,
        )
        if plan is None:
            lines.append(
                f"• #{acc.id} ({masked}) | Balance: ${bal:.2f}\n"
                f"  ⚠️ No profitable listing match found with standard gift cards; consider /retire_acc {acc.id}"
            )
            continue

        zero_out_ok, card_usd, remainder, net_profit, xbox_cost, game = plan
        new_bal = (bal + Decimal(str(card_usd))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        tag = "✅ Auto-retire (< $1.00)" if zero_out_ok else "ℹ️ Partial drain"
        lines.append(
            f"• #{acc.id} ({masked}) | Balance: ${bal:.2f}\n"
            f"  💳 Top-up +${card_usd} gift card → ${new_bal:.2f}\n"
            f"  🎮 Fulfill: {game.title} (${xbox_cost:.2f}) | Est. Net Profit: ${net_profit:.2f}\n"
            f"  🧾 Remaining after 1 sale: ${remainder:.2f} [{tag}]"
        )

    await send_long_message(message, "\n".join(lines))


async def cmd_retire_acc(
    message: Message,
    command: CommandObject,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/retire_acc <account_id> — Manually retire/disable an MS account."""
    raw_args = (command.args or "").strip()
    if raw_args.startswith("#"):
        raw_args = raw_args[1:].strip()
    acc_id: Optional[int] = None
    if "=" in raw_args:
        kv = _parse_kv_args(raw_args)
        val = kv.get("account_id") or kv.get("id")
        if val is not None and val.lstrip("#").isdigit():
            acc_id = int(val.lstrip("#"))
    elif raw_args.isdigit():
        acc_id = int(raw_args)

    if acc_id is None or acc_id <= 0:
        await message.answer(
            "❌ Usage | الاستخدام:\n"
            "• /retire_acc <account_id>\n"
            "• /retire_acc account_id=3"
        )
        return

    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        account = await session.scalar(
            select(MSAccount).where(MSAccount.id == acc_id).with_for_update()
        )
        if account is None:
            await message.answer(
                f"❌ MSAccount #{acc_id} not found | الحساب #{acc_id} غير موجود."
            )
            return

        bal = Decimal(str(account.balance_usd)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        note = "retired_zeroed" if bal < _RETIRE_THRESHOLD_USD else "retired_manual"
        account.status = MSAccountStatus.disabled.value
        account.notes = note
        masked = mask_email(account.email)

    await message.answer(
        f"♻️ MS Account retired | تم إيقاف وتقاعد الحساب\n"
        f"• Account: #{acc_id} ({masked})\n"
        f"• Remaining Balance: ${bal:.2f}\n"
        f"• Status: disabled ({note})"
    )


async def cmd_panic_stop(
    message: Message,
    command: CommandObject,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """
    /panic_stop [reason]:
      1. Set SystemSetting('PANIC_STOP', 'true') immediately.
      2. Pause all active DigisellerListing rows via digiseller_client.set_product_active(pid, False).
      3. Mark paused rows is_active=False in DB and report count.
    """
    reason = (command.args or "").strip() or None
    sf = _resolve_session_factory(session_factory)

    # Step 1: persist PANIC_STOP=true immediately before remote API calls
    async with sf() as session:
        await upsert_system_setting(session, "PANIC_STOP", "true")
        if reason is not None:
            await upsert_system_setting(session, "PANIC_STOP_REASON", reason)

        active_rows = (
            await session.execute(
                select(DigisellerListing.id, DigisellerListing.digiseller_product_id)
                .where(DigisellerListing.is_active.is_(True))
                .order_by(DigisellerListing.id.asc())
            )
        ).all()

    logger.warning(
        "PANIC_STOP triggered by admin (reason={!r}), active_listings={}",
        reason,
        len(active_rows),
    )

    paused_listing_ids: list[int] = []
    failed_listings: list[tuple[int, str]] = []

    total_active = len(active_rows)
    async with _resolve_digiseller_client(digiseller_client, sf) as client:
        for idx, (listing_id, product_id) in enumerate(active_rows):
            await pace_bulk_status_call(idx, total_active)
            try:
                await client.set_product_active(product_id, False)
            except Exception as exc:
                logger.error(
                    "PANIC_STOP failed to pause Digiseller product_id={}: {}",
                    product_id,
                    exc,
                )
                failed_listings.append((product_id, str(exc)))
            else:
                paused_listing_ids.append(listing_id)

    if paused_listing_ids:
        async with sf() as session:
            listings = (
                await session.scalars(
                    select(DigisellerListing)
                    .where(DigisellerListing.id.in_(paused_listing_ids))
                    .with_for_update()
                )
            ).all()
            for listing in listings:
                listing.is_active = False

    lines = [
        "⛔ PANIC STOP activated. All operations halted.",
        "تم تفعيل الإيقاف الطارئ وإيقاف جميع العمليات.",
    ]
    if reason:
        lines.append(f"• Reason | السبب: {reason}")
    lines.append(
        f"• Listings paused | العروض المتوقفة: {len(paused_listing_ids)}/{len(active_rows)}"
    )
    if settings.DRY_RUN:
        lines.append("• Mode: DRY_RUN=True (API pause simulated; DB updated)")
    if failed_listings:
        failed_ids = ", ".join(str(pid) for pid, _ in failed_listings)
        lines.append(
            f"⚠️ Failed to pause {len(failed_listings)} listing(s) ({failed_ids}); "
            "they remain is_active=True for retry."
        )

    await message.answer("\n".join(lines))


async def cmd_resume(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/resume: clear PANIC_STOP without blindly re-enabling old listings."""
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        await upsert_system_setting(session, "PANIC_STOP", "false")

    logger.info("PANIC_STOP cleared via /resume by admin")
    await message.answer(
        "✅ PANIC STOP cleared (PANIC_STOP=false) | تم رفع الإيقاف الطارئ\n\n"
        "• Previously paused listings remain disabled (is_active=False) and were NOT "
        "blindly re-enabled.\n"
        "• العروض المتوقفة سابقاً ما زالت معطلة حفاظاً على الأسعار.\n"
        f"• Current DRY_RUN={settings.DRY_RUN}\n\n"
        "👉 Please run /scan to re-evaluate current prices and sales before re-listing.\n"
        "👉 يُرجى تشغيل /scan لمراجعة الأسعار قبل إعادة تفعيل أي عرض."
    )


def _is_vercel_env() -> bool:
    val = (os.getenv("VERCEL") or "").strip().lower()
    return val not in ("", "0", "false", "no")


async def cmd_scan(
    message: Message,
    command: Optional[CommandObject] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    scanner_service: Optional[ScannerService] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """/scan [refresh]: trigger one bounded ScannerService cycle guarded by SCAN_LOCK_UNTIL and send Deal Cards."""
    if _is_vercel_env():
        await message.answer(
            "💻 الفحص الشامل مفعّل على الحاسوب لتفادي مهلة السيرفر. شغّل الأمر التالي على جهازك لسحب العروض فوراً:\npython scripts/run_winner_finder.py --max-candidates 40"
        )
        return

    args_text = _extract_command_args(message, command)
    force_refresh = "refresh" in args_text.lower().split()
    sf = _resolve_session_factory(session_factory)
    bot_obj = bot or message.bot
    target_chat_id = (
        int(message.chat.id)
        if getattr(message, "chat", None) is not None and isinstance(message.chat.id, int)
        else settings.TELEGRAM_ADMIN_ID
    )

    async with sf() as session:
        if await is_panic_stopped(session):
            await message.answer(
                "⛔ PANIC_STOP is active — /scan aborted. Run /resume first.\n"
                "الإيقاف الطارئ مفعل — تم إيقاف الفحص."
            )
            return

    if not await acquire_scan_lease(sf):
        await message.answer(SCAN_LOCK_BUSY_MESSAGE)
        return

    token = _scan_lease_held.set(True)
    try:
        await message.answer("🔍 جاري فحص أسرع 3 عروض جديدة في السوق (5–10 ثوانٍ)...")
        progress = ScanProgress()
        scan_started_at = time.monotonic()
        active_scanner: Any = None

        async def _execute_scan() -> tuple[Any, list[Any], dict[str, XboxGame]]:
            nonlocal active_scanner
            async with sf() as session:
                if await is_panic_stopped(session):
                    return None, [], {}
                async with resolve_scanner_service(scanner_service) as scanner:
                    active_scanner = scanner
                    call_kwargs: dict[str, Any] = {}
                    if force_refresh:
                        call_kwargs["force_refresh_catalog"] = True
                    try:
                        params = inspect.signature(scanner.run_scan_cycle).parameters
                        accepts_kw = any(
                            p.kind == inspect.Parameter.VAR_KEYWORD
                            for p in params.values()
                        )
                        if accepts_kw or "progress" in params:
                            call_kwargs["progress"] = progress
                    except (TypeError, ValueError):
                        pass
                    res = await scanner.run_scan_cycle(session, **call_kwargs)
                if res.panic_stopped or res.busy:
                    return res, [], {}
                pending = [
                    opp
                    for opp in res.opportunities
                    if opp.status == OpportunityStatus.pending_approval.value
                ]
                games_map: dict[str, XboxGame] = {}
                if pending:
                    pids = list({opp.xbox_product_id for opp in pending})
                    rows = (
                        await session.scalars(
                            select(XboxGame).where(XboxGame.product_id.in_(pids))
                        )
                    ).all()
                    games_map = {row.product_id: row for row in rows}
                return res, pending, games_map

        try:
            scan_result, pending_opps, games_by_pid = await asyncio.wait_for(
                _execute_scan(),
                timeout=DEFAULT_SCAN_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError as exc:
            exc_prog = getattr(exc, "progress", None)
            scanner_prog = getattr(active_scanner, "last_progress", None)
            timeout_prog = (
                exc_prog
                if isinstance(exc_prog, ScanProgress)
                else (scanner_prog if isinstance(scanner_prog, ScanProgress) else progress)
            )
            detail = timeout_prog.format_timeout_detail()
            logger.warning(
                "Manual /scan timed out after {}s ({})",
                DEFAULT_SCAN_TIMEOUT_SECONDS,
                detail,
            )
            await message.answer(
                f"⏱️ انتهت مهلة فحص السوق ({int(DEFAULT_SCAN_TIMEOUT_SECONDS)} ثانية) عند الخطوة `{timeout_prog.current_step}` "
                f"({timeout_prog.current_step_elapsed_seconds:.2f}s، الإجمالي {timeout_prog.total_elapsed_seconds:.2f}s) — "
                f"تم حفظ التقدم المكتمل وتحرير القفل بأمان.\n"
                f"⏱️ Market scan timed out after {int(DEFAULT_SCAN_TIMEOUT_SECONDS)}s at {detail}; lock released safely."
            )
            return
        except Exception as exc:
            logger.exception("Manual /scan failed: {}", exc)
            await message.answer(f"❌ Market scan failed | فشل فحص السوق: {exc}")
            return

        if scan_result is None or scan_result.panic_stopped:
            await message.answer(
                "⛔ PANIC_STOP is active — /scan aborted. Run /resume first."
            )
            return
        if scan_result.busy:
            await message.answer(SCAN_LOCK_BUSY_MESSAGE)
            return

        paused_pids: list[int] = []
        if scan_result.listings_to_pause:
            paused_pids, _ = await pause_listings_from_alerts(
                session_factory=sf,
                digiseller_client=digiseller_client,
                bot=bot_obj,
                alerts=scan_result.listings_to_pause,
                admin_id=target_chat_id,
            )

        sent_cards = 0
        if bot_obj is not None:
            top_comps_map = getattr(scan_result, "top_competitors_by_pid", None) or {}
            for opp in pending_opps:
                game = games_by_pid.get(opp.xbox_product_id)
                if game is None:
                    continue
                await send_deal_card(
                    bot_obj,
                    opp,
                    game,
                    chat_id=target_chat_id,
                    top_competitors=top_comps_map.get(opp.xbox_product_id),
                )
                sent_cards += 1

        raw_elapsed = getattr(scan_result, "elapsed_seconds", None)
        elapsed_s = (
            float(raw_elapsed)
            if isinstance(raw_elapsed, (int, float)) and float(raw_elapsed) > 0.0
            else round(max(0.0, time.monotonic() - scan_started_at), 2)
        )
        lines = [
            "🔍 Market Scan Complete | اكتمل فحص السوق\n",
            f"• Games scanned: {scan_result.games_scanned} (upserted: {scan_result.games_upserted})",
        ]
        evaluated = getattr(scan_result, "games_evaluated", None)
        if isinstance(evaluated, int) and evaluated > 0:
            lines.append(f"• Plati deals checked: {evaluated}")
        lines.extend(
            [
                f"• Deal cards sent (pending_approval): {sent_cards}",
                f"• Elapsed: {elapsed_s:.2f}s",
            ]
        )
        if paused_pids:
            lines.append(f"• Listings paused (expiry/margin guard): {len(paused_pids)}")
        if sent_cards == 0:
            lines.append("• No new profitable opportunities staged.")

        await message.answer("\n".join(lines))
    finally:
        _scan_lease_held.reset(token)
        try:
            await release_scan_lease(sf)
        except Exception as exc:
            logger.warning("Failed releasing SCAN_LOCK_UNTIL after /scan: {}", exc)


def _resolve_check_funding_rate(
    accounts: list[MSAccount],
    xbox_cost: Decimal,
    default_rate: Decimal,
) -> Decimal:
    """
    Resolve effective funding rate for ``/check`` from active DB accounts.

    Uses ``compute_effective_funding_rate`` for eligible accounts covering
    ``xbox_cost`` first; if none cover the full amount yet, uses the max active
    account rate from DB before falling back to ``default_rate``.
    """
    if not accounts:
        return default_rate
    rate = compute_effective_funding_rate(accounts, xbox_cost, default_rate=Decimal("0"))
    if rate > Decimal("0"):
        return rate
    return max(Decimal(str(acc.funding_rate)) for acc in accounts)


def _format_top_competitors_ladder(top_competitors: list[CompetitorListing]) -> str:
    """Format top-3 Plati Xbox key competitors identically to Deal Cards."""
    if not top_competitors:
        return "None found (no valid 25-digit Xbox key listings)"
    return format_competitor_ladder(top_competitors)


def _format_check_breakdown(
    *,
    xbox_match: Any,
    xbox_cost: Decimal,
    eff_rate: Decimal,
    net_cost_usd: Decimal,
    min_safe_sell: Decimal,
    min_profit: Decimal,
    top_competitors: list[CompetitorListing],
    deal: Any = None,
    existing_listing: Optional[DigisellerListing] = None,
) -> str:
    """Render an exact price breakdown for ``/check`` when no new Deal Card is staged."""
    now_utc = datetime.now(tz=timezone.utc)
    edition = getattr(xbox_match, "edition", None) or "Standard"
    list_price = Decimal(str(xbox_match.us_list_price_usd)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    price_line = f"${xbox_cost:.2f}"
    if bool(getattr(xbox_match, "is_on_sale", False)) and list_price > xbox_cost:
        price_line = f"${xbox_cost:.2f} (List: ${list_price:.2f})"

    sale_countdown = _format_sale_countdown(getattr(xbox_match, "sale_end_at", None), now_utc)
    fee_label = _format_fee_pct_label(settings.total_fee_decimal)
    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""

    lines = [
        f"🔎 Quick Deal Check{mode_tag} | فحص فوري للعبة",
        f"🎮 {xbox_match.title} | Edition: {edition}",
        f"🆔 Xbox Store ID: {xbox_match.product_id}\n",
        f"💵 Xbox US Price: {price_line}",
        f"⏰ Sale End UTC: {sale_countdown}",
        f"💳 Effective Funding Rate: {format_rate(float(eff_rate))} | Your Net Cost: ${net_cost_usd:.2f}",
        f"🛡️ Min Sell Price (for ${min_profit:.2f} profit): ${min_safe_sell:.2f}",
        f"🏷 Top Plati Competitors: {_format_top_competitors_ladder(top_competitors)}",
    ]

    if top_competitors and deal is not None:
        lines.append(f"💰 Suggested Undercut Price: ${deal.suggested_sell_price_usd:.2f}")
        lines.append(
            f"📈 Expected Net Profit: ${deal.expected_net_profit_usd:.2f} "
            f"(after {fee_label}% WMT/Digiseller fees)"
        )
        if existing_listing is not None:
            lines.append(
                f"ℹ️ Already tracked on Plati: #{existing_listing.digiseller_product_id} "
                f"(active={existing_listing.is_active}, price=${existing_listing.current_price_usd:.2f})."
            )
        else:
            lines.append(
                f"❌ Not Profitable: Net profit ${deal.expected_net_profit_usd:.2f} < "
                f"minimum ${min_profit:.2f} (not staged)."
            )
    else:
        lines.append("ℹ️ No active valid Plati Xbox key competitors found.")

    link_lines = [f"• Xbox US Store: {build_xbox_store_url(xbox_match.product_id)}"]
    if top_competitors:
        link_lines.append(
            f"• Lowest Plati Competitor: {build_plati_item_url(top_competitors[0].product_id)}"
        )
    link_lines.append(f"• Plati Search: {build_plati_search_url(xbox_match.title)}")
    lines.append("\n🔗 Inspection Links | روابط الفحص اليدوي:\n" + "\n".join(link_lines))
    return "\n".join(lines)


async def cmd_check(
    message: Message,
    command: Optional[CommandObject] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """
    /check <game title>: instant on-demand 1-game check (fast on Vercel ~3s).

    Searches Xbox US Store via ``search_xbox_product_by_title``, fetches top 3 Plati
    Xbox key competitors, computes net cost & profit using active DB accounts' rate,
    and sends either a full Deal Card (staging ``pending_approval`` if profitable)
    or the exact price breakdown if not profitable / no competitors found.
    """
    query_title = _extract_command_args(message, command)
    if not query_title:
        await message.answer(
            "ℹ️ Usage: /check <game title>\n"
            "Example: /check Red Dead Redemption 2: Ultimate Edition\n"
            "أرسل اسم اللعبة بعد الأمر، مثال: /check The Witcher 3"
        )
        return

    sf = _resolve_session_factory(session_factory)
    bot_obj = bot or getattr(message, "bot", None)
    target_chat_id = (
        int(message.chat.id)
        if getattr(message, "chat", None) is not None and isinstance(message.chat.id, int)
        else settings.TELEGRAM_ADMIN_ID
    )

    owns_http = http_client is None and (xbox_catalog is None or plati_analyzer is None)
    active_http = (
        httpx.AsyncClient(
            timeout=15.0,
            follow_redirects=True,
            headers={"Accept": "application/json", "User-Agent": "PlatiCheckCommand/1.0"},
        )
        if owns_http
        else http_client
    )

    try:
        try:
            if xbox_catalog is not None:
                xbox_match = await xbox_catalog.search_xbox_product_by_title(query_title)
            else:
                xbox_match = await search_xbox_product_by_title(
                    query_title, httpx_client=active_http
                )
        except Exception as exc:
            logger.exception("/check Xbox Store lookup failed for {!r}: {}", query_title, exc)
            await message.answer(
                f"❌ Failed searching Xbox US Store for {query_title!r}: {exc}"
            )
            return

        if xbox_match is None:
            await message.answer(
                f"❌ No matching giftable Xbox US game found for: {query_title}\n"
                "لم يتم العثور على لعبة Xbox US قابلة للإهداء بهذا الاسم."
            )
            return

        try:
            analyzer = (
                plati_analyzer
                if plati_analyzer is not None
                else PlatiAnalyzer(active_http, top_n=3)  # type: ignore[arg-type]
            )
            competitors = await analyzer.find_key_competitors(
                xbox_match.title,
                edition=xbox_match.edition,
                limit=3,
            )
            get_meta = getattr(analyzer, "get_last_discovery_meta", None)
            discovery_meta = (
                get_meta(xbox_match.title, xbox_match.edition)
                if callable(get_meta)
                else None
            )
        except Exception as exc:
            logger.exception("/check Plati lookup failed for {!r}: {}", xbox_match.title, exc)
            await message.answer(
                f"❌ Failed checking Plati.market for {xbox_match.title}: {exc}"
            )
            return
    finally:
        if owns_http and active_http is not None:
            await active_http.aclose()

    top3 = list(competitors[:3])
    raw_cost = (
        xbox_match.us_sale_price_usd
        if xbox_match.is_on_sale and xbox_match.us_sale_price_usd is not None
        else xbox_match.us_list_price_usd
    )
    xbox_cost = Decimal(str(raw_cost)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    min_profit = settings.min_net_profit_decimal
    total_fee = settings.total_fee_decimal

    staged_opp: Optional[MarketOpportunity] = None
    db_game: Optional[XboxGame] = None
    existing_listing: Optional[DigisellerListing] = None
    deal = None

    async with sf() as session:
        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = list(
            (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()
        )
        eff_rate = _resolve_check_funding_rate(accounts, xbox_cost, default_rate)
        net_cost_usd = (xbox_cost * eff_rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        min_safe_sell = calculate_min_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            min_profit_usd=min_profit,
            total_fee_pct=total_fee,
        )
        existing_listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == xbox_match.product_id
            )
        )

        if isinstance(discovery_meta, dict) or top3:
            await save_plati_comp_cache(
                session,
                xbox_match.product_id,
                discovery_meta if isinstance(discovery_meta, dict) else None,
                competitors=top3,
                game_title=xbox_match.title,
                edition=xbox_match.edition,
            )

        if top3:
            lowest = top3[0]
            total_sales = sum(max(0, c.sales_count) for c in top3)
            deal = score_deal(
                game=xbox_match,
                competitor_price_usd=lowest.price_usd,
                competitor_product_id=str(lowest.product_id),
                competitor_sales_count=total_sales,
                funding_rate=eff_rate,
                min_profit_usd=min_profit,
                total_fee_pct=total_fee,
            )
            if deal.is_viable and existing_listing is None:
                await upsert_xbox_games(session, [xbox_match])
                pending_opp = await session.scalar(
                    select(MarketOpportunity).where(
                        MarketOpportunity.xbox_product_id == xbox_match.product_id,
                        MarketOpportunity.status == OpportunityStatus.pending_approval.value,
                    )
                )
                if pending_opp is None:
                    staged_opp = MarketOpportunity(
                        xbox_product_id=xbox_match.product_id,
                        lowest_plati_key_price_usd=float(lowest.price_usd),
                        competitor_product_id=str(lowest.product_id),
                        competitor_sales_count=total_sales,
                        suggested_sell_price_usd=float(deal.suggested_sell_price_usd),
                        expected_net_profit_usd=float(deal.expected_net_profit_usd),
                        effective_funding_rate=float(eff_rate),
                        status=OpportunityStatus.pending_approval.value,
                    )
                    session.add(staged_opp)
                else:
                    pending_opp.lowest_plati_key_price_usd = float(lowest.price_usd)
                    pending_opp.competitor_product_id = str(lowest.product_id)
                    pending_opp.competitor_sales_count = total_sales
                    pending_opp.suggested_sell_price_usd = float(deal.suggested_sell_price_usd)
                    pending_opp.expected_net_profit_usd = float(deal.expected_net_profit_usd)
                    pending_opp.effective_funding_rate = float(eff_rate)
                    staged_opp = pending_opp
                await session.flush()
                db_game = await session.get(XboxGame, xbox_match.product_id)

    if staged_opp is not None:
        card_game = db_game or xbox_match
        if bot_obj is not None:
            await send_deal_card(
                bot_obj,
                staged_opp,
                card_game,
                chat_id=target_chat_id,
                top_competitors=top3,
            )
        else:
            await message.answer(
                format_deal_card(staged_opp, card_game, top_competitors=top3),
                reply_markup=build_deal_card_keyboard(int(staged_opp.id)),
            )
        return

    breakdown = _format_check_breakdown(
        xbox_match=xbox_match,
        xbox_cost=xbox_cost,
        eff_rate=eff_rate,
        net_cost_usd=net_cost_usd,
        min_safe_sell=min_safe_sell,
        min_profit=min_profit,
        top_competitors=top3,
        deal=deal,
        existing_listing=existing_listing,
    )
    await message.answer(breakdown)


async def cmd_listings(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/listings: show active & paused Digiseller listings with current price, hard floor, net profit & status."""
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = (
            await session.scalars(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).all()
        active_rows = (
            await session.execute(
                select(DigisellerListing, XboxGame, InventoryLot)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .outerjoin(
                    InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
                )
                .where(DigisellerListing.is_active.is_(True))
                .order_by(DigisellerListing.id.asc())
            )
        ).all()
        inactive_rows = (
            await session.execute(
                select(DigisellerListing, XboxGame)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .where(DigisellerListing.is_active.is_(False))
                .order_by(DigisellerListing.id.asc())
            )
        ).all()
        inactive_count = len(inactive_rows)
        custom_floors: dict[int, Decimal] = {}
        paused_repricer_pids: set[int] = set()
        pause_reasons_by_pid: dict[int, str] = {}

        floor_keys = [
            listing_floor_key(listing.digiseller_product_id)
            for listing, _, _ in active_rows
        ]
        pause_keys = [
            reprice_paused_key(listing.digiseller_product_id)
            for listing, _, _ in active_rows
        ]
        reason_keys = [
            listing_pause_reason_key(listing.digiseller_product_id)
            for listing, _ in inactive_rows
        ]
        all_setting_keys = [*floor_keys, *pause_keys, *reason_keys]
        if all_setting_keys:
            setting_rows = (
                await session.scalars(
                    select(SystemSetting).where(SystemSetting.key.in_(all_setting_keys))
                )
            ).all()
            for row in setting_rows:
                if row.key.startswith(LISTING_FLOOR_PREFIX):
                    raw_pid = row.key[len(LISTING_FLOOR_PREFIX) :]
                    if raw_pid.isdigit():
                        parsed_floor = parse_listing_floor(row.value)
                        if parsed_floor is not None:
                            custom_floors[int(raw_pid)] = parsed_floor
                elif row.key.startswith(REPRICE_PAUSED_PREFIX):
                    raw_pid = row.key[len(REPRICE_PAUSED_PREFIX) :]
                    if raw_pid.isdigit() and is_reprice_paused_value(row.value):
                        paused_repricer_pids.add(int(raw_pid))
                elif row.key.startswith("LISTING_PAUSE_REASON:"):
                    raw_pid = row.key[len("LISTING_PAUSE_REASON:") :]
                    if raw_pid.isdigit():
                        parsed_meta = parse_listing_pause_reason(row.value)
                        if parsed_meta and parsed_meta.get("reason"):
                            pause_reasons_by_pid[int(raw_pid)] = str(parsed_meta["reason"])

    if not active_rows and not inactive_rows:
        await message.answer(
            "📭 No active Digiseller listings found (paused/inactive: 0).\n"
            "لا توجد عروض نشطة حالياً."
        )
        return

    min_profit = settings.min_net_profit_decimal
    total_fee = settings.total_fee_decimal
    lines: list[str] = []
    if active_rows:
        lines.append(
            f"🛒 Active Plati Listings ({len(active_rows)}, paused: {inactive_count}) | العروض النشطة:\n"
        )
    else:
        lines.append(
            f"📭 No active Digiseller listings found (paused/inactive: {inactive_count}).\n"
        )

    for listing, game, lot in active_rows:
        xbox_cost, eff_rate, is_stocked = resolve_listing_cost_and_rate(
            listing,
            game,
            accounts,
            inventory_lot=lot,
            default_rate=default_rate,
        )
        curr_price = Decimal(str(listing.current_price_usd)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        auto_floor = calculate_min_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            min_profit_usd=min_profit,
            total_fee_pct=total_fee,
        )
        breakeven_floor = calculate_breakeven_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            total_fee_pct=total_fee,
        )
        custom_floor = custom_floors.get(listing.digiseller_product_id)
        net_profit = calculate_net_profit(
            sell_price_usd=curr_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            total_fee_pct=total_fee,
        )
        if custom_floor is not None:
            effective_floor = max(custom_floor, breakeven_floor)
            if custom_floor < breakeven_floor:
                floor_display = (
                    f"${effective_floor:.2f} (Breakeven Guard over ${custom_floor:.2f}; "
                    f"Auto: ${auto_floor:.2f})"
                )
            else:
                floor_display = f"${custom_floor:.2f} (Custom; Auto: ${auto_floor:.2f})"
            if curr_price < effective_floor:
                status_label = f"🛑 BELOW CUSTOM FLOOR (<${effective_floor:.2f})"
            elif net_profit < min_profit:
                status_label = f"🟢 OK (Custom Floor; profit ${net_profit:.2f})"
            else:
                status_label = "🟢 OK (Custom Floor)"
        else:
            floor_display = f"${auto_floor:.2f}"
            status_label = (
                "🟢 OK"
                if net_profit >= min_profit
                else f"🛑 BELOW FLOOR (<${min_profit:.2f})"
            )

        if is_stocked:
            qty_label = str(lot.quantity_remaining) if lot is not None else "?"
            mode_badge = f"[STOCKED {qty_label}@{xbox_cost:.2f}]"
        else:
            mode_badge = "[ON-DEMAND]"
        if listing.digiseller_product_id in paused_repricer_pids:
            mode_badge = f"{mode_badge} [REPRICER PAUSED]"

        pinned_cnt = len(parse_competitor_id_list(listing.pinned_competitor_ids))
        excl_cnt = len(parse_competitor_id_list(listing.excluded_competitor_ids))
        lines.append(
            f"• #{listing.digiseller_product_id} | {game.title} ({game.product_id}) {mode_badge}\n"
            f"  Price: ${curr_price:.2f} | Floor: {floor_display} | "
            f"Net Profit: ${net_profit:.2f} | Pinned: {pinned_cnt} | Excl: {excl_cnt} | {status_label}\n"
            f"  🔗 https://plati.market/itm/{listing.digiseller_product_id}"
        )

    paused_markup: Optional[InlineKeyboardMarkup] = None
    if inactive_rows:
        lines.append(f"\n⏸️ Paused Listings ({len(inactive_rows)}) | العروض المتوقفة:")
        kb_rows: list[list[InlineKeyboardButton]] = []
        single_paused = len(inactive_rows) == 1
        for listing, game in inactive_rows:
            digi_pid = int(listing.digiseller_product_id)
            reason_str = pause_reasons_by_pid.get(digi_pid, "manual / unknown")
            lines.append(
                f"• #{digi_pid} | {game.title} ({game.product_id}) — Reason: {reason_str}"
            )
            btn_text = (
                "▶️ إعادة تفعيل" if single_paused else f"▶️ إعادة تفعيل (#{digi_pid})"
            )
            kb_rows.append(
                [
                    InlineKeyboardButton(
                        text=btn_text,
                        callback_data=f"unpause_listing:{digi_pid}",
                    )
                ]
            )
        paused_markup = InlineKeyboardMarkup(inline_keyboard=kb_rows)

    await send_long_message(message, "\n".join(lines), reply_markup=paused_markup)


def _parse_set_floor_args(raw_args: str) -> tuple[int, Optional[Decimal]]:
    """Parse ``/set_floor <digiseller_product_id> <min_sell_price_usd|auto>`` arguments."""
    if not raw_args or not raw_args.strip():
        raise ValueError("Missing arguments.")

    try:
        tokens = shlex.split(raw_args.strip())
    except ValueError:
        tokens = raw_args.strip().split()

    pid_raw: Optional[str] = None
    val_raw: Optional[str] = None
    if any("=" in tok for tok in tokens):
        for tok in tokens:
            if "=" not in tok:
                raise ValueError(f"Unexpected token {tok!r}.")
            k, v = tok.split("=", 1)
            k_low = k.strip().lower()
            if k_low in ("digiseller_product_id", "product_id", "id", "pid"):
                pid_raw = v.strip()
            elif k_low in ("min_sell_price_usd", "floor", "price", "value"):
                val_raw = v.strip()
            else:
                raise ValueError(f"Unknown parameter {k!r}.")
    else:
        if len(tokens) != 2:
            raise ValueError("Expected exactly 2 arguments: <digiseller_product_id> <min_sell_price_usd|auto>.")
        pid_raw, val_raw = tokens[0].strip(), tokens[1].strip()

    if not pid_raw or val_raw is None or not val_raw:
        raise ValueError("Missing product ID or floor value.")

    cleaned_pid = pid_raw.lstrip("#")
    if not cleaned_pid.isdigit() or int(cleaned_pid) <= 0:
        raise ValueError(f"Invalid Digiseller product ID: {pid_raw!r}")
    digi_pid = int(cleaned_pid)

    if val_raw.lower() == "auto":
        return digi_pid, None

    cleaned_price = val_raw.lstrip("$").replace(",", ".").strip()
    try:
        dec = Decimal(cleaned_price)
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid floor price {val_raw!r}. Pass a USD price (e.g. 83.50) or 'auto'.") from exc
    if not dec.is_finite() or dec <= Decimal("0.00"):
        raise ValueError("Custom floor price must be greater than $0.00.")
    return digi_pid, dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


async def cmd_set_floor(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """
    /set_floor <digiseller_product_id> <min_sell_price_usd|auto>:
      Set or clear a per-listing custom hard Stop-Loss Floor in
      ``SystemSetting('LISTING_FLOOR:{pid}')``.
    """
    raw_args = _extract_command_args(message, command)
    try:
        digi_pid, custom_floor = _parse_set_floor_args(raw_args)
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Usage | الاستخدام:\n"
            "• /set_floor <digiseller_product_id> <min_sell_price_usd|auto>\n"
            "• Example: /set_floor 6420751 83.50\n"
            "• Reset to auto: /set_floor 6420751 auto"
        )
        return

    sf = _resolve_session_factory(session_factory)
    key = listing_floor_key(digi_pid)
    async with sf() as session:
        row = (
            await session.execute(
                select(DigisellerListing, XboxGame, InventoryLot)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .outerjoin(
                    InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
                )
                .where(DigisellerListing.digiseller_product_id == digi_pid)
            )
        ).first()
        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = (
            await session.scalars(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).all()

        auto_floor: Optional[Decimal] = None
        breakeven_floor: Optional[Decimal] = None
        expected_profit: Optional[Decimal] = None
        net_cost_usd: Optional[Decimal] = None
        eff_rate_used: Optional[Decimal] = None
        xbox_cost_usd: Optional[Decimal] = None
        game_label = f"#{digi_pid}"
        if row is not None:
            listing, game, lot = row
            game_label = f"#{digi_pid} | {game.title} ({game.product_id})"
            xbox_cost_usd, eff_rate_used, _ = resolve_listing_cost_and_rate(
                listing,
                game,
                accounts,
                inventory_lot=lot,
                default_rate=default_rate,
            )
            net_cost_usd = (xbox_cost_usd * eff_rate_used).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            breakeven_floor = calculate_breakeven_sell_price(
                xbox_us_price_usd=xbox_cost_usd,
                funding_rate=eff_rate_used,
                total_fee_pct=settings.total_fee_decimal,
            )
            auto_floor = calculate_min_sell_price(
                xbox_us_price_usd=xbox_cost_usd,
                funding_rate=eff_rate_used,
                min_profit_usd=settings.min_net_profit_decimal,
                total_fee_pct=settings.total_fee_decimal,
            )
            if custom_floor is not None:
                expected_profit = calculate_net_profit(
                    sell_price_usd=custom_floor,
                    xbox_us_price_usd=xbox_cost_usd,
                    funding_rate=eff_rate_used,
                    total_fee_pct=settings.total_fee_decimal,
                )

        if custom_floor is None:
            existing = await session.get(SystemSetting, key)
            removed = existing is not None
            if existing is not None:
                await session.delete(existing)
                await session.flush()
            if removed or row is not None:
                await record_repricer_audit(
                    session,
                    digi_pid,
                    "clear_floor",
                    {"mode": "auto", "removed": removed},
                )

            lines = [
                "♻️ Custom Floor Cleared (Auto Mode) | تم إلغاء الحد المخصص والعودة للوضع التلقائي",
                f"• Listing: {game_label}",
            ]
            if auto_floor is not None:
                lines.append(
                    f"• Active Stop-Loss Floor: ${auto_floor:.2f} (Auto, min profit ${settings.min_net_profit_decimal:.2f})"
                )
            if not removed:
                lines.append("• Note: No custom floor was previously set; already using Auto floor.")
            if row is None:
                lines.append(
                    f"• ⚠️ Note: Listing #{digi_pid} is not currently tracked in DigisellerListing."
                )
            await message.answer("\n".join(lines))
            return

        if row is None or breakeven_floor is None:
            await message.answer(
                f"❌ Listing #{digi_pid} is not tracked in DigisellerListing.\n"
                "Cannot verify Xbox US cost / mathematical breakeven floor without a linked game.\n"
                "Run /auto_sync or /sync_listings first.\n"
                f"الإعلان #{digi_pid} غير مربوط حالياً — لا يمكن التحقق من سعر التعادل."
            )
            return

        if custom_floor < breakeven_floor:
            rate_str = f"{eff_rate_used:.4f}".rstrip("0").rstrip(".") if eff_rate_used is not None else "?"
            await message.answer(
                f"🛑 Rejected: Custom floor ${custom_floor:.2f} is below mathematical breakeven!\n"
                f"تم الرفض: الحد المطلوب (${custom_floor:.2f}) أقل من سعر التعادل (${breakeven_floor:.2f}).\n\n"
                f"• Listing: {game_label}\n"
                f"• Xbox US Cost: ${xbox_cost_usd:.2f} × Rate {rate_str} = Net Cost ${net_cost_usd:.2f}\n"
                f"• Mathematical Breakeven Floor: ${breakeven_floor:.2f}\n"
                f"• Auto Floor (${settings.min_net_profit_decimal:.2f} min profit): ${auto_floor:.2f}\n"
                f"• Expected Profit at ${custom_floor:.2f}: ${expected_profit:.2f}\n"
                f"👉 Set a floor >= ${breakeven_floor:.2f} or reset with /set_floor {digi_pid} auto."
            )
            return

        await upsert_system_setting(session, key, f"{custom_floor:.2f}")
        await record_repricer_audit(
            session,
            digi_pid,
            "set_floor",
            {
                "custom_floor_usd": f"{custom_floor:.2f}",
                "breakeven_floor_usd": f"{breakeven_floor:.2f}",
            },
        )
        await session.flush()

    lines = [
        "🛡️ Custom Stop-Loss Floor Updated | تم تحديث حد الخسارة المخصص",
        f"• Listing: {game_label}",
        f"• Custom Hard Floor: ${custom_floor:.2f} (SystemSetting['{key}'] = {custom_floor:.2f})",
        f"• Mathematical Breakeven Floor: ${breakeven_floor:.2f}",
    ]
    if auto_floor is not None:
        lines.append(f"• Overridden Auto Floor: ${auto_floor:.2f}")
    if expected_profit is not None:
        lines.append(f"• Expected Net Profit at Floor: ${expected_profit:.2f}")
    lines.append("• Run /reprice or wait for the next cron cycle to apply.")
    await message.answer("\n".join(lines))


def _parse_set_stock_args(
    raw_args: str,
) -> tuple[int, int, Optional[Decimal], bool]:
    """
    Parse ``/set_stock <digiseller_product_id> <qty> <unit_cost_usd> [on_demand]``
    arguments into ``(digiseller_product_id, qty, unit_cost_usd, is_on_demand)``.
    """
    if not raw_args or not raw_args.strip():
        raise ValueError("Missing arguments.")

    try:
        tokens = shlex.split(raw_args.strip())
    except ValueError:
        tokens = raw_args.strip().split()

    if len(tokens) < 2:
        raise ValueError(
            "Expected: <digiseller_product_id> <qty> <unit_cost_usd> [on_demand]"
        )

    cleaned_pid = tokens[0].strip().lstrip("#")
    if not cleaned_pid.isdigit() or int(cleaned_pid) <= 0:
        raise ValueError(f"Invalid Digiseller product ID: {tokens[0]!r}")
    digi_pid = int(cleaned_pid)

    lowered_rest = [tok.strip().lower() for tok in tokens[1:]]
    if any(tok in {"on_demand", "ondemand"} for tok in lowered_rest):
        return digi_pid, 0, None, True

    if len(tokens) not in (2, 3):
        raise ValueError(
            "Expected: <digiseller_product_id> <qty> <unit_cost_usd> [on_demand]"
        )

    raw_qty = tokens[1].strip()
    try:
        qty = int(raw_qty)
    except ValueError as exc:
        raise ValueError(f"Invalid quantity: {raw_qty!r}") from exc
    if qty < 0:
        raise ValueError("Quantity must be >= 0.")

    if qty == 0:
        return digi_pid, 0, None, True

    if len(tokens) < 3:
        raise ValueError("Missing <unit_cost_usd> for stocked quantity > 0.")

    cleaned_cost = tokens[2].strip().lstrip("$").replace(",", ".")
    try:
        unit_cost = Decimal(cleaned_cost)
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(
            f"Invalid unit_cost_usd {tokens[2]!r}. Pass a USD cost (e.g. 27.65)."
        ) from exc
    if not unit_cost.is_finite() or unit_cost < Decimal("0.00"):
        raise ValueError("unit_cost_usd must be >= $0.00.")

    return digi_pid, qty, unit_cost, False


async def cmd_set_stock(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """
    /set_stock <digiseller_product_id> <qty> <unit_cost_usd> [on_demand]:
      Switch a listing to ``stocked`` backed by a new ``InventoryLot`` row
      (or back to ``on_demand`` when ``on_demand`` or ``qty == 0`` is passed).
    """
    raw_args = _extract_command_args(message, command)
    try:
        digi_pid, qty, unit_cost_dec, switch_on_demand = _parse_set_stock_args(raw_args)
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Usage | الاستخدام:\n"
            "• /set_stock <digiseller_product_id> <qty> <unit_cost_usd> [on_demand]\n"
            "• Stocked lot: /set_stock 6420751 5 27.65\n"
            "• Switch back to on-demand: /set_stock 6420751 0  (or /set_stock 6420751 on_demand)"
        )
        return

    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        listing = await session.scalar(
            select(DigisellerListing)
            .where(DigisellerListing.digiseller_product_id == digi_pid)
            .with_for_update()
        )
        if listing is None:
            await message.answer(
                f"❌ Listing #{digi_pid} is not tracked in DigisellerListing.\n"
                "Run /auto_sync or /sync_listings first.\n"
                f"الإعلان #{digi_pid} غير مربوط حالياً."
            )
            return

        game = await session.get(XboxGame, listing.xbox_product_id)
        game_title = game.title if game is not None else listing.xbox_product_id
        game_label = f"#{digi_pid} | {game_title} ({listing.xbox_product_id})"

        if switch_on_demand:
            listing.fulfillment_mode = "on_demand"
            listing.cost_basis_usd = None
            listing.inventory_lot_id = None
            await record_repricer_audit(
                session,
                digi_pid,
                "set_stock",
                {"mode": "on_demand"},
            )
            await session.flush()

            extra_line = ""
            if game is not None:
                default_rate = Decimal(str(await get_default_funding_rate(session)))
                accounts = (
                    await session.scalars(
                        select(MSAccount).where(
                            MSAccount.status == MSAccountStatus.active.value
                        )
                    )
                ).all()
                xbox_cost, eff_rate, _ = resolve_listing_cost_and_rate(
                    listing,
                    game,
                    accounts,
                    default_rate=default_rate,
                )
                auto_floor = calculate_min_sell_price(
                    xbox_us_price_usd=xbox_cost,
                    funding_rate=eff_rate,
                    min_profit_usd=settings.min_net_profit_decimal,
                    total_fee_pct=settings.total_fee_decimal,
                )
                extra_line = (
                    f"\n• Live Xbox US Cost: ${xbox_cost:.2f} × rate {format_rate(float(eff_rate))} "
                    f"| Auto Floor: ${auto_floor:.2f}"
                )

            await message.answer(
                "♻️ Listing switched to [ON-DEMAND] | تم تحويل الإعلان إلى الشراء عند الطلب\n"
                f"• Listing: {game_label}\n"
                "• Mode: on_demand (cost_basis_usd=None, inventory_lot_id=None)"
                f"{extra_line}"
            )
            return

        assert unit_cost_dec is not None
        lot = InventoryLot(
            xbox_product_id=listing.xbox_product_id,
            digiseller_product_id=listing.digiseller_product_id,
            supplier_channel="manual_stock",
            quantity_total=qty,
            quantity_remaining=qty,
            unit_cost_usd=float(unit_cost_dec),
            purchased_at=datetime.now(tz=timezone.utc),
            notes="Set via Telegram /set_stock",
        )
        session.add(lot)
        await session.flush()

        listing.fulfillment_mode = "stocked"
        listing.cost_basis_usd = float(unit_cost_dec)
        listing.inventory_lot_id = lot.id
        await record_repricer_audit(
            session,
            digi_pid,
            "set_stock",
            {
                "mode": "stocked",
                "qty": qty,
                "unit_cost_usd": f"{unit_cost_dec:.2f}",
                "lot_id": lot.id,
            },
        )
        await session.flush()

        lot_id = lot.id
        curr_price = Decimal(str(listing.current_price_usd)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

    min_profit = settings.min_net_profit_decimal
    total_fee = settings.total_fee_decimal
    breakeven_price = calculate_min_sell_price(
        xbox_us_price_usd=unit_cost_dec,
        funding_rate=Decimal("1.0"),
        min_profit_usd=Decimal("0.00"),
        total_fee_pct=total_fee,
    )
    target_profit_price = calculate_min_sell_price(
        xbox_us_price_usd=unit_cost_dec,
        funding_rate=Decimal("1.0"),
        min_profit_usd=min_profit,
        total_fee_pct=total_fee,
    )
    curr_profit = calculate_net_profit(
        sell_price_usd=curr_price,
        xbox_us_price_usd=unit_cost_dec,
        funding_rate=Decimal("1.0"),
        total_fee_pct=total_fee,
    )

    await message.answer(
        f"📦 Stock Lot Activated [STOCKED {qty}@{unit_cost_dec:.2f}] | تم تفعيل مخزون المفاتيح\n"
        f"• Listing: {game_label}\n"
        f"• Inventory Lot ID: #{lot_id} (qty={qty}, cost_basis=${unit_cost_dec:.2f}/key)\n"
        f"• Breakeven Sell Price ($0.00 profit): ${breakeven_price:.2f}\n"
        f"• Target Sell Price (+${min_profit:.2f} profit): ${target_profit_price:.2f}\n"
        f"• Current Listing Price: ${curr_price:.2f} (Est. Net Profit: ${curr_profit:.2f})\n"
        "• Expiry Guard: Protected from Xbox US sale_expiring_soon / sale_expired pauses."
    )


async def cmd_reprice(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    repricer_service: Optional[RepricerService] = None,
) -> None:
    """/reprice: trigger an immediate competitive repricing cycle and report results."""
    sf = _resolve_session_factory(session_factory)
    repricer = repricer_service or RepricerService()

    try:
        async with sf() as session:
            async with _resolve_digiseller_client(digiseller_client, sf) as client:
                if plati_analyzer is not None:
                    result = await repricer.run_reprice_cycle(
                        session,
                        plati_analyzer,
                        client,
                        bot=None,
                    )
                else:
                    async with httpx.AsyncClient(
                        timeout=30.0, follow_redirects=True
                    ) as http:
                        analyzer = PlatiAnalyzer(http)
                        result = await repricer.run_reprice_cycle(
                            session,
                            analyzer,
                            client,
                            bot=None,
                        )
            if result.outcomes and (
                result.updated_count > 0
                or result.stop_loss_count > 0
                or result.anomaly_count > 0
            ):
                await save_reprice_signatures(session, result)
    except Exception as exc:
        logger.exception("Manual /reprice failed: {}", exc)
        await message.answer(f"❌ Auto-repricer failed | فشل تحديث الأسعار: {exc}")
        return

    summary = format_reprice_summary(result)
    markup = build_reprice_alert_keyboard(result)
    if len(summary) > 3800 and getattr(message, "bot", None) is not None:
        await send_telegram_text(
            message.bot,
            int(message.chat.id),
            summary,
            reply_markup=markup,
        )
        return
    await message.answer(summary, reply_markup=markup)


async def _toggle_listing_repricer(
    message: Message,
    command: Optional[CommandObject],
    *,
    pause: bool,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Shared handler for /reprice_off <pid> and /reprice_on <pid>."""
    cmd_name = "reprice_off" if pause else "reprice_on"
    raw_args = _extract_command_args(message, command)
    tokens = [tok.strip().lstrip("#") for tok in raw_args.split() if tok.strip()]
    if not tokens or any(not tok.isdigit() or int(tok) <= 0 for tok in tokens):
        await message.answer(
            f"❌ Usage: /{cmd_name} <digiseller_pid>\nExample: /{cmd_name} 6420751"
        )
        return

    pids = list(dict.fromkeys(int(tok) for tok in tokens))
    sf = _resolve_session_factory(session_factory)
    details: list[str] = []

    async with sf() as session:
        for pid in pids:
            await upsert_system_setting(
                session, reprice_paused_key(pid), "true" if pause else "false"
            )
            await record_repricer_audit(
                session,
                pid,
                cmd_name,
                {"paused": pause},
            )
            listing = await session.scalar(
                select(DigisellerListing).where(
                    DigisellerListing.digiseller_product_id == pid
                )
            )
            if listing is None:
                details.append(f"• #{pid} (not yet linked in DB; flag saved)")
            else:
                game = await session.get(XboxGame, listing.xbox_product_id)
                title = game.title if game is not None else listing.xbox_product_id
                details.append(
                    f"• #{pid} | {title} (listing active={listing.is_active}, mode={listing.fulfillment_mode})"
                )
        await session.flush()

    joined = "\n".join(details)
    if pause:
        await message.answer(
            f"⏸️ Auto-Repricer PAUSED | تم إيقاف التسعير الآلي\n\n"
            f"{joined}\n\n"
            "✅ Auto-Repricer will skip updating price (external sniper / manual pricing protected).\n"
            "⚡ Order Fulfillment Cards remain ACTIVE for incoming sales."
        )
    else:
        await message.answer(
            f"▶️ Auto-Repricer RESUMED | تم استئناف التسعير الآلي\n\n"
            f"{joined}\n\n"
            "✅ Listing is back under competitive Auto-Repricer control."
        )


async def cmd_reprice_off(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/reprice_off <digiseller_pid>: pause repricing for a listing while keeping sales fulfillment active."""
    await _toggle_listing_repricer(
        message, command, pause=True, session_factory=session_factory
    )


async def cmd_reprice_on(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/reprice_on <digiseller_pid>: resume auto-repricer for a listing."""
    await _toggle_listing_repricer(
        message, command, pause=False, session_factory=session_factory
    )


def _extract_command_args(message: Message, command: Optional[CommandObject]) -> str:
    """Return command argument string from CommandObject or message.text fallback."""
    if command is not None and command.args is not None:
        return command.args.strip()
    text = (getattr(message, "text", None) or "").strip()
    parts = text.split(maxsplit=1)
    return parts[1].strip() if len(parts) > 1 else ""


def _parse_digiseller_product_payload(
    data: dict[str, Any],
    digi_pid: int,
) -> tuple[str, Decimal]:
    """Extract (title, price_usd) from GET /api/products/{id}/data response."""
    if not isinstance(data, dict):
        raise ValueError(f"Invalid Digiseller response for #{digi_pid}")

    retval = data.get("retval")
    if retval is not None and str(retval) != "0":
        desc = data.get("retdesc") or data.get("desc") or data.get("message") or f"retval={retval}"
        raise ValueError(f"Digiseller API error for #{digi_pid}: {desc}")

    product = data.get("product") if isinstance(data.get("product"), dict) else data
    if not isinstance(product, dict) or not product:
        raise ValueError(f"Product #{digi_pid} payload missing")

    title = str(product.get("name") or product.get("title") or "").strip()
    if not title:
        raise ValueError(f"Product #{digi_pid} returned an empty title")

    prices = product.get("prices") if isinstance(product.get("prices"), dict) else {}
    default_prices = prices.get("default") if isinstance(prices.get("default"), dict) else {}
    initial_prices = prices.get("initial") if isinstance(prices.get("initial"), dict) else {}

    raw_price = next(
        (
            val
            for val in (
                default_prices.get("USD"),
                initial_prices.get("USD"),
                prices.get("USD"),
                product.get("price_usd"),
                product.get("price"),
            )
            if val is not None and val != ""
        ),
        None,
    )
    if raw_price is None:
        raise ValueError(f"Product #{digi_pid} has no USD price in response")

    try:
        price_usd = Decimal(str(raw_price).replace(",", ".").strip()).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid USD price for #{digi_pid}: {raw_price!r}") from exc

    if price_usd < Decimal("0.00"):
        raise ValueError(f"Negative price for #{digi_pid}: {price_usd}")

    return title, price_usd


async def _fetch_live_digiseller_product(
    digi_pid: int,
    *,
    sf: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> dict[str, Any]:
    """Fetch GET /api/products/{digi_pid}/data?currency=USD&lang=en-US cleanly."""
    if http_client is not None:
        resp = await http_client.get(
            f"https://api.digiseller.ru/api/products/{digi_pid}/data",
            params={"currency": "USD", "lang": "en-US"},
            headers={"Accept": "application/json"},
        )
        resp.raise_for_status()
        payload = resp.json()
        return payload if isinstance(payload, dict) else {}

    if digiseller_client is not None and callable(
        getattr(digiseller_client, "get_product_data", None)
    ):
        maybe_coro = digiseller_client.get_product_data(digi_pid)
        if inspect.isawaitable(maybe_coro):
            res = await maybe_coro
            return res if isinstance(res, dict) else {}

    async with _resolve_digiseller_client(None, sf) as tmp_client:
        return await tmp_client.get_product_data(digi_pid)


def _extract_seller_good_fields(item: dict[str, Any]) -> tuple[int, str, int, Optional[Decimal]]:
    """Normalize a row returned by POST /api/seller-goods into (pid, title, sales, price_usd)."""
    raw_pid = next(
        (item.get(k) for k in ("id_goods", "id", "product_id") if item.get(k) is not None),
        0,
    )
    try:
        pid = int(float(str(raw_pid).strip()))
    except (ValueError, TypeError):
        pid = 0

    title = str(
        item.get("name_goods")
        or item.get("name")
        or item.get("title")
        or f"Product #{pid}"
    ).strip()

    raw_sales = next(
        (
            item.get(k)
            for k in ("cnt_sell", "cntsell", "sales_count", "sales", "sells")
            if item.get(k) is not None and item.get(k) != ""
        ),
        0,
    )
    try:
        sales_count = int(float(str(raw_sales).strip()))
    except (ValueError, TypeError):
        sales_count = 0

    prices = item.get("prices") if isinstance(item.get("prices"), dict) else {}
    default_prices = prices.get("default") if isinstance(prices.get("default"), dict) else {}
    raw_price = next(
        (
            val
            for val in (
                item.get("price_usd"),
                default_prices.get("USD"),
                prices.get("USD"),
                item.get("price"),
            )
            if val is not None and val != ""
        ),
        None,
    )
    price_usd: Optional[Decimal] = None
    if raw_price is not None:
        try:
            price_usd = Decimal(str(raw_price).replace(",", ".").strip()).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        except (InvalidOperation, ValueError):
            price_usd = None

    return pid, title, sales_count, price_usd


_AUTO_SYNC_IGNORE_PREFIX = "AUTO_SYNC_IGNORED:"


def _is_seller_good_active(item: dict[str, Any]) -> bool:
    """Return True unless Digiseller /api/seller-goods marks the product inactive/unavailable."""
    for flag_key in ("is_available", "in_stock", "enabled", "is_active"):
        if flag_key in item and item[flag_key] in (0, "0", False, "false", "disabled", "inactive"):
            return False
    for state_key in ("status", "state"):
        val = item.get(state_key)
        if isinstance(val, str) and val.strip().lower() in {"disabled", "inactive", "hidden"}:
            return False
    return True


def _callback_context(
    callback: CallbackQuery,
    bot: Any = None,
) -> tuple[Any, Optional[Message], int]:
    """Extract (bot_obj, target_message, target_chat_id) from a CallbackQuery."""
    bot_obj = bot or getattr(callback, "bot", None)
    msg_obj = getattr(callback, "message", None)
    target_msg = msg_obj if isinstance(msg_obj, Message) else None
    target_chat = (
        callback.from_user.id
        if getattr(callback, "from_user", None)
        else settings.TELEGRAM_ADMIN_ID
    )
    return bot_obj, target_msg, target_chat


async def _answer_callback_safe(
    callback: CallbackQuery,
    bot_obj: Any,
    text: str,
    *,
    show_alert: bool = False,
) -> None:
    if getattr(callback, "bot", None) is not None or bot_obj is not None:
        try:
            await callback.answer(text, show_alert=show_alert)
        except Exception:
            pass


async def _clear_message_reply_markup(target_msg: Optional[Message]) -> None:
    if (
        target_msg is not None
        and hasattr(target_msg, "edit_reply_markup")
        and getattr(target_msg, "bot", None) is not None
    ):
        try:
            await target_msg.edit_reply_markup(reply_markup=None)
        except Exception:
            pass


def _resolve_xbox_match_cost(xbox_match: Any) -> tuple[Decimal, str]:
    """Return (xbox_cost_d2, sale_tag) for an XboxGameData / XboxGame snapshot."""
    is_sale = bool(
        getattr(xbox_match, "is_on_sale", False)
        and getattr(xbox_match, "us_sale_price_usd", None) is not None
    )
    raw_cost = (
        xbox_match.us_sale_price_usd
        if is_sale
        else xbox_match.us_list_price_usd
    )
    xbox_cost = Decimal(str(raw_cost)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    list_price = Decimal(str(xbox_match.us_list_price_usd)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    sale_tag = f" (Sale, list ${list_price:.2f})" if is_sale else ""
    return xbox_cost, sale_tag


def _build_autosync_candidate_card(
    *,
    pid: int,
    digi_title: str,
    live_price: Optional[Decimal],
    xbox_match: Any,
    accounts: list[MSAccount],
    default_rate: Decimal,
) -> tuple[str, InlineKeyboardMarkup]:
    """Build interactive review card text + Track/Ignore keyboard for one matched product."""
    xbox_cost, sale_tag = _resolve_xbox_match_cost(xbox_match)
    xbox_price_str = f"{xbox_cost:.2f}"
    live_price_str = f"${live_price:.2f}" if live_price is not None else "N/A"
    eff_rate = compute_effective_funding_rate(
        accounts, xbox_cost, default_rate=default_rate
    )
    floor_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=eff_rate,
        min_profit_usd=settings.min_net_profit_decimal,
        total_fee_pct=settings.total_fee_decimal,
    )
    edition_label = getattr(xbox_match, "edition", None) or "Standard"
    text = (
        f"🆕 Candidate #{pid} | {digi_title}\n"
        f"• Live Plati Price: {live_price_str}\n"
        f"• Matched Xbox Game: {xbox_match.title} ({xbox_match.product_id}, {edition_label})\n"
        f"• Xbox US Price: ${xbox_price_str}{sale_tag} | Stop-Loss Floor: ${floor_price:.2f}\n"
        f"• Plati URL: https://plati.market/itm/{pid}\n"
        f"• Xbox Store URL: https://www.xbox.com/en-US/games/store/-/{xbox_match.product_id}"
    )
    markup = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ إعلاني — تفعيل المراقبة",
                    callback_data=f"autosync_track:{pid}:{xbox_match.product_id}:{xbox_price_str}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🚫 إعلان الشريك — تجاهل نهائياً",
                    callback_data=f"autosync_ignore:{pid}",
                )
            ],
        ]
    )
    return text, markup


def _build_autosync_unmatched_keyboard(
    unmatched_items: list[tuple[int, str, Optional[Decimal], str]],
) -> Optional[InlineKeyboardMarkup]:
    rows: list[list[InlineKeyboardButton]] = []
    single = len(unmatched_items) == 1
    for pid, _title, _price, _reason in unmatched_items[:20]:
        manual_label = (
            "🔗 ربط يدوي بـ Xbox ID"
            if single
            else f"🔗 ربط يدوي #{pid} بـ Xbox ID"
        )
        ignore_label = (
            "🚫 إعلان الشريك — تجاهل نهائياً"
            if single
            else f"🚫 إعلان الشريك #{pid} — تجاهل نهائياً"
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=manual_label,
                    callback_data=f"autosync_manual:{pid}",
                )
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=ignore_label,
                    callback_data=f"autosync_ignore:{pid}",
                )
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"🔍 Review #{pid}",
                    callback_data=f"autosync_review:{pid}",
                )
            ]
        )

    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


def _parse_autosync_card_context(
    text: Optional[str],
    xbox_id: str,
) -> tuple[Optional[str], Optional[str], Optional[Decimal]]:
    """Extract fallback (title, edition, live_price_usd) from a review card message."""
    if not text:
        return None, None, None

    live_price: Optional[Decimal] = None
    price_match = re.search(r"Live Plati Price:\s*\$?([0-9]+(?:\.[0-9]{1,2})?)", text)
    if price_match:
        try:
            live_price = Decimal(price_match.group(1)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        except (InvalidOperation, ValueError):
            live_price = None

    title: Optional[str] = None
    edition: Optional[str] = None
    game_match = re.search(
        rf"Matched Xbox Game:\s*(.+?)\s*\({re.escape(xbox_id)},\s*([^)]+)\)",
        text,
    )
    if game_match:
        title = game_match.group(1).strip() or None
        raw_ed = game_match.group(2).strip()
        edition = raw_ed if raw_ed else None
    else:
        cand_match = re.search(r"Candidate\s*#\d+\s*\|\s*(.+)", text)
        if cand_match:
            title = cand_match.group(1).strip() or None

    return title, edition, live_price


async def _hydrate_xbox_game_for_track(
    xbox_id: str,
    *,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> Any:
    """Best-effort live DisplayCatalog lookup for a tracked Xbox product ID."""
    try:
        if xbox_catalog is not None:
            games = await xbox_catalog.fetch_products_by_ids([xbox_id])
        elif http_client is not None:
            games = await XboxCatalogClient(http_client).fetch_products_by_ids([xbox_id])
        else:
            async with httpx.AsyncClient(
                timeout=8.0, follow_redirects=True
            ) as tmp_http:
                games = await XboxCatalogClient(tmp_http).fetch_products_by_ids([xbox_id])
        return games[0] if games else None
    except Exception as exc:
        if isinstance(exc, AssertionError):
            raise
        logger.debug("autosync_track Xbox metadata lookup fallback for {}: {}", xbox_id, exc)
        return None


async def _resolve_live_price_for_track(
    digi_pid: int,
    *,
    card_live_price: Optional[Decimal],
    sf: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> Decimal:
    """Resolve current Digiseller listing USD price from card text or live API."""
    if card_live_price is not None:
        return card_live_price
    try:
        raw_payload = await _fetch_live_digiseller_product(
            digi_pid,
            sf=sf,
            digiseller_client=digiseller_client,
            http_client=http_client,
        )
        _, live_price = _parse_digiseller_product_payload(raw_payload, digi_pid)
        return live_price
    except Exception as exc:
        if isinstance(exc, AssertionError):
            raise
        logger.debug("autosync_track live price lookup fallback for #{}: {}", digi_pid, exc)
        return Decimal("0.00")


async def _run_single_listing_reprice(
    *,
    digi_pid: int,
    sf: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    repricer_service: Optional[RepricerService] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> tuple[Any, Decimal, list[MSAccount]]:
    """Run RepricerService exclusively for one newly-tracked Digiseller product ID."""
    repricer = repricer_service or RepricerService()
    reprice_res = None
    default_rate = Decimal(str(settings.DEFAULT_FUNDING_RATE))
    accounts: list[MSAccount] = []

    async with sf() as session:
        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = list(
            (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()
        )
        async with _resolve_digiseller_client(digiseller_client, sf) as client:
            if plati_analyzer is not None:
                reprice_res = await repricer.run_reprice_cycle(
                    session,
                    plati_analyzer,
                    client,
                    bot=None,
                    digiseller_product_ids=[digi_pid],
                )
            elif http_client is not None:
                analyzer = PlatiAnalyzer(http_client)
                reprice_res = await repricer.run_reprice_cycle(
                    session,
                    analyzer,
                    client,
                    bot=None,
                    digiseller_product_ids=[digi_pid],
                )
            else:
                async with httpx.AsyncClient(
                    timeout=30.0, follow_redirects=True
                ) as http:
                    analyzer = PlatiAnalyzer(http)
                    reprice_res = await repricer.run_reprice_cycle(
                        session,
                        analyzer,
                        client,
                        bot=None,
                        digiseller_product_ids=[digi_pid],
                    )
    return reprice_res, default_rate, accounts


def _format_single_reprice_status(
    *,
    digi_pid: int,
    game_title: str,
    xbox_id: str,
    game_edition: str,
    xbox_cost: Decimal,
    sale_tag: str,
    live_price: Decimal,
    reprice_res: Any,
    accounts: list[MSAccount],
    default_rate: Decimal,
) -> str:
    """Format single-listing activation + repricer outcome message."""
    outcome = None
    if reprice_res is not None:
        outcome = next(
            (o for o in reprice_res.outcomes if o.digiseller_product_id == digi_pid),
            None,
        )

    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    header = (
        f"✅ Tracking Enabled{mode_tag} | تم تفعيل مراقبة الإعلان\n\n"
        f"• #{digi_pid} | {game_title} ({xbox_id}, {game_edition})\n"
    )
    if outcome is not None:
        d = outcome.decision
        if d.lowest_competitor_usd is not None:
            comp_label = outcome.competitor_seller_name or (
                f"#{outcome.competitor_product_id}"
                if outcome.competitor_product_id is not None
                else "Competitor"
            )
            comp_str = f"{comp_label} @ ${d.lowest_competitor_usd:.2f}"
        else:
            comp_str = "None found (holding above floor)"

        if d.should_update:
            price_status = (
                f"Simulated ${d.current_price_usd:.2f} → ${d.target_price_usd:.2f} (DRY_RUN)"
                if reprice_res is not None and reprice_res.dry_run
                else f"Updated ${d.current_price_usd:.2f} → ${d.target_price_usd:.2f}"
            )
        else:
            price_status = f"Hold @ ${d.target_price_usd:.2f}"

        stop_note = " 🛑 STOP-LOSS" if d.stop_loss_hit else ""
        return (
            f"{header}"
            f"• Xbox US Price: ${xbox_cost:.2f}{sale_tag} | Stop-Loss Floor: ${d.floor_price_usd:.2f}\n"
            f"• Competitor: {comp_str}\n"
            f"• Repricer: {price_status} [{d.action}]{stop_note}\n"
            f"• Expected Net Profit: ${d.expected_net_profit_usd:.2f}"
        )

    eff_rate = compute_effective_funding_rate(
        accounts, xbox_cost, default_rate=default_rate
    )
    floor_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=eff_rate,
        min_profit_usd=settings.min_net_profit_decimal,
        total_fee_pct=settings.total_fee_decimal,
    )
    status_note = (
        "PANIC_STOP active — repricer paused"
        if reprice_res is not None and reprice_res.panic_stopped
        else "Repricer check deferred"
    )
    return (
        f"{header}"
        f"• Xbox US Price: ${xbox_cost:.2f}{sale_tag} | Stop-Loss Floor: ${floor_price:.2f}\n"
        f"• Live Price: ${live_price:.2f} ({status_note})"
    )


async def cmd_auto_sync(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    repricer_service: Optional[RepricerService] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """
    /auto_sync (Partner-Safe Opt-In):
      1. Fetch all active seller products via DigisellerClient.get_seller_goods().
      2. Skip already-tracked (DigisellerListing) and ignored (AUTO_SYNC_IGNORED:{pid}) items.
      3. Match remaining candidates against Xbox US Store via search_xbox_product_by_title()
         WITHOUT modifying DigisellerListing or XboxGame.
      4. Send interactive review cards so the admin explicitly opts in to track their own
         listings or permanently ignore partner listings.
    """
    del plati_analyzer, repricer_service
    sf = _resolve_session_factory(session_factory)

    # Step 1: Fetch all active seller goods from Digiseller
    all_goods: list[dict[str, Any]] = []
    seen_good_pids: set[int] = set()
    try:
        async with _resolve_digiseller_client(digiseller_client, sf) as client:
            for page in range(1, 11):
                batch = await client.get_seller_goods(page=page, rows=100)
                if not batch:
                    break
                for item in batch:
                    if not isinstance(item, dict) or not _is_seller_good_active(item):
                        continue
                    pid, title, sales_count, price_usd = _extract_seller_good_fields(item)
                    if pid <= 0 or pid in seen_good_pids:
                        continue
                    seen_good_pids.add(pid)
                    all_goods.append(
                        {
                            "pid": pid,
                            "title": title,
                            "sales_count": sales_count,
                            "price_usd": price_usd,
                        }
                    )
                if len(batch) < 100:
                    break

            # Hydrate any missing USD price before DB read
            for good in all_goods:
                if good["price_usd"] is None:
                    try:
                        raw_data = await _fetch_live_digiseller_product(
                            good["pid"],
                            sf=sf,
                            digiseller_client=client,
                            http_client=http_client,
                        )
                        parsed_title, live_price = _parse_digiseller_product_payload(
                            raw_data, good["pid"]
                        )
                        if parsed_title:
                            good["title"] = parsed_title
                        good["price_usd"] = live_price
                    except Exception as exc:
                        logger.debug(
                            "/auto_sync failed hydrating price for #{}: {}", good["pid"], exc
                        )
    except Exception as exc:
        logger.exception("/auto_sync failed fetching seller goods: {}", exc)
        await message.answer(
            f"❌ Failed to fetch seller goods from Digiseller | تعذر جلب منتجاتك:\n{exc}"
        )
        return

    if not all_goods:
        await message.answer(
            "📭 No active products found on your Digiseller account.\n"
            "لا توجد منتجات نشطة في حسابك حالياً."
        )
        return

    # Step 2: Inspect existing DB tracking, ignored flags & funding rate context (read-only)
    async with sf() as session:
        existing_rows = (
            await session.execute(
                select(
                    DigisellerListing.digiseller_product_id,
                    DigisellerListing.xbox_product_id,
                )
            )
        ).all()
        ignored_rows = (
            await session.scalars(
                select(SystemSetting).where(
                    SystemSetting.key.startswith(_AUTO_SYNC_IGNORE_PREFIX)
                )
            )
        ).all()
        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = list(
            (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()
        )

    tracked_digi_pids = {int(digi_pid) for digi_pid, _ in existing_rows}
    tracked_xbox_to_digi = {str(xbox_pid): int(digi_pid) for digi_pid, xbox_pid in existing_rows}
    ignored_pids: set[int] = set()
    for row in ignored_rows:
        if row.value.strip().lower() == "true":
            suffix = row.key[len(_AUTO_SYNC_IGNORE_PREFIX) :].strip()
            if suffix.isdigit():
                ignored_pids.add(int(suffix))

    candidates = [
        g
        for g in all_goods
        if g["pid"] not in tracked_digi_pids and g["pid"] not in ignored_pids
    ]
    already_tracked_count = sum(1 for g in all_goods if g["pid"] in tracked_digi_pids)
    ignored_count = sum(
        1 for g in all_goods if g["pid"] not in tracked_digi_pids and g["pid"] in ignored_pids
    )

    if not candidates:
        await message.answer(
            f"✅ Auto-Sync Review Complete | اكتملت مراجعة المزامنة\n\n"
            f"• Active Digiseller products: {len(all_goods)}\n"
            f"• Already tracked: {already_tracked_count}\n"
            f"• Ignored (partner): {ignored_count}\n"
            f"• New listings to review: 0"
        )
        return

    # Step 3: Match each untracked candidate against Xbox US Store (read-only; NEVER auto-insert)
    matched_entries: list[tuple[int, str, Optional[Decimal], Any]] = []
    unmatched_entries: list[tuple[int, str, Optional[Decimal], str]] = []

    owns_http = http_client is None and xbox_catalog is None
    managed_http = (
        httpx.AsyncClient(timeout=20.0, follow_redirects=True)
        if owns_http
        else http_client
    )
    try:
        for cand in candidates:
            pid: int = cand["pid"]
            title: str = cand["title"]
            live_price: Optional[Decimal] = cand["price_usd"]

            try:
                if xbox_catalog is not None:
                    xbox_match = await xbox_catalog.search_xbox_product_by_title(title)
                else:
                    xbox_match = await search_xbox_product_by_title(
                        title, httpx_client=managed_http
                    )
            except Exception as exc:
                logger.warning("/auto_sync Xbox lookup error for #{} ({}): {}", pid, title, exc)
                unmatched_entries.append((pid, title, live_price, f"Xbox lookup error: {exc}"))
                continue

            if xbox_match is None:
                unmatched_entries.append(
                    (pid, title, live_price, "No matching giftable Xbox US game found")
                )
                continue

            if xbox_match.product_id in tracked_xbox_to_digi:
                linked_pid = tracked_xbox_to_digi[xbox_match.product_id]
                unmatched_entries.append(
                    (
                        pid,
                        title,
                        live_price,
                        f"Xbox ID {xbox_match.product_id} already linked to #{linked_pid}",
                    )
                )
                continue

            matched_entries.append((pid, title, live_price, xbox_match))
    finally:
        if owns_http and managed_http is not None:
            await managed_http.aclose()

    # Step 4: Send interactive review summary + per-product cards (zero DB mutations)
    mode_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    header_text = "\n".join(
        [
            f"🔍 Auto-Sync Review{mode_tag} | مراجعة المزامنة التلقائية\n",
            f"• Active seller products scanned: {len(all_goods)}",
            f"• Already tracked: {already_tracked_count} | Ignored (partner): {ignored_count}",
            f"• Matched candidates awaiting approval: {len(matched_entries)}",
            f"• Unmatched / Needs review: {len(unmatched_entries)}",
            "\n🛡️ Partner-Safe Mode: Nothing was auto-tracked. Select your listings below:",
        ]
    )
    await message.answer(header_text)

    for pid, digi_title, live_price, xbox_match in matched_entries:
        card_text, card_markup = _build_autosync_candidate_card(
            pid=pid,
            digi_title=digi_title,
            live_price=live_price,
            xbox_match=xbox_match,
            accounts=accounts,
            default_rate=default_rate,
        )
        await message.answer(card_text, reply_markup=card_markup)

    if unmatched_entries:
        unmatched_lines = [
            "⚠️ Unmatched Listings (Ignore if partner's) | إعلانات غير متطابقة:\n"
        ]
        for pid, title, live_price, reason in unmatched_entries[:25]:
            price_str = f"${live_price:.2f}" if live_price is not None else "N/A"
            unmatched_lines.append(
                f"• #{pid} | {title} ({price_str})\n"
                f"  Reason: {reason}"
            )
        unmatched_text = "\n".join(unmatched_lines)
        unmatched_markup = _build_autosync_unmatched_keyboard(unmatched_entries)
        if len(unmatched_text) > 3800:
            if getattr(message, "bot", None) is not None:
                await send_telegram_text(
                    message.bot,
                    int(message.chat.id),
                    unmatched_text,
                    reply_markup=unmatched_markup,
                )
                return
            await send_long_message(message, unmatched_text)
            if unmatched_markup is not None:
                await message.answer(
                    "👇 Ignore partner listings or review unmatched items:",
                    reply_markup=unmatched_markup,
                )
            return
        await message.answer(unmatched_text, reply_markup=unmatched_markup)


async def cb_autosync_track(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    repricer_service: Optional[RepricerService] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """
    Handle [✅ إعلاني — تفعيل المراقبة] (autosync_track:{pid}:{xbox_id}:{xbox_price}):
      1. Insert XboxGame + DigisellerListing(is_active=True)
      2. Run immediate RepricerService check on that single listing
    """
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)
    parts = (callback.data or "").split(":")
    if len(parts) != 4 or parts[0] != "autosync_track":
        await _answer_callback_safe(callback, bot_obj, "Invalid tracking payload.", show_alert=True)
        return

    raw_pid = parts[1].strip()
    xbox_id = parts[2].strip().upper()
    raw_xbox_price = parts[3].strip()

    if not raw_pid.isdigit() or int(raw_pid) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid Digiseller product ID.", show_alert=True)
        return
    if not xbox_id or len(xbox_id) > 12 or not xbox_id.isalnum():
        await _answer_callback_safe(callback, bot_obj, "Invalid Xbox product ID.", show_alert=True)
        return
    try:
        xbox_price = Decimal(raw_xbox_price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        await _answer_callback_safe(callback, bot_obj, "Invalid Xbox price.", show_alert=True)
        return
    if not xbox_price.is_finite() or xbox_price < Decimal("0.00"):
        await _answer_callback_safe(callback, bot_obj, "Invalid Xbox price.", show_alert=True)
        return

    digi_pid = int(raw_pid)
    sf = _resolve_session_factory(session_factory)

    # Check existing DB tracking state before external lookups
    async with sf() as session:
        existing_by_digi = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == digi_pid
            )
        )
        existing_by_xbox = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == xbox_id
            )
        )
        existing_game = await session.get(XboxGame, xbox_id)

    if existing_by_digi is not None:
        if existing_by_digi.xbox_product_id != xbox_id:
            await _answer_callback_safe(
                callback, bot_obj, "Listing linked to a different Xbox ID.", show_alert=True
            )
            await _send_wizard_message(
                target_msg,
                f"⚠️ Listing #{digi_pid} is already tracked under Xbox ID {existing_by_digi.xbox_product_id}.",
                bot=bot_obj,
                chat_id=target_chat,
            )
            return
        if existing_by_digi.is_active:
            await _answer_callback_safe(callback, bot_obj, f"Already tracked #{digi_pid}")
            await _clear_message_reply_markup(target_msg)
            await _send_wizard_message(
                target_msg,
                f"ℹ️ Listing #{digi_pid} ({xbox_id}) is already active and tracked.",
                bot=bot_obj,
                chat_id=target_chat,
            )
            return
    elif existing_by_xbox is not None:
        await _answer_callback_safe(
            callback, bot_obj, "Xbox ID already linked to another listing.", show_alert=True
        )
        await _send_wizard_message(
            target_msg,
            f"⚠️ Xbox ID {xbox_id} is already linked to Digiseller listing #{existing_by_xbox.digiseller_product_id}.\n"
            f"لا يمكن ربط نفس لعبة Xbox بأكثر من إعلان في نفس الوقت.",
            bot=bot_obj,
            chat_id=target_chat,
        )
        return

    card_title, card_edition, card_live_price = _parse_autosync_card_context(
        getattr(target_msg, "text", None), xbox_id
    )
    fetched_game = (
        await _hydrate_xbox_game_for_track(
            xbox_id,
            xbox_catalog=xbox_catalog,
            http_client=http_client,
        )
        if existing_game is None
        else None
    )
    live_price = await _resolve_live_price_for_track(
        digi_pid,
        card_live_price=card_live_price,
        sf=sf,
        digiseller_client=digiseller_client,
        http_client=http_client,
    )

    try:
        async with sf() as session:
            if fetched_game is not None:
                await upsert_xbox_games(session, [fetched_game])
                game_title = fetched_game.title
                game_edition = fetched_game.edition or "Standard"
                xbox_cost, sale_tag = _resolve_xbox_match_cost(fetched_game)
            else:
                db_game = await session.get(XboxGame, xbox_id)
                if db_game is None:
                    db_game = XboxGame(
                        product_id=xbox_id,
                        title=card_title or f"Xbox Game {xbox_id}",
                        edition=card_edition,
                        us_list_price_usd=float(xbox_price),
                        us_sale_price_usd=None,
                        is_on_sale=False,
                    )
                    session.add(db_game)
                    await session.flush()
                game_title = db_game.title
                game_edition = db_game.edition or "Standard"
                xbox_cost, sale_tag = _resolve_xbox_match_cost(db_game)

            listing = await session.scalar(
                select(DigisellerListing)
                .where(DigisellerListing.digiseller_product_id == digi_pid)
                .with_for_update()
            )
            if listing is None:
                listing = DigisellerListing(
                    digiseller_product_id=digi_pid,
                    xbox_product_id=xbox_id,
                    current_price_usd=float(live_price),
                    is_active=True,
                )
                session.add(listing)
            else:
                if listing.xbox_product_id != xbox_id:
                    await _answer_callback_safe(
                        callback, bot_obj, "Listing linked to a different Xbox ID.", show_alert=True
                    )
                    await _send_wizard_message(
                        target_msg,
                        f"⚠️ Listing #{digi_pid} is already tracked under Xbox ID {listing.xbox_product_id}.",
                        bot=bot_obj,
                        chat_id=target_chat,
                    )
                    return
                listing.is_active = True

            ignored_setting = await session.get(
                SystemSetting, f"{_AUTO_SYNC_IGNORE_PREFIX}{digi_pid}"
            )
            if ignored_setting is not None:
                await session.delete(ignored_setting)

            await session.flush()
    except IntegrityError as exc:
        logger.warning("IntegrityError tracking #{} -> {}: {}", digi_pid, xbox_id, exc)
        await _answer_callback_safe(callback, bot_obj, "Already tracked.", show_alert=True)
        await _send_wizard_message(
            target_msg,
            f"⚠️ Listing #{digi_pid} or Xbox ID {xbox_id} is already tracked in the database.",
            bot=bot_obj,
            chat_id=target_chat,
        )
        return

    reprice_res = None
    default_rate = Decimal(str(settings.DEFAULT_FUNDING_RATE))
    accounts: list[MSAccount] = []
    try:
        reprice_res, default_rate, accounts = await _run_single_listing_reprice(
            digi_pid=digi_pid,
            sf=sf,
            digiseller_client=digiseller_client,
            plati_analyzer=plati_analyzer,
            repricer_service=repricer_service,
            http_client=http_client,
        )
    except Exception as exc:
        logger.exception("autosync_track repricer check failed for #{}: {}", digi_pid, exc)

    await _answer_callback_safe(callback, bot_obj, f"Tracked #{digi_pid}")
    await _clear_message_reply_markup(target_msg)

    confirmation = _format_single_reprice_status(
        digi_pid=digi_pid,
        game_title=game_title,
        xbox_id=xbox_id,
        game_edition=game_edition,
        xbox_cost=xbox_cost,
        sale_tag=sale_tag,
        live_price=live_price,
        reprice_res=reprice_res,
        accounts=accounts,
        default_rate=default_rate,
    )
    stop_markup = build_reprice_alert_keyboard(reprice_res) if reprice_res is not None else None
    await _send_wizard_message(
        target_msg,
        confirmation,
        bot=bot_obj,
        chat_id=target_chat,
        reply_markup=stop_markup,
    )


async def cb_autosync_ignore(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [🚫 إعلان الشريك — تجاهل نهائياً] (autosync_ignore:{pid}) callback with Undo button."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)

    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid product ID.", show_alert=True)
        return

    digi_pid = int(raw)
    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        await upsert_system_setting(
            session, f"{_AUTO_SYNC_IGNORE_PREFIX}{digi_pid}", "true"
        )

    undo_markup = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="↩️ تراجع عن التجاهل / Undo",
                    callback_data=f"autosync_unignore:{digi_pid}",
                )
            ]
        ]
    )
    await _answer_callback_safe(callback, bot_obj, f"Ignored #{digi_pid}")
    await _clear_message_reply_markup(target_msg)
    await _send_wizard_message(
        target_msg,
        f"🚫 Partner listing #{digi_pid} permanently ignored (AUTO_SYNC_IGNORED:{digi_pid}=true).\n"
        f"تم تجاهل إعلان الشريك #{digi_pid} نهائياً — لن يلمسه البوت أو يعدّل سعره.",
        bot=bot_obj,
        chat_id=target_chat,
        reply_markup=undo_markup,
    )


async def cb_autosync_unignore(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [↩️ تراجع عن التجاهل / Undo] (autosync_unignore:{pid}) callback."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)

    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid product ID.", show_alert=True)
        return

    digi_pid = int(raw)
    sf = _resolve_session_factory(session_factory)
    removed = False
    async with sf() as session:
        existing = await session.get(SystemSetting, f"{_AUTO_SYNC_IGNORE_PREFIX}{digi_pid}")
        if existing is not None:
            await session.delete(existing)
            await session.flush()
            removed = True

    await _answer_callback_safe(callback, bot_obj, f"Restored #{digi_pid}")
    await _clear_message_reply_markup(target_msg)
    if removed:
        await _send_wizard_message(
            target_msg,
            f"↩️ Undo complete: listing #{digi_pid} removed from /auto_sync ignore list.\n"
            f"تم التراجع عن تجاهل الإعلان #{digi_pid}. يمكنك تشغيل /auto_sync لمراجعته وتفعيله.",
            bot=bot_obj,
            chat_id=target_chat,
        )
    else:
        await _send_wizard_message(
            target_msg,
            f"ℹ️ Listing #{digi_pid} was not in the ignore list.",
            bot=bot_obj,
            chat_id=target_chat,
        )


def _parse_digiseller_id_args(raw_args: str) -> list[int]:
    """Parse one or more positive Digiseller product IDs separated by spaces or commas."""
    if not raw_args or not raw_args.strip():
        raise ValueError("Missing product ID(s).")
    ids: list[int] = []
    seen: set[int] = set()
    for token in re.split(r"[\s,]+", raw_args.strip()):
        cleaned = token.strip().lstrip("#")
        if not cleaned:
            continue
        if not cleaned.isdigit() or int(cleaned) <= 0:
            raise ValueError(f"Invalid Digiseller product ID: {token!r}")
        pid = int(cleaned)
        if pid not in seen:
            seen.add(pid)
            ids.append(pid)
    if not ids:
        raise ValueError("Missing product ID(s).")
    return ids


async def cmd_unignore(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/unignore <product_id> [...]: remove AUTO_SYNC_IGNORED:{pid} setting(s) cleanly."""
    raw_args = _extract_command_args(message, command)
    try:
        pids = _parse_digiseller_id_args(raw_args)
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Usage: /unignore <product_id> [id2 ...]\n"
            "Example: /unignore 6420751\n"
            "مثال: /unignore 6420751"
        )
        return

    sf = _resolve_session_factory(session_factory)
    removed: list[int] = []
    missing: list[int] = []
    async with sf() as session:
        for pid in pids:
            row = await session.get(SystemSetting, f"{_AUTO_SYNC_IGNORE_PREFIX}{pid}")
            if row is not None:
                await session.delete(row)
                removed.append(pid)
            else:
                missing.append(pid)
        if removed:
            await session.flush()

    lines = ["↩️ Auto-Sync Ignore List Updated | تحديث قائمة التجاهل\n"]
    if removed:
        lines.append(
            f"• Removed from ignore list ({len(removed)}): "
            + ", ".join(f"#{pid}" for pid in removed)
        )
        lines.append("• Run /auto_sync to review and enable tracking for restored listing(s).")
    if missing:
        lines.append(
            f"• Not currently ignored ({len(missing)}): "
            + ", ".join(f"#{pid}" for pid in missing)
        )
    await message.answer("\n".join(lines))


async def cmd_ignore_partner(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """
    /ignore_partner <id1> [id2 ...]: bulk-ignore partner listing IDs via
    AUTO_SYNC_IGNORED:{pid}='true' and set DigisellerListing.is_active=False
    if any were tracked.
    """
    raw_args = _extract_command_args(message, command)
    try:
        pids = _parse_digiseller_id_args(raw_args)
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Usage: /ignore_partner <id1> [id2 ...]\n"
            "Example: /ignore_partner 6400788 6389571 6387428\n"
            "مثال: /ignore_partner 6400788 6389571"
        )
        return

    sf = _resolve_session_factory(session_factory)
    deactivated: list[int] = []
    async with sf() as session:
        for pid in pids:
            await upsert_system_setting(session, f"{_AUTO_SYNC_IGNORE_PREFIX}{pid}", "true")

        tracked_rows = (
            await session.scalars(
                select(DigisellerListing).where(
                    DigisellerListing.digiseller_product_id.in_(pids)
                )
            )
        ).all()
        for row in tracked_rows:
            if row.is_active:
                row.is_active = False
                deactivated.append(int(row.digiseller_product_id))
            await clear_listing_pause_reason(session, int(row.digiseller_product_id))
        await session.flush()

    lines = [
        f"🚫 Partner Listings Ignored ({len(pids)}) | تم تجاهل إعلانات الشريك:\n",
        "• Ignored IDs: " + ", ".join(f"#{pid}" for pid in pids),
        (
            "• Deactivated tracked listings (is_active=false): "
            + ", ".join(f"#{pid}" for pid in deactivated)
            if deactivated
            else "• Active tracked listings deactivated: 0 (none were tracked active)"
        ),
        "\n🛡️ Partner-Safe: The bot and Repricer will never modify these listings.",
    ]
    await message.answer("\n".join(lines))


def _make_synthetic_xbox_id(digi_pid: int) -> str:
    """Build a deterministic 12-char key ID matching XboxGame.product_id String(12)."""
    digits = str(abs(int(digi_pid)))
    if len(digits) <= 11:
        return f"M{int(digi_pid):011d}"
    return f"M{digits[-11:]}"


def _parse_manual_link_input(
    raw_text: str,
) -> tuple[Optional[str], Optional[Decimal], Optional[str]]:
    """
    Parse admin input for manual linking (/link and /auto_sync):
      - ``9NBLGGH537BL`` or full xbox.com URL -> (xbox_id, None, None)
      - ``9NBLGGH537BL 69.99`` or URL + price -> (xbox_id, Decimal('69.99'), None)
      - ``69.99`` or ``$69.99`` -> (None, Decimal('69.99'), None)
      - ``69.99 Grand Theft Auto VI Ultimate`` -> (None, Decimal('69.99'), 'Grand Theft Auto VI Ultimate')
    """
    cleaned = (raw_text or "").strip()
    if not cleaned:
        raise ValueError("Empty input.")

    xbox_id: Optional[str] = None
    remainder = cleaned

    full_url_match = re.search(
        r"(?:https?://)?(?:www\.)?(?:xbox|microsoft)\.com/\S+",
        cleaned,
        re.IGNORECASE,
    )
    if full_url_match is not None:
        url_text = full_url_match.group(0)
        in_url_id = re.search(
            r"(?<![A-Z0-9])(?=[A-Z0-9]{12}(?![A-Z0-9]))(?=.*[A-Z])(?=.*\d)([A-Z0-9]{12})(?![A-Z0-9])",
            url_text,
            re.IGNORECASE,
        )
        if in_url_id is None:
            raise ValueError(
                "Could not find a 12-char Xbox Product ID in that URL (e.g. 9PN8DW2WTFF8)."
            )
        xbox_id = in_url_id.group(1).upper()
        remainder = (
            cleaned[: full_url_match.start()] + " " + cleaned[full_url_match.end() :]
        ).strip()
    else:
        xbox_id_match = re.search(
            r"\b(?=[A-Z0-9]{12}\b)(?=.*[A-Z])(?=.*\d)[A-Z0-9]{12}\b",
            cleaned,
            re.IGNORECASE,
        )
        if xbox_id_match is not None:
            xbox_id = xbox_id_match.group(0).upper()
            remainder = (
                cleaned[: xbox_id_match.start()] + " " + cleaned[xbox_id_match.end() :]
            ).strip()

    price_val: Optional[Decimal] = None
    price_match = re.search(r"(?:^|\s)\$?(\d+(?:[.,]\d{1,2})?)(?=\s|$)", remainder)
    if price_match:
        try:
            cand_price = Decimal(price_match.group(1).replace(",", ".")).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            if cand_price.is_finite() and cand_price > Decimal("0.00"):
                price_val = cand_price
                remainder = (
                    remainder[: price_match.start()] + " " + remainder[price_match.end() :]
                ).strip()
        except (InvalidOperation, ValueError):
            pass

    if xbox_id is None and price_val is None:
        raise ValueError(
            "Could not find a 12-char Xbox Product ID (e.g. 9NBLGGH537BL) or USD price (e.g. 69.99)."
        )

    custom_title = re.sub(r"\s+", " ", remainder).strip(" :-|/") or None
    return xbox_id, price_val, custom_title


async def cb_autosync_manual(
    callback: CallbackQuery,
    state: FSMContext,
    bot: Any = None,
) -> None:
    """Handle [🔗 ربط يدوي بـ Xbox ID] (autosync_manual:{pid}) callback."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)
    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid product ID.", show_alert=True)
        return

    digi_pid = int(raw)
    await state.set_state(ManualLinkStates.waiting_for_target)
    await state.update_data(digi_pid=digi_pid)
    await _answer_callback_safe(callback, bot_obj, f"Manual link #{digi_pid}")
    await _send_wizard_message(
        target_msg,
        f"🔗 Manual Link for Plati Listing #{digi_pid} | الربط اليدوي للإعلان #{digi_pid}\n\n"
        "Send one of the following (or /cancel):\n"
        "1️⃣ 12-char Xbox Product ID (or Xbox Store URL), e.g.:\n"
        "   9NBLGGH537BL or 9NBLGGH537BL 69.99\n"
        "2️⃣ US Store Cost in USD (for pre-orders / custom titles), e.g.:\n"
        "   69.99 or 69.99 Grand Theft Auto VI Ultimate\n\n"
        "أرسل معرف Xbox المكون من 12 حرفاً أو التكلفة الأمريكية بالدولار (مثال: 69.99) لتفعيل المراقبة وتحديث السعر فوراً.",
        bot=bot_obj,
        chat_id=target_chat,
    )


async def fsm_autosync_manual_target(
    message: Message,
    state: FSMContext,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    repricer_service: Optional[RepricerService] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """Receive Xbox Product ID or direct US cost USD for ManualLinkStates.waiting_for_target."""
    data = await state.get_data()
    digi_pid = int(data.get("digi_pid") or 0)
    if digi_pid <= 0:
        await state.clear()
        await message.answer("❌ Manual link session expired. Run /auto_sync again.")
        return

    try:
        parsed_xbox_id, override_price, custom_title = _parse_manual_link_input(
            message.text or ""
        )
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            "Send a 12-char Xbox Product ID (e.g. 9NBLGGH537BL), USD cost (e.g. 69.99), or /cancel."
        )
        return

    sf = _resolve_session_factory(session_factory)
    target_xbox_id = parsed_xbox_id or _make_synthetic_xbox_id(digi_pid)

    # Guard duplicate link conflicts before hydrating external APIs
    async with sf() as session:
        existing_by_digi = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == digi_pid
            )
        )
        existing_by_xbox = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == target_xbox_id
            )
        )
        existing_game = await session.get(XboxGame, target_xbox_id)

    if existing_by_digi is not None and existing_by_digi.xbox_product_id != target_xbox_id:
        await state.clear()
        await message.answer(
            f"⚠️ Listing #{digi_pid} is already tracked under Xbox ID {existing_by_digi.xbox_product_id}."
        )
        return
    if existing_by_xbox is not None and existing_by_xbox.digiseller_product_id != digi_pid:
        await state.clear()
        await message.answer(
            f"⚠️ Xbox ID {target_xbox_id} is already linked to Digiseller listing #{existing_by_xbox.digiseller_product_id}."
        )
        return

    # Fetch Digiseller title & live price
    digi_title = custom_title or f"Plati Product #{digi_pid}"
    live_price = Decimal("0.00")
    try:
        raw_payload = await _fetch_live_digiseller_product(
            digi_pid,
            sf=sf,
            digiseller_client=digiseller_client,
            http_client=http_client,
        )
        fetched_title, live_price = _parse_digiseller_product_payload(raw_payload, digi_pid)
        if not custom_title and fetched_title:
            digi_title = fetched_title
    except Exception as exc:
        logger.debug("Manual link Digiseller fetch fallback for #{}: {}", digi_pid, exc)

    fetched_xbox: Optional[XboxGameData] = None
    if parsed_xbox_id is not None:
        try:
            if xbox_catalog is not None:
                if hasattr(xbox_catalog, "fetch_product_metadata_relaxed"):
                    fetched_xbox = await xbox_catalog.fetch_product_metadata_relaxed(
                        parsed_xbox_id
                    )
                else:
                    games = await xbox_catalog.fetch_products_by_ids([parsed_xbox_id])
                    fetched_xbox = games[0] if games else None
            elif http_client is not None:
                fetched_xbox = await XboxCatalogClient(
                    http_client
                ).fetch_product_metadata_relaxed(parsed_xbox_id)
            else:
                async with httpx.AsyncClient(
                    timeout=10.0, follow_redirects=True
                ) as tmp_http:
                    fetched_xbox = await XboxCatalogClient(
                        tmp_http
                    ).fetch_product_metadata_relaxed(parsed_xbox_id)
        except Exception as exc:
            logger.debug(
                "Manual link DisplayCatalog lookup fallback for {}: {}",
                parsed_xbox_id,
                exc,
            )

        if (
            fetched_xbox is None
            and override_price is None
            and existing_game is None
        ):
            await message.answer(
                f"⚠️ Xbox Product ID {parsed_xbox_id} returned no US price (e.g. unpriced pre-order).\n"
                f"Reply with {parsed_xbox_id} <us_cost> (e.g. {parsed_xbox_id} 69.99) or /cancel."
            )
            return

    resolved_game_title = (
        custom_title
        or (fetched_xbox.title if fetched_xbox is not None else None)
        or (existing_game.title if existing_game is not None else None)
        or digi_title
    )
    resolved_edition = (
        extract_edition(custom_title)
        if custom_title
        else (
            (fetched_xbox.edition if fetched_xbox is not None else None)
            or (existing_game.edition if existing_game is not None else None)
            or extract_edition(resolved_game_title)
        )
    )

    if override_price is not None:
        game_snapshot = XboxGameData(
            product_id=target_xbox_id,
            title=resolved_game_title,
            edition=resolved_edition,
            us_list_price_usd=override_price,
            us_sale_price_usd=None,
            is_on_sale=False,
            sale_end_at=None,
            cover_image_url=fetched_xbox.cover_image_url if fetched_xbox is not None else None,
            is_giftable=True,
        )
    elif fetched_xbox is not None and (
        fetched_xbox.us_list_price_usd > Decimal("0.00")
        or (fetched_xbox.us_sale_price_usd or Decimal("0.00")) > Decimal("0.00")
    ):
        game_snapshot = fetched_xbox
    elif existing_game is not None:
        game_snapshot = XboxGameData(
            product_id=existing_game.product_id,
            title=existing_game.title,
            edition=existing_game.edition or resolved_edition,
            us_list_price_usd=Decimal(str(existing_game.us_list_price_usd)),
            us_sale_price_usd=(
                Decimal(str(existing_game.us_sale_price_usd))
                if existing_game.us_sale_price_usd is not None
                else None
            ),
            is_on_sale=bool(existing_game.is_on_sale),
            sale_end_at=existing_game.sale_end_at,
            cover_image_url=existing_game.cover_image_url,
            is_giftable=True,
        )
    else:
        await message.answer(
            "⚠️ Could not determine US USD price. Reply with USD cost (e.g. 69.99) or /cancel."
        )
        return

    async with sf() as session:
        await upsert_xbox_games(session, [game_snapshot])
        db_game = await session.get(XboxGame, target_xbox_id)
        assert db_game is not None
        game_title = db_game.title
        game_edition = db_game.edition or "Standard"
        xbox_cost, sale_tag = _resolve_xbox_match_cost(db_game)

        listing = await session.scalar(
            select(DigisellerListing)
            .where(DigisellerListing.digiseller_product_id == digi_pid)
            .with_for_update()
        )
        if listing is None:
            listing = DigisellerListing(
                digiseller_product_id=digi_pid,
                xbox_product_id=target_xbox_id,
                current_price_usd=float(live_price),
                is_active=True,
            )
            session.add(listing)
        else:
            listing.xbox_product_id = target_xbox_id
            if live_price > Decimal("0.00") and listing.current_price_usd <= 0:
                listing.current_price_usd = float(live_price)
            listing.is_active = True

        ignored_setting = await session.get(
            SystemSetting, f"{_AUTO_SYNC_IGNORE_PREFIX}{digi_pid}"
        )
        if ignored_setting is not None:
            await session.delete(ignored_setting)

        await session.flush()

    await state.clear()

    reprice_res = None
    default_rate = Decimal(str(settings.DEFAULT_FUNDING_RATE))
    accounts: list[MSAccount] = []
    try:
        reprice_res, default_rate, accounts = await _run_single_listing_reprice(
            digi_pid=digi_pid,
            sf=sf,
            digiseller_client=digiseller_client,
            plati_analyzer=plati_analyzer,
            repricer_service=repricer_service,
            http_client=http_client,
        )
    except Exception as exc:
        logger.exception("Manual link repricer check failed for #{}: {}", digi_pid, exc)

    confirmation = _format_single_reprice_status(
        digi_pid=digi_pid,
        game_title=game_title,
        xbox_id=target_xbox_id,
        game_edition=game_edition,
        xbox_cost=xbox_cost,
        sale_tag=sale_tag,
        live_price=live_price,
        reprice_res=reprice_res,
        accounts=accounts,
        default_rate=default_rate,
    )
    stop_markup = build_reprice_alert_keyboard(reprice_res) if reprice_res is not None else None
    await message.answer(confirmation, reply_markup=stop_markup)


async def cb_autosync_review(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """Handle [🔍 Review #{pid}] callback from /auto_sync unmatched reports."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)

    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid product ID.", show_alert=True)
        return

    digi_pid = int(raw)
    sf = _resolve_session_factory(session_factory)
    title_str = f"Digiseller Product #{digi_pid}"
    price_str = "N/A"
    try:
        raw_payload = await _fetch_live_digiseller_product(
            digi_pid,
            sf=sf,
            digiseller_client=digiseller_client,
        )
        title_str, price_val = _parse_digiseller_product_payload(raw_payload, digi_pid)
        price_str = f"${price_val:.2f}"
    except Exception:
        pass

    plati_url = f"https://plati.market/itm/{digi_pid}"
    xbox_search_url = f"https://www.xbox.com/en-US/games/search?q={quote(title_str[:80])}"
    markup = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🔗 ربط يدوي بـ Xbox ID",
                    callback_data=f"autosync_manual:{digi_pid}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🚫 إعلان الشريك — تجاهل نهائياً",
                    callback_data=f"autosync_ignore:{digi_pid}",
                )
            ],
        ]
    )

    await _answer_callback_safe(callback, bot_obj, f"Review #{digi_pid}")
    await _send_wizard_message(
        target_msg,
        f"🔍 Review Unmatched Listing #{digi_pid} | مراجعة إعلان غير متطابق\n\n"
        f"• Title: {title_str}\n"
        f"• Live Digiseller Price: {price_str}\n"
        f"• Plati URL: {plati_url}\n"
        f"• Xbox US Store Search: {xbox_search_url}",
        bot=bot_obj,
        chat_id=target_chat,
        reply_markup=markup,
    )


_LINK_USAGE_HINT = (
    "🔗 Usage: /link <digiseller_product_id> <us_price_usd_or_xbox_url> [us_price_usd]\n"
    "Example: /link 6420751 99.99 (or /link 6420751 https://www.xbox.com/en-us/games/store/-/9PN8DW2WTFF8)"
)


async def _fetch_live_digiseller_listing_info(
    digi_pid: int,
    *,
    sf: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> tuple[Optional[str], Optional[Decimal]]:
    """Fetch (title, price_usd) from Digiseller using get_product_data with get_bulk_products_info fallback."""
    fetched_title: Optional[str] = None
    fetched_price: Optional[Decimal] = None

    if digiseller_client is not None:
        get_data_fn = getattr(digiseller_client, "get_product_data", None)
        if callable(get_data_fn):
            try:
                maybe_data = get_data_fn(digi_pid)
                if inspect.isawaitable(maybe_data):
                    raw_payload = await maybe_data
                    if isinstance(raw_payload, dict) and raw_payload:
                        fetched_title, fetched_price = _parse_digiseller_product_payload(
                            raw_payload, digi_pid
                        )
            except Exception as exc:
                logger.debug("/link get_product_data fallback for #{}: {}", digi_pid, exc)

        if not fetched_title or fetched_price is None:
            get_bulk_fn = getattr(digiseller_client, "get_bulk_products_info", None)
            if callable(get_bulk_fn):
                try:
                    maybe_bulk = get_bulk_fn([digi_pid])
                    if inspect.isawaitable(maybe_bulk):
                        bulk_map = await maybe_bulk
                        item = bulk_map.get(digi_pid) if isinstance(bulk_map, dict) else None
                        if item is not None:
                            item_name = str(getattr(item, "name", "") or "").strip()
                            item_price = getattr(item, "price_usd", None)
                            if not fetched_title and item_name:
                                fetched_title = item_name
                            if fetched_price is None and item_price is not None:
                                cand = Decimal(str(item_price)).quantize(
                                    Decimal("0.01"), rounding=ROUND_HALF_UP
                                )
                                if cand >= Decimal("0.00"):
                                    fetched_price = cand
                except Exception as exc:
                    logger.debug("/link get_bulk_products_info fallback for #{}: {}", digi_pid, exc)
        return fetched_title, fetched_price

    if http_client is not None:
        try:
            raw_payload = await _fetch_live_digiseller_product(
                digi_pid, sf=sf, http_client=http_client
            )
            return _parse_digiseller_product_payload(raw_payload, digi_pid)
        except Exception as exc:
            logger.debug("/link http_client product fetch fallback for #{}: {}", digi_pid, exc)
            return None, None

    try:
        async with _resolve_digiseller_client(None, sf) as client:
            try:
                raw_payload = await client.get_product_data(digi_pid)
                fetched_title, fetched_price = _parse_digiseller_product_payload(
                    raw_payload, digi_pid
                )
            except Exception as exc:
                logger.debug("/link client.get_product_data fallback for #{}: {}", digi_pid, exc)

            if not fetched_title or fetched_price is None:
                try:
                    bulk_map = await client.get_bulk_products_info([digi_pid])
                    item = bulk_map.get(digi_pid) if isinstance(bulk_map, dict) else None
                    if item is not None:
                        item_name = str(getattr(item, "name", "") or "").strip()
                        item_price = getattr(item, "price_usd", None)
                        if not fetched_title and item_name:
                            fetched_title = item_name
                        if fetched_price is None and item_price is not None:
                            cand = Decimal(str(item_price)).quantize(
                                Decimal("0.01"), rounding=ROUND_HALF_UP
                            )
                            if cand >= Decimal("0.00"):
                                fetched_price = cand
                except Exception as exc:
                    logger.debug("/link bulk info fallback for #{}: {}", digi_pid, exc)
    except Exception as exc:
        logger.debug("/link Digiseller client open fallback for #{}: {}", digi_pid, exc)

    return fetched_title, fetched_price


async def cmd_link(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """
    /link <digiseller_product_id> <us_price_usd_or_xbox_url> [us_price_usd]:
    Dead-simple 1-step linker enabling Automatic Order Fulfillment Cards + Repricer
    for manually created Digiseller listings (such as pre-orders without a 12-char Xbox ID).
    """
    raw_args = _extract_command_args(message, command)
    if not raw_args:
        await message.answer(_LINK_USAGE_HINT)
        return

    split_match = re.match(r"^(\S+)(?:\s+(.*))?$", raw_args.strip(), re.DOTALL)
    pid_token = (split_match.group(1) if split_match else raw_args).strip().lstrip("#")
    rest_args = (split_match.group(2) or "").strip() if split_match else ""

    if not pid_token.isdigit() or int(pid_token) <= 0 or not rest_args:
        await message.answer(_LINK_USAGE_HINT)
        return

    digi_pid = int(pid_token)
    try:
        parsed_xbox_id, override_price, custom_title = _parse_manual_link_input(rest_args)
    except ValueError as exc:
        await message.answer(f"❌ {exc}\n\n{_LINK_USAGE_HINT}")
        return

    sf = _resolve_session_factory(session_factory)
    candidate_manual_id = f"MANUAL{digi_pid}"[:12]

    async with sf() as session:
        existing_by_digi = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == digi_pid
            )
        )
        if parsed_xbox_id is not None:
            target_xbox_id = parsed_xbox_id
        elif existing_by_digi is not None and existing_by_digi.xbox_product_id:
            target_xbox_id = existing_by_digi.xbox_product_id
        else:
            candidate_owner = await session.scalar(
                select(DigisellerListing).where(
                    DigisellerListing.xbox_product_id == candidate_manual_id
                )
            )
            if candidate_owner is not None and candidate_owner.digiseller_product_id != digi_pid:
                target_xbox_id = _make_synthetic_xbox_id(digi_pid)
            else:
                target_xbox_id = candidate_manual_id

        existing_by_xbox = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.xbox_product_id == target_xbox_id
            )
        )
        existing_game = await session.get(XboxGame, target_xbox_id)

    if existing_by_xbox is not None and existing_by_xbox.digiseller_product_id != digi_pid:
        await message.answer(
            f"⚠️ Xbox ID {target_xbox_id} is already linked to Digiseller listing #{existing_by_xbox.digiseller_product_id}."
        )
        return

    fetched_title, fetched_price = await _fetch_live_digiseller_listing_info(
        digi_pid,
        sf=sf,
        digiseller_client=digiseller_client,
        http_client=http_client,
    )
    live_price = (
        fetched_price
        if fetched_price is not None and fetched_price > Decimal("0.00")
        else (
            Decimal(str(existing_by_digi.current_price_usd)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            if existing_by_digi is not None and existing_by_digi.current_price_usd > 0
            else (fetched_price or Decimal("0.00"))
        )
    )

    fetched_xbox: Optional[XboxGameData] = None
    if parsed_xbox_id is not None:
        try:
            if xbox_catalog is not None:
                if hasattr(xbox_catalog, "fetch_product_metadata_relaxed"):
                    fetched_xbox = await xbox_catalog.fetch_product_metadata_relaxed(
                        parsed_xbox_id
                    )
                else:
                    games = await xbox_catalog.fetch_products_by_ids([parsed_xbox_id])
                    fetched_xbox = games[0] if games else None
            elif http_client is not None:
                fetched_xbox = await XboxCatalogClient(
                    http_client
                ).fetch_product_metadata_relaxed(parsed_xbox_id)
            else:
                async with httpx.AsyncClient(
                    timeout=10.0, follow_redirects=True
                ) as tmp_http:
                    fetched_xbox = await XboxCatalogClient(
                        tmp_http
                    ).fetch_product_metadata_relaxed(parsed_xbox_id)
        except Exception as exc:
            logger.debug("/link DisplayCatalog lookup fallback for {}: {}", parsed_xbox_id, exc)

        if fetched_xbox is None and override_price is None and existing_game is None:
            await message.answer(
                f"⚠️ Xbox Product ID {parsed_xbox_id} returned no US price (e.g. unpriced pre-order).\n"
                f"Run: /link {digi_pid} {parsed_xbox_id} 99.99"
            )
            return

    resolved_title = (
        custom_title
        or (fetched_xbox.title if fetched_xbox is not None else None)
        or fetched_title
        or (existing_game.title if existing_game is not None else None)
        or f"Plati Product #{digi_pid}"
    )
    resolved_edition = (
        extract_edition(custom_title)
        if custom_title
        else (
            (fetched_xbox.edition if fetched_xbox is not None else None)
            or (existing_game.edition if existing_game is not None else None)
            or extract_edition(resolved_title)
        )
    )

    if parsed_xbox_id is None and override_price is not None:
        manual_title = (
            custom_title
            or fetched_title
            or (existing_game.title if existing_game is not None else None)
            or f"Plati Product #{digi_pid}"
        )
        game_snapshot = XboxGameData(
            product_id=target_xbox_id,
            title=manual_title,
            edition=extract_edition(manual_title),
            us_list_price_usd=override_price,
            us_sale_price_usd=override_price,
            is_on_sale=False,
            sale_end_at=None,
            cover_image_url=existing_game.cover_image_url if existing_game is not None else None,
            is_giftable=True,
        )
    elif override_price is not None:
        game_snapshot = XboxGameData(
            product_id=target_xbox_id,
            title=resolved_title,
            edition=resolved_edition,
            us_list_price_usd=override_price,
            us_sale_price_usd=override_price,
            is_on_sale=False,
            sale_end_at=None,
            cover_image_url=(
                fetched_xbox.cover_image_url
                if fetched_xbox is not None
                else (existing_game.cover_image_url if existing_game is not None else None)
            ),
            is_giftable=True,
        )
    elif fetched_xbox is not None and (
        fetched_xbox.us_list_price_usd > Decimal("0.00")
        or (fetched_xbox.us_sale_price_usd or Decimal("0.00")) > Decimal("0.00")
    ):
        game_snapshot = fetched_xbox.model_copy(update={"is_giftable": True})
    elif existing_game is not None:
        game_snapshot = XboxGameData(
            product_id=existing_game.product_id,
            title=existing_game.title,
            edition=existing_game.edition or resolved_edition,
            us_list_price_usd=Decimal(str(existing_game.us_list_price_usd)),
            us_sale_price_usd=(
                Decimal(str(existing_game.us_sale_price_usd))
                if existing_game.us_sale_price_usd is not None
                else None
            ),
            is_on_sale=bool(existing_game.is_on_sale),
            sale_end_at=existing_game.sale_end_at,
            cover_image_url=existing_game.cover_image_url,
            is_giftable=True,
        )
    else:
        await message.answer(
            f"⚠️ Could not determine US USD price for #{digi_pid}.\n"
            f"Run: /link {digi_pid} 99.99"
        )
        return

    async with sf() as session:
        await upsert_xbox_games(session, [game_snapshot])
        db_game = await session.get(XboxGame, target_xbox_id)
        assert db_game is not None
        game_title = db_game.title
        game_edition = db_game.edition or "Standard"
        xbox_cost, sale_tag = _resolve_xbox_match_cost(db_game)

        listing = await session.scalar(
            select(DigisellerListing)
            .where(DigisellerListing.digiseller_product_id == digi_pid)
            .with_for_update()
        )
        if listing is None:
            listing = DigisellerListing(
                digiseller_product_id=digi_pid,
                xbox_product_id=target_xbox_id,
                current_price_usd=float(live_price),
                is_active=True,
                fulfillment_mode="on_demand",
            )
            session.add(listing)
        else:
            listing.xbox_product_id = target_xbox_id
            if live_price > Decimal("0.00"):
                listing.current_price_usd = float(live_price)
            listing.is_active = True
            listing.fulfillment_mode = "on_demand"

        ignored_setting = await session.get(
            SystemSetting, f"{_AUTO_SYNC_IGNORE_PREFIX}{digi_pid}"
        )
        if ignored_setting is not None:
            await session.delete(ignored_setting)

        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = list(
            (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()
        )
        custom_floor_row = await session.get(SystemSetting, listing_floor_key(digi_pid))
        custom_floor = (
            parse_listing_floor(custom_floor_row.value)
            if custom_floor_row is not None
            else None
        )
        await session.flush()

    eff_rate = _resolve_check_funding_rate(accounts, xbox_cost, default_rate)
    breakeven_price = calculate_breakeven_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=eff_rate,
        total_fee_pct=settings.total_fee_decimal,
    )
    min_floor_price = calculate_min_sell_price(
        xbox_us_price_usd=xbox_cost,
        funding_rate=eff_rate,
        min_profit_usd=settings.min_net_profit_decimal,
        total_fee_pct=settings.total_fee_decimal,
    )
    effective_floor = (
        max(custom_floor, breakeven_price)
        if custom_floor is not None
        else min_floor_price
    )
    rate_pct = (eff_rate * Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    await message.answer(
        f"✅ Listing #{digi_pid} Linked | تم ربط الإعلان بنجاح\n"
        f"⚡ Automatic Order Fulfillment Cards + Repricer active | تفعيل بطاقات التسليم التلقائي والمُسعّر الآلي\n\n"
        f"• Game: {game_title}\n"
        f"• Xbox ID: {target_xbox_id} ({game_edition})\n"
        f"• Fulfillment Mode: on_demand (Active)\n"
        f"• Current Sell Price: ${live_price:.2f}\n"
        f"• US Cost: ${xbox_cost:.2f}{sale_tag}\n"
        f"• Active DB Funding Rate: {eff_rate:.4f} ({rate_pct}%)\n"
        f"• Breakeven Price: ${breakeven_price:.2f}\n"
        f"• Stop-Loss Floor: ${effective_floor:.2f}"
    )


async def cmd_sync_listings(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """
    /sync_listings [page]: fetch the seller's live Plati products via
    DigisellerClient.get_seller_goods() and display tracked vs untracked status.
    """
    raw_args = _extract_command_args(message, command)
    page = 1
    if raw_args:
        try:
            page = int(raw_args.split()[0])
            if page <= 0:
                raise ValueError
        except ValueError:
            await message.answer("❌ Usage: /sync_listings [page] (page must be a positive integer)")
            return

    sf = _resolve_session_factory(session_factory)
    try:
        async with _resolve_digiseller_client(digiseller_client, sf) as client:
            goods = await client.get_seller_goods(page=page, rows=100)
    except Exception as exc:
        logger.exception("/sync_listings failed fetching seller goods: {}", exc)
        await message.answer(
            f"❌ Failed to fetch seller goods from Digiseller | تعذر جلب منتجاتك:\n{exc}"
        )
        return

    if not goods:
        await message.answer(
            "📭 No products found on your Digiseller account.\n"
            "لا توجد منتجات مسجلة في حسابك حالياً."
        )
        return

    async with sf() as session:
        existing_rows = (
            await session.execute(
                select(
                    DigisellerListing.digiseller_product_id,
                    DigisellerListing.xbox_product_id,
                    DigisellerListing.is_active,
                )
            )
        ).all()

    tracked_map = {
        int(digi_pid): (str(xbox_pid), bool(is_active))
        for digi_pid, xbox_pid, is_active in existing_rows
    }

    lines = [
        f"📦 Digiseller Live Products (Page {page}, Count: {len(goods)}) | منتجاتك على Plati:\n"
    ]
    first_untracked_id: Optional[int] = None

    for item in goods:
        pid, title, sales_count, price_usd = _extract_seller_good_fields(item)
        if pid <= 0:
            continue
        price_str = f"${price_usd:.2f}" if price_usd is not None else "N/A"
        sales_str = "Hidden" if sales_count < 0 else str(sales_count)

        if pid in tracked_map:
            xbox_pid, active = tracked_map[pid]
            status_tag = (
                f"✅ Tracked (Active, {xbox_pid})"
                if active
                else f"⏸️ Tracked (Paused, {xbox_pid})"
            )
            lines.append(
                f"• #{pid} | {title}\n"
                f"  Sales: {sales_str} | Price: {price_str} | {status_tag}"
            )
        else:
            if first_untracked_id is None:
                first_untracked_id = pid
            lines.append(
                f"• #{pid} | {title}\n"
                f"  Sales: {sales_str} | Price: {price_str} | 🆕 Untracked\n"
                f"  👉 Run /auto_sync to auto-match & track"
            )

    if first_untracked_id is not None:
        lines.append(
            "\n💡 Run /auto_sync to automatically match untracked products against the Xbox US Store."
        )

    await send_long_message(message, "\n".join(lines))


async def cb_pause_listing(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """Handle [⏸️ إيقاف الإعلان مؤقتاً] (pause_listing:{listing_id}) from repricer alerts."""
    bot_obj = bot or getattr(callback, "bot", None)
    msg_obj = getattr(callback, "message", None)
    target_msg = msg_obj if isinstance(msg_obj, Message) else None
    target_chat = (
        callback.from_user.id
        if getattr(callback, "from_user", None)
        else settings.TELEGRAM_ADMIN_ID
    )

    async def _answer_cb(text: str, *, show_alert: bool = False) -> None:
        if getattr(callback, "bot", None) is not None or bot_obj is not None:
            try:
                await callback.answer(text, show_alert=show_alert)
            except Exception:
                pass

    async def _reply_pause(text: str) -> None:
        await _send_wizard_message(target_msg, text, bot=bot_obj, chat_id=target_chat)

    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    try:
        listing_id = int(raw)
        if listing_id <= 0:
            raise ValueError
    except ValueError:
        await _answer_cb("Invalid listing ID.", show_alert=True)
        return

    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        listing = await session.scalar(
            select(DigisellerListing)
            .where(DigisellerListing.id == listing_id)
            .with_for_update()
        )
        if listing is None:
            await _reply_pause(f"❌ Listing #{listing_id} not found.")
            return
        digi_pid = listing.digiseller_product_id
        xbox_pid = listing.xbox_product_id
        if not listing.is_active:
            await _reply_pause(f"ℹ️ Listing #{digi_pid} ({xbox_pid}) is already paused.")
            return

    try:
        async with _resolve_digiseller_client(digiseller_client, sf) as client:
            await client.set_product_active(digi_pid, False)
    except Exception as exc:
        await _reply_pause(f"❌ Failed to pause listing #{digi_pid}: {exc}")
        return

    async with sf() as session:
        listing = await session.scalar(
            select(DigisellerListing)
            .where(DigisellerListing.id == listing_id)
            .with_for_update()
        )
        if listing is not None:
            listing.is_active = False
            await clear_listing_pause_reason(session, digi_pid)

    await _answer_cb(f"Paused #{digi_pid}")
    await _reply_pause(
        f"⏸️ Listing #{digi_pid} ({xbox_pid}) paused successfully.\n"
        f"تم إيقاف الإعلان #{digi_pid} مؤقتاً."
    )


def _is_synthetic_xbox_product_id(xbox_product_id: str) -> bool:
    pid = (xbox_product_id or "").strip().upper()
    return pid.startswith("MANUAL") or (len(pid) == 12 and pid.startswith("M") and pid[1:].isdigit())


async def _evaluate_listing_for_unpause(
    digi_pid: int,
    *,
    session_factory: SessionFactory,
    xclient: Optional[XboxCatalogClient],
    now_utc: datetime,
    enforce_sale_runway: bool = False,
) -> tuple[bool, Optional[str], str, Optional[dict[str, Any]]]:
    """
    Re-verify live Xbox US price, MS account coverage/quotas, and breakeven safety
    for ``digi_pid``. Returns ``(ok, reason_code, message_text, details)``.
    """
    async with session_factory() as session:
        if await is_panic_stopped(session):
            return (
                False,
                "panic_stop",
                "⛔ PANIC_STOP is active — cannot unpause listing. Run /resume first.\n"
                "الإيقاف الطارئ مفعل — شغّل /resume أولاً.",
                None,
            )
        row = (
            await session.execute(
                select(DigisellerListing, XboxGame, InventoryLot)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .outerjoin(
                    InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
                )
                .where(DigisellerListing.digiseller_product_id == digi_pid)
            )
        ).first()
        if row is None:
            return (
                False,
                "not_tracked",
                f"❌ Listing #{digi_pid} is not tracked in DigisellerListing.\n"
                "Run /auto_sync or /link first.",
                None,
            )
        listing, game, lot = row
        if listing.is_active:
            await clear_listing_pause_reason(session, digi_pid)
            return (
                True,
                "already_active",
                f"ℹ️ Listing #{digi_pid} ({game.title}) is already active.\n"
                f"الإعلان #{digi_pid} نشط بالفعل.",
                {"already_active": True, "game_title": game.title},
            )
        xbox_pid = game.product_id
        is_stocked = is_stocked_listing(listing, lot)

    live_game: Optional[XboxGameData] = None
    if not is_stocked and not _is_synthetic_xbox_product_id(xbox_pid):
        assert xclient is not None
        try:
            live_game = await xclient.fetch_product_metadata_relaxed(xbox_pid)
        except Exception as exc:
            logger.warning(
                "/unpause Xbox lookup failed for #{} ({}): {}",
                digi_pid,
                xbox_pid,
                exc,
            )
            return (
                False,
                "xbox_fetch_error",
                f"❌ Failed fetching live Xbox US price for #{digi_pid} ({xbox_pid}): {exc}",
                None,
            )

        if live_game is None:
            return (
                False,
                "xbox_not_found",
                f"❌ Could not find live Xbox US Store product {xbox_pid} for listing #{digi_pid}; keeping paused for safety.",
                None,
            )

    async with session_factory() as session:
        row = (
            await session.execute(
                select(DigisellerListing, XboxGame, InventoryLot)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .outerjoin(
                    InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
                )
                .where(DigisellerListing.digiseller_product_id == digi_pid)
            )
        ).first()
        if row is None:
            return False, "not_found", f"❌ Listing #{digi_pid} not found.", None
        listing, game, lot = row

        if live_game is not None:
            game.title = live_game.title
            game.edition = live_game.edition
            game.us_list_price_usd = float(live_game.us_list_price_usd)
            game.us_sale_price_usd = (
                float(live_game.us_sale_price_usd)
                if live_game.us_sale_price_usd is not None
                else None
            )
            game.is_on_sale = bool(live_game.is_on_sale)
            game.sale_end_at = (
                live_game.sale_end_at.replace(tzinfo=timezone.utc)
                if live_game.sale_end_at is not None and live_game.sale_end_at.tzinfo is None
                else live_game.sale_end_at
            )
            if live_game.cover_image_url:
                game.cover_image_url = live_game.cover_image_url
            game.last_checked_at = now_utc
            await session.flush()

        default_rate = Decimal(str(await get_default_funding_rate(session)))
        accounts = (
            await session.scalars(
                select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
            )
        ).all()

        has_known_stock_cost = (
            getattr(listing, "cost_basis_usd", None) is not None
            or (lot is not None and getattr(lot, "unit_cost_usd", None) is not None)
        )
        sell_price = Decimal(str(listing.current_price_usd)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        total_fee = settings.total_fee_decimal
        min_profit = settings.min_net_profit_decimal

        if is_stocked and not has_known_stock_cost:
            return (
                True,
                None,
                "",
                {
                    "already_active": False,
                    "digi_pid": digi_pid,
                    "xbox_pid": xbox_pid,
                    "game_title": game.title,
                    "xbox_cost": Decimal("0.00"),
                    "eff_rate": Decimal("1.0"),
                    "sell_price": sell_price,
                    "breakeven_floor": Decimal("0.00"),
                    "target_floor": Decimal("0.00"),
                    "min_profit": min_profit,
                    "net_profit": sell_price,
                    "game_is_on_sale": bool(game.is_on_sale),
                    "game_sale_end": game.sale_end_at,
                },
            )

        xbox_cost, eff_rate, is_stocked = resolve_listing_cost_and_rate(
            listing,
            game,
            accounts,
            inventory_lot=lot,
            now=now_utc,
            default_rate=default_rate,
        )
        if xbox_cost <= Decimal("0.00"):
            return (
                False,
                "invalid_cost",
                f"❌ Cannot unpause #{digi_pid} ({game.title}): invalid Xbox US cost (${xbox_cost:.2f}).",
                None,
            )

        game_sale_end = game.sale_end_at
        game_is_on_sale = bool(game.is_on_sale)
        if enforce_sale_runway and not is_stocked and game_is_on_sale and game_sale_end is not None:
            end_utc = (
                game_sale_end.replace(tzinfo=timezone.utc)
                if game_sale_end.tzinfo is None
                else game_sale_end.astimezone(timezone.utc)
            )
            if end_utc <= now_utc + timedelta(minutes=settings.SALE_EXPIRY_SHUTOFF_MINUTES):
                return (
                    False,
                    "sale_expiring_soon",
                    f"❌ Cannot unpause #{digi_pid} ({game.title}): Xbox sale ends within {settings.SALE_EXPIRY_SHUTOFF_MINUTES}m.",
                    None,
                )

        if not is_stocked:
            coverage = diagnose_account_coverage(
                accounts,
                xbox_cost,
                now=now_utc,
                max_gifts_24h=settings.MAX_GIFTS_PER_ACCOUNT_24H,
                max_gifts_14d=settings.MAX_GIFTS_PER_ACCOUNT_14D,
                max_balance_usd=settings.MAX_ACCOUNT_BALANCE_USD,
                listing=listing,
                inventory_lot=lot,
            )
            if coverage.eligible_account is None and not coverage.skipped_stocked:
                cause = coverage.failure_reason or "low_balance"
                return (
                    False,
                    cause,
                    f"❌ Cannot unpause #{digi_pid} ({game.title}): no active eligible MS account can cover "
                    f"live Xbox US cost ${xbox_cost:.2f} (check active account balances).",
                    None,
                )

        breakeven_floor = calculate_breakeven_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            total_fee_pct=total_fee,
        )
        target_floor = calculate_min_sell_price(
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            min_profit_usd=min_profit,
            total_fee_pct=total_fee,
        )
        net_profit = calculate_net_profit(
            sell_price_usd=sell_price,
            xbox_us_price_usd=xbox_cost,
            funding_rate=eff_rate,
            total_fee_pct=total_fee,
        )
        if sell_price < breakeven_floor:
            return (
                False,
                "below_breakeven",
                f"❌ Cannot unpause #{digi_pid} ({game.title}): listing price ${sell_price:.2f} is below "
                f"mathematical breakeven ${breakeven_floor:.2f}!\n"
                f"• Live Xbox US Cost: ${xbox_cost:.2f} (rate={format_rate(float(eff_rate))})\n"
                f"• Target Floor (${min_profit:.2f} profit): ${target_floor:.2f}\n"
                f"• Current Net Profit: ${net_profit:.2f}",
                None,
            )

        return (
            True,
            None,
            "",
            {
                "already_active": False,
                "digi_pid": digi_pid,
                "xbox_pid": xbox_pid,
                "game_title": game.title,
                "xbox_cost": xbox_cost,
                "eff_rate": eff_rate,
                "sell_price": sell_price,
                "breakeven_floor": breakeven_floor,
                "target_floor": target_floor,
                "min_profit": min_profit,
                "net_profit": net_profit,
                "game_is_on_sale": game_is_on_sale,
                "game_sale_end": game_sale_end,
            },
        )


async def _unpause_listing_core(
    digi_pid: int,
    *,
    session_factory: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> tuple[bool, str]:
    """
    Re-fetch live Xbox US price, verify active MSAccount coverage and mathematical
    breakeven safety via ``src/core/pricing.py``, call ``set_product_active(pid, True)``
    (respecting ``DRY_RUN``), mark ``listing.is_active = True``, and clear
    ``LISTING_PAUSE_REASON:{pid}``.
    """
    now_utc = datetime.now(tz=timezone.utc)
    owns_http = xbox_catalog is None and http_client is None
    active_http = (
        httpx.AsyncClient(timeout=12.0, follow_redirects=True)
        if owns_http
        else http_client
    )
    try:
        xclient = (
            xbox_catalog
            if xbox_catalog is not None
            else XboxCatalogClient(active_http, max_retries=1, timeout_s=8.0)  # type: ignore[arg-type]
        )
        ok, _, err_msg, details = await _evaluate_listing_for_unpause(
            digi_pid,
            session_factory=session_factory,
            xclient=xclient,
            now_utc=now_utc,
            enforce_sale_runway=False,
        )
    finally:
        if owns_http and active_http is not None:
            await active_http.aclose()

    if not ok:
        return False, err_msg
    assert details is not None
    if details.get("already_active"):
        return True, err_msg or f"ℹ️ Listing #{digi_pid} is already active."

    try:
        async with _resolve_digiseller_client(digiseller_client, session_factory) as client:
            await client.set_product_active(digi_pid, True)
    except Exception as exc:
        logger.error("Failed enabling Digiseller listing #{}: {}", digi_pid, exc)
        return False, f"❌ Failed enabling listing #{digi_pid} on Digiseller: {exc}"

    async with session_factory() as session:
        listing_upd = await session.scalar(
            select(DigisellerListing)
            .where(DigisellerListing.digiseller_product_id == digi_pid)
            .with_for_update()
        )
        if listing_upd is not None:
            listing_upd.is_active = True
        await clear_listing_pause_reason(session, digi_pid)

    xbox_pid = details["xbox_pid"]
    game_title = details["game_title"]
    xbox_cost = details["xbox_cost"]
    eff_rate = details["eff_rate"]
    sell_price = details["sell_price"]
    breakeven_floor = details["breakeven_floor"]
    target_floor = details["target_floor"]
    min_profit = details["min_profit"]
    net_profit = details["net_profit"]
    game_is_on_sale = details["game_is_on_sale"]
    game_sale_end = details["game_sale_end"]

    dry_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    profit_sign = "+" if net_profit >= Decimal("0.00") else ""
    lines = [
        f"▶️ Listing Re-Activated{dry_tag} | تم إعادة تفعيل الإعلان\n",
        f"• Digiseller Product ID: #{digi_pid}",
        f"• Game: {game_title} ({xbox_pid})",
        f"• Live Xbox US Cost: ${xbox_cost:.2f} (rate={format_rate(float(eff_rate))})",
        f"• Listing Price: ${sell_price:.2f}",
        f"• Breakeven Floor: ${breakeven_floor:.2f} | Target Floor (${min_profit:.2f}): ${target_floor:.2f}",
        f"• Expected Net Profit: {profit_sign}${net_profit:.2f}",
    ]
    if game_is_on_sale and game_sale_end is not None:
        end_utc = (
            game_sale_end.replace(tzinfo=timezone.utc)
            if game_sale_end.tzinfo is None
            else game_sale_end.astimezone(timezone.utc)
        )
        lines.append(f"• Xbox Sale Ends: {end_utc.strftime('%Y-%m-%d %H:%M UTC')}")
        if end_utc <= now_utc + timedelta(minutes=settings.SALE_EXPIRY_SHUTOFF_MINUTES):
            lines.append(
                f"⚠️ Note: Xbox sale ends within {settings.SALE_EXPIRY_SHUTOFF_MINUTES}m shutoff window."
            )
    if net_profit < min_profit:
        lines.append(
            f"⚠️ Note: Net profit ${net_profit:.2f} is above breakeven but below MIN_NET_PROFIT_USD (${min_profit:.2f})."
        )
    return True, "\n".join(lines)


UNPAUSE_ALL_WALL_CLOCK_BUDGET_SECONDS = 35.0


def _unpause_all_monotonic() -> float:
    """Return monotonic wall-clock seconds for /unpause_all budget enforcement."""
    return time.monotonic()


async def cmd_unpause_all(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """
    /unpause_all: re-evaluate all automatically paused ``on_demand`` listings
    (and stocked listings with ``stock > 0`` carrying stale ``low_balance`` /
    ``quota_exhausted`` pause flags), skip Digiseller writes when live status is
    already ON, commit per listing immediately, and enforce a 35s serverless budget.
    """
    started_mono = _unpause_all_monotonic()
    sf = _resolve_session_factory(session_factory)
    now_utc = datetime.now(tz=timezone.utc)

    async with sf() as session:
        if await is_panic_stopped(session):
            await message.answer(
                "⛔ PANIC_STOP is active — cannot unpause listings. Run /resume first.\n"
                "الإيقاف الطارئ مفعل — شغّل /resume أولاً."
            )
            return

        inactive_rows = (
            await session.execute(
                select(DigisellerListing, XboxGame, InventoryLot)
                .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                .outerjoin(
                    InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
                )
                .where(DigisellerListing.is_active.is_(False))
                .order_by(DigisellerListing.id.asc())
            )
        ).all()
        if not inactive_rows:
            await message.answer(
                "ℹ️ No automatically paused on-demand listings found.\n"
                "Reactivated: 0 | Still paused: 0"
            )
            return

        all_pids = [int(listing.digiseller_product_id) for listing, _, _ in inactive_rows]
        reason_keys = [listing_pause_reason_key(pid) for pid in all_pids]
        ignore_keys = [f"AUTO_SYNC_IGNORED:{pid}" for pid in all_pids]
        setting_rows = (
            await session.scalars(
                select(SystemSetting).where(SystemSetting.key.in_([*reason_keys, *ignore_keys]))
            )
        ).all()
        settings_by_key = {row.key: row for row in setting_rows}

    candidate_pids: list[int] = []
    for listing, _, lot in inactive_rows:
        pid = int(listing.digiseller_product_id)
        if f"AUTO_SYNC_IGNORED:{pid}" in settings_by_key:
            continue
        reason_row = settings_by_key.get(listing_pause_reason_key(pid))
        pause_meta = (
            parse_listing_pause_reason(reason_row.value)
            if reason_row is not None
            else None
        )
        if not pause_meta:
            continue
        pause_reason = str(pause_meta.get("reason") or "").strip().lower()
        if pause_reason == "retired_dead":
            continue
        if is_stocked_listing(listing, lot):
            if is_reactivation_candidate_listing(listing, lot, pause_reason):
                candidate_pids.append(pid)
        else:
            candidate_pids.append(pid)

    if not candidate_pids:
        await message.answer(
            "ℹ️ No automatically paused on-demand listings found.\n"
            "Reactivated: 0 | Still paused: 0"
        )
        return

    owns_http = xbox_catalog is None and http_client is None
    active_http = (
        httpx.AsyncClient(timeout=12.0, follow_redirects=True)
        if owns_http
        else http_client
    )
    reactivated_pids: list[int] = []
    already_on_pids: list[int] = []
    reason_counts: dict[str, int] = {}
    remaining_count = 0

    try:
        xclient = (
            xbox_catalog
            if xbox_catalog is not None
            else XboxCatalogClient(active_http, max_retries=1, timeout_s=8.0)  # type: ignore[arg-type]
        )
        async with _resolve_digiseller_client(digiseller_client, sf) as client:
            live_active_by_pid = await fetch_live_digiseller_active_map(
                client, candidate_pids
            )
            potential_writes = sum(
                1 for pid in candidate_pids if not live_active_by_pid.get(pid, False)
            )
            write_idx = 0

            for idx, pid in enumerate(candidate_pids):
                if (
                    idx > 0
                    and (_unpause_all_monotonic() - started_mono)
                    >= UNPAUSE_ALL_WALL_CLOCK_BUDGET_SECONDS
                ):
                    remaining_count = len(candidate_pids) - idx
                    break

                ok, reason_code, _, details = await _evaluate_listing_for_unpause(
                    pid,
                    session_factory=sf,
                    xclient=xclient,
                    now_utc=now_utc,
                    enforce_sale_runway=True,
                )
                if not ok:
                    key = reason_code or "ineligible"
                    reason_counts[key] = reason_counts.get(key, 0) + 1
                    continue
                if details is None or details.get("already_active"):
                    continue

                if live_active_by_pid.get(pid) is True:
                    already_on_pids.append(pid)
                else:
                    await pace_bulk_status_call(write_idx, potential_writes)
                    write_idx += 1
                    try:
                        await client.set_product_active(pid, True)
                    except Exception as exc:
                        logger.error(
                            "/unpause_all failed enabling Digiseller listing #{}: {}",
                            pid,
                            exc,
                        )
                        reason_counts["digiseller_enable_failed"] = (
                            reason_counts.get("digiseller_enable_failed", 0) + 1
                        )
                        continue

                async with sf() as session:
                    listing_upd = await session.scalar(
                        select(DigisellerListing)
                        .where(DigisellerListing.digiseller_product_id == pid)
                        .with_for_update()
                    )
                    if listing_upd is not None:
                        listing_upd.is_active = True
                    await clear_listing_pause_reason(session, pid)
                    await session.commit()
                reactivated_pids.append(pid)
    finally:
        if owns_http and active_http is not None:
            await active_http.aclose()

    still_paused_total = sum(reason_counts.values())
    reasons_str = (
        ", ".join(f"{reason}: {cnt}" for reason, cnt in sorted(reason_counts.items()))
        if reason_counts
        else "none"
    )
    dry_tag = " [DRY_RUN]" if settings.DRY_RUN else ""
    lines = [
        f"🔄 Unpause All Summary{dry_tag} | ملخص إعادة التفعيل الجماعي",
    ]
    if remaining_count > 0:
        lines.append(
            f"Reactivated: {len(reactivated_pids)} | Remaining: {remaining_count} — send /unpause_all once more to finish"
        )
        if still_paused_total > 0:
            lines.append(f"• Still paused (checked): {still_paused_total} ({reasons_str})")
    else:
        lines.append(
            f"Reactivated: {len(reactivated_pids)} | Still paused: {still_paused_total} ({reasons_str})"
        )
    if already_on_pids:
        lines.append(
            f"• Already ON on Digiseller (DB synced without write): {len(already_on_pids)}"
        )
    if reactivated_pids:
        pid_preview = ", ".join(f"#{pid}" for pid in reactivated_pids[:20])
        if len(reactivated_pids) > 20:
            pid_preview += f", +{len(reactivated_pids) - 20} more"
        lines.append(f"• Reactivated IDs: {pid_preview}")

    await send_long_message(message, "\n".join(lines))


async def cmd_unpause(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """/unpause <digiseller_pid>: verify live Xbox US price, MS balance & breakeven and reactivate."""
    raw_args = _extract_command_args(message, command)
    cleaned = raw_args.strip().lstrip("#")
    if not cleaned.isdigit() or int(cleaned) <= 0:
        await message.answer(
            "Usage: /unpause <digiseller_pid>\n"
            "Example: /unpause 6496210\n"
            "الاستخدام: /unpause <رقم_الإعلان>"
        )
        return

    sf = _resolve_session_factory(session_factory)
    _, reply_text = await _unpause_listing_core(
        int(cleaned),
        session_factory=sf,
        digiseller_client=digiseller_client,
        xbox_catalog=xbox_catalog,
        http_client=http_client,
    )
    await message.answer(reply_text)


async def cb_unpause_listing(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """Handle [▶️ إعادة تفعيل] (unpause_listing:{pid}) inline callback from /listings."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)
    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid product ID.", show_alert=True)
        return

    digi_pid = int(raw)
    sf = _resolve_session_factory(session_factory)
    ok, reply_text = await _unpause_listing_core(
        digi_pid,
        session_factory=sf,
        digiseller_client=digiseller_client,
        xbox_catalog=xbox_catalog,
        http_client=http_client,
    )

    if (
        ok
        and target_msg is not None
        and getattr(target_msg, "reply_markup", None) is not None
        and hasattr(target_msg, "edit_reply_markup")
        and getattr(target_msg, "bot", None) is not None
    ):
        target_cb = f"unpause_listing:{digi_pid}"
        kept_rows = [
            [btn for btn in row if btn.callback_data != target_cb]
            for row in target_msg.reply_markup.inline_keyboard
        ]
        kept_rows = [row for row in kept_rows if row]
        try:
            await target_msg.edit_reply_markup(
                reply_markup=InlineKeyboardMarkup(inline_keyboard=kept_rows)
                if kept_rows
                else None
            )
        except Exception:
            pass

    await _answer_callback_safe(
        callback,
        bot_obj,
        f"Re-activated #{digi_pid}" if ok else f"Cannot unpause #{digi_pid}",
        show_alert=not ok,
    )
    await _send_wizard_message(
        target_msg,
        reply_text,
        bot=bot_obj,
        chat_id=target_chat,
    )


def _parse_comp_override_args(raw_args: str) -> tuple[int, list[int], bool]:
    """
    Parse ``<digiseller_pid> <comp_id1> [comp_id2 ...] | clear`` arguments
    into ``(digiseller_pid, comp_ids, clear_flag)``.
    """
    if not raw_args or not raw_args.strip():
        raise ValueError("Missing arguments.")

    tokens = [tok.strip().lstrip("#") for tok in re.split(r"[\s,]+", raw_args.strip()) if tok.strip()]
    if len(tokens) < 2:
        raise ValueError("Expected: <digiseller_pid> <comp_id1> [comp_id2 ...] | clear")

    if not tokens[0].isdigit() or int(tokens[0]) <= 0:
        raise ValueError(f"Invalid Digiseller product ID: {tokens[0]!r}")
    digi_pid = int(tokens[0])

    if len(tokens) == 2 and tokens[1].lower() == "clear":
        return digi_pid, [], True

    comp_ids: list[int] = []
    seen: set[int] = set()
    for tok in tokens[1:]:
        if tok.lower() == "clear":
            raise ValueError("Cannot mix 'clear' with competitor IDs.")
        if not tok.isdigit() or int(tok) <= 0:
            raise ValueError(f"Invalid competitor product ID: {tok!r}")
        cid = int(tok)
        if cid not in seen:
            seen.add(cid)
            comp_ids.append(cid)
    return digi_pid, comp_ids, False


async def _mutate_listing_competitors(
    session: AsyncSession,
    *,
    digi_pid: int,
    mode: str,
    comp_ids: Sequence[int],
    clear: bool,
    event_type: str,
) -> tuple[Optional[DigisellerListing], list[int], list[int]]:
    """
    Atomically update ``pinned_competitor_ids`` / ``excluded_competitor_ids``
    on ``DigisellerListing`` and append an audit event to ``AUDIT_REPRICER_OVERRIDES``.
    """
    listing = await session.scalar(
        select(DigisellerListing)
        .where(DigisellerListing.digiseller_product_id == digi_pid)
        .with_for_update()
    )
    if listing is None:
        return None, [], []

    pinned = parse_competitor_id_list(listing.pinned_competitor_ids)
    excluded = parse_competitor_id_list(listing.excluded_competitor_ids)
    target_set = {int(cid) for cid in comp_ids if int(cid) > 0}

    if mode == "pin":
        if clear:
            pinned = []
        else:
            for cid in comp_ids:
                cid_i = int(cid)
                if cid_i > 0 and cid_i not in pinned:
                    pinned.append(cid_i)
            excluded = [cid for cid in excluded if cid not in target_set]
            # Also remove explicitly pinned IDs from PLATI_COMP_CACHE excluded_pids
            cache_key = plati_comp_cache_key(listing.xbox_product_id)
            cache_row = await session.get(SystemSetting, cache_key)
            if cache_row is not None:
                parsed_cache = parse_plati_comp_cache(cache_row.value)
                if parsed_cache is not None and isinstance(parsed_cache.get("excluded_pids"), list):
                    cleaned_excl = [
                        int(p)
                        for p in parsed_cache["excluded_pids"]
                        if isinstance(p, int) and p > 0 and p not in target_set
                    ]
                    parsed_cache["excluded_pids"] = cleaned_excl
                    cache_row.value = json.dumps(parsed_cache, separators=(",", ":"))
    else:
        if clear:
            excluded = []
        else:
            for cid in comp_ids:
                cid_i = int(cid)
                if cid_i > 0 and cid_i not in excluded:
                    excluded.append(cid_i)
            pinned = [cid for cid in pinned if cid not in target_set]

    listing.pinned_competitor_ids = dump_competitor_id_list(pinned)
    listing.excluded_competitor_ids = dump_competitor_id_list(excluded)

    detail_key = "pinned_ids" if mode == "pin" else "excluded_ids"
    detail_val = pinned if mode == "pin" else excluded
    await record_repricer_audit(
        session,
        listing.digiseller_product_id,
        event_type,
        {
            "action": "clear" if clear else "add",
            "changed_ids": list(comp_ids),
            detail_key: detail_val,
        },
    )
    await session.flush()
    return listing, pinned, excluded


async def _handle_comp_override_command(
    message: Message,
    command: Optional[CommandObject],
    *,
    mode: str,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    raw_args = _extract_command_args(message, command)
    cmd_name = "pin_comp" if mode == "pin" else "exclude_comp"
    try:
        digi_pid, comp_ids, clear = _parse_comp_override_args(raw_args)
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}\n"
            f"Usage: /{cmd_name} <digiseller_pid> <comp_id1> [comp_id2 ...] | clear\n"
            f"Example: /{cmd_name} 6420751 6424225 6424300"
        )
        return

    if mode == "pin" and not clear and digi_pid in comp_ids:
        await message.answer(
            f"❌ Cannot pin listing #{digi_pid} as its own competitor."
        )
        return

    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        listing, pinned, excluded = await _mutate_listing_competitors(
            session,
            digi_pid=digi_pid,
            mode=mode,
            comp_ids=comp_ids,
            clear=clear,
            event_type=cmd_name,
        )

    if listing is None:
        await message.answer(
            f"❌ Listing #{digi_pid} is not tracked in DigisellerListing.\n"
            "Run /auto_sync or /sync_listings first."
        )
        return

    if mode == "pin":
        active_str = ", ".join(f"#{cid}" for cid in pinned) if pinned else "None (cleared)"
        await message.answer(
            f"📌 Pinned Competitors Updated | تم تحديث المنافسين المثبتين\n"
            f"• Listing: #{digi_pid}\n"
            f"• Active pinned ({len(pinned)}): {active_str}\n"
            f"• Excluded count: {len(excluded)}"
        )
    else:
        active_str = ", ".join(f"#{cid}" for cid in excluded) if excluded else "None (cleared)"
        await message.answer(
            f"🚫 Excluded Competitors Updated | تم تحديث المنافسين المستبعدين\n"
            f"• Listing: #{digi_pid}\n"
            f"• Active excluded ({len(excluded)}): {active_str}\n"
            f"• Pinned count: {len(pinned)}"
        )


async def cmd_pin_comp(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/pin_comp <digiseller_pid> <comp_id1> [comp_id2 ...] | clear."""
    await _handle_comp_override_command(
        message, command, mode="pin", session_factory=session_factory
    )


async def cmd_exclude_comp(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """/exclude_comp <digiseller_pid> <comp_id1> [comp_id2 ...] | clear."""
    await _handle_comp_override_command(
        message, command, mode="exclude", session_factory=session_factory
    )


async def _handle_reprice_comp_callback(
    callback: CallbackQuery,
    *,
    mode: str,
    prefix: str,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    bot_obj, target_msg, target_chat = _callback_context(callback, bot)
    raw_data = callback.data or ""
    parts = raw_data.split(":")
    if len(parts) != 3 or f"{parts[0]}:" != prefix:
        await _answer_callback_safe(callback, bot_obj, "Invalid payload.", show_alert=True)
        return
    if not parts[1].strip().isdigit() or not parts[2].strip().isdigit():
        await _answer_callback_safe(callback, bot_obj, "Invalid IDs.", show_alert=True)
        return

    listing_pid = int(parts[1].strip())
    comp_pid = int(parts[2].strip())
    if listing_pid <= 0 or comp_pid <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid IDs.", show_alert=True)
        return

    sf = _resolve_session_factory(session_factory)
    async with sf() as session:
        listing, pinned, excluded = await _mutate_listing_competitors(
            session,
            digi_pid=listing_pid,
            mode=mode,
            comp_ids=[comp_pid],
            clear=False,
            event_type="inline_pin_comp" if mode == "pin" else "inline_exclude_comp",
        )

    if listing is None:
        await _answer_callback_safe(
            callback, bot_obj, f"Listing #{listing_pid} not found.", show_alert=True
        )
        return

    # Remove only the buttons belonging to this handled (listing_pid, comp_pid) pair
    if (
        target_msg is not None
        and getattr(target_msg, "reply_markup", None) is not None
        and hasattr(target_msg, "edit_reply_markup")
        and getattr(target_msg, "bot", None) is not None
    ):
        suffix = f":{listing_pid}:{comp_pid}"
        kept_rows = [
            [
                btn
                for btn in row
                if not (btn.callback_data and btn.callback_data.endswith(suffix))
            ]
            for row in target_msg.reply_markup.inline_keyboard
        ]
        kept_rows = [row for row in kept_rows if row]
        try:
            await target_msg.edit_reply_markup(
                reply_markup=InlineKeyboardMarkup(inline_keyboard=kept_rows)
                if kept_rows
                else None
            )
        except Exception:
            pass

    if mode == "pin":
        await _answer_callback_safe(callback, bot_obj, f"Pinned #{comp_pid}")
        await _send_wizard_message(
            target_msg,
            f"📌 Competitor #{comp_pid} pinned for listing #{listing_pid} ({len(pinned)} pinned).\n"
            f"تم تثبيت المنافس #{comp_pid} للإعلان #{listing_pid}.",
            bot=bot_obj,
            chat_id=target_chat,
        )
    else:
        await _answer_callback_safe(callback, bot_obj, f"Excluded #{comp_pid}")
        await _send_wizard_message(
            target_msg,
            f"🚫 Competitor #{comp_pid} excluded for listing #{listing_pid} ({len(excluded)} excluded).\n"
            f"تم استبعاد المنافس #{comp_pid} من الإعلان #{listing_pid}.",
            bot=bot_obj,
            chat_id=target_chat,
        )


async def cb_reprice_exclude(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [🚫 استبعاد] (reprice_exclude:{listing_pid}:{comp_pid}) callback."""
    await _handle_reprice_comp_callback(
        callback,
        mode="exclude",
        prefix="reprice_exclude:",
        bot=bot,
        session_factory=session_factory,
    )


async def cb_reprice_pin(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [📌 تثبيت كمنافس] (reprice_pin:{listing_pid}:{comp_pid}) callback."""
    await _handle_reprice_comp_callback(
        callback,
        mode="pin",
        prefix="reprice_pin:",
        bot=bot,
        session_factory=session_factory,
    )


# ------------------------------------------------------------------ #
#  Quick Admin-to-Buyer Digiseller Chat (/chat & order_chat:)          #
# ------------------------------------------------------------------ #


def _extract_admin_actor_uid(obj: Any) -> Optional[int]:
    from_user = getattr(obj, "from_user", None)
    uid = getattr(from_user, "id", None) if from_user is not None else None
    if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0:
        return uid
    if settings.TELEGRAM_ADMIN_ID > 0:
        return int(settings.TELEGRAM_ADMIN_ID)
    return None


async def _save_admin_chat_reply_intent(
    session: AsyncSession,
    admin_id: int,
    invoice_id: str,
) -> None:
    payload = json.dumps(
        {
            "invoice_id": invoice_id.strip(),
            "expires_at": time.time() + ADMIN_CHAT_REPLY_TTL_SECONDS,
        }
    )
    await upsert_system_setting(
        session, f"{ADMIN_CHAT_REPLY_PREFIX}{admin_id}", payload
    )
    for stale_prefix in (_ADMIN_DRAFT_EDIT_PREFIX, _ADMIN_MANUAL_CODE_PREFIX):
        stale = await session.get(SystemSetting, f"{stale_prefix}{admin_id}")
        if stale is not None:
            await session.delete(stale)


async def _load_admin_chat_reply_intent(
    session: AsyncSession,
    admin_id: Optional[int],
) -> Optional[str]:
    if admin_id is None:
        return None
    row = await session.get(SystemSetting, f"{ADMIN_CHAT_REPLY_PREFIX}{admin_id}")
    if row is None or not row.value:
        return None
    try:
        data = json.loads(row.value)
        expires_at = float(data.get("expires_at") or 0.0)
        invoice_id = str(data.get("invoice_id") or "").strip()
    except Exception:
        await session.delete(row)
        return None
    if expires_at < time.time() or not invoice_id:
        await session.delete(row)
        return None
    return invoice_id


async def _clear_admin_chat_reply_intent(
    session: AsyncSession,
    admin_id: Optional[int],
) -> None:
    if admin_id is None:
        return
    row = await session.get(SystemSetting, f"{ADMIN_CHAT_REPLY_PREFIX}{admin_id}")
    if row is not None:
        await session.delete(row)


async def _send_digiseller_chat_reply(
    invoice_id: str,
    chat_message: str,
    *,
    session_factory: SessionFactory,
    digiseller_client: Optional[DigisellerClient] = None,
) -> tuple[bool, str]:
    clean_inv = invoice_id.strip()
    clean_msg = chat_message.strip()
    try:
        async with _resolve_digiseller_client(
            digiseller_client, session_factory
        ) as client:
            await client.reply_to_chat(clean_inv, clean_msg)
    except Exception as exc:
        logger.error(
            "Failed sending Digiseller order chat message to invoice={}: {}",
            clean_inv,
            exc,
        )
        return (
            False,
            f"❌ Failed to send Digiseller order chat message for Invoice {clean_inv}: {exc}",
        )

    dry_note = " [DRY_RUN]" if settings.DRY_RUN else ""
    return (
        True,
        f"✅ Sent message to Digiseller order chat{dry_note} | تم إرسال الرسالة لشات الطلب\n"
        f"• Invoice ID: {clean_inv}\n"
        f"• Message: {clean_msg}",
    )


async def cmd_chat(
    message: Message,
    command: Optional[CommandObject] = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """/chat <invoice_id> <message>: send a message directly to a buyer's Digiseller order chat."""
    raw_args = (command.args if command is not None else None) or ""
    if not raw_args and message.text:
        parts_raw = message.text.split(None, 1)
        raw_args = parts_raw[1] if len(parts_raw) > 1 else ""
    tokens = raw_args.strip().split(None, 1)
    if len(tokens) < 2 or not tokens[0].strip() or not tokens[1].strip():
        await message.answer(
            "Usage: /chat <invoice_id> <message>\n"
            "Example: /chat 99887766 Hello! Please check your Microsoft account.\n"
            "الاستخدام: /chat <رقم_الفاتورة> <الرسالة>"
        )
        return

    invoice_id, chat_text = tokens[0].strip(), tokens[1].strip()
    sf = _resolve_session_factory(session_factory)
    _, reply_text = await _send_digiseller_chat_reply(
        invoice_id,
        chat_text,
        session_factory=sf,
        digiseller_client=digiseller_client,
    )
    await message.answer(reply_text)


async def cb_manual_done(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """Handle [✅ تم التسليم يدوياً (بدون إرسال رسالة)] (manual_done:{order_id})."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot=bot)
    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid order ID.", show_alert=True)
        return

    order_id = int(raw)
    if state is not None:
        await state.clear()

    sf = _resolve_session_factory(session_factory)
    actor_uid = _extract_admin_actor_uid(callback)

    try:
        async with sf() as session:
            async with _resolve_digiseller_client(digiseller_client, sf) as client:
                delivered = await complete_manual_order_without_chat(
                    session,
                    order_id,
                    client,
                    bot_obj,
                    chat_id=target_chat,
                )
            if actor_uid is not None:
                stale = await session.get(
                    SystemSetting, f"{_ADMIN_MANUAL_CODE_PREFIX}{actor_uid}"
                )
                if stale is not None:
                    await session.delete(stale)
            await session.flush()
    except (OrderNotFoundError, OrderAlreadyProcessedError, Exception) as exc:
        logger.error("manual_done failed for Order #{}: {}", order_id, exc)
        await _answer_callback_safe(callback, bot_obj, str(exc)[:180], show_alert=True)
        await _send_wizard_message(
            target_msg,
            f"❌ Failed to mark Order #{order_id} delivered: {exc}",
            bot=bot_obj,
            chat_id=target_chat,
        )
        return

    if delivered:
        await _answer_callback_safe(callback, bot_obj, f"✅ Order #{order_id} delivered")
    else:
        await _answer_callback_safe(callback, bot_obj, f"Already delivered (#{order_id})")
        await _send_wizard_message(
            target_msg,
            f"ℹ️ Order #{order_id} is already delivered; no duplicate changes made.",
            bot=bot_obj,
            chat_id=target_chat,
        )


async def cb_send_family_offer(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> None:
    """Handle [👨👩👧 إرسال عرض Family للعميل] (send_family_offer:{order_id})."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot=bot)
    raw = (
        (callback.data or "").split(":", 1)[1].strip()
        if callback.data and ":" in callback.data
        else ""
    )
    if not raw.isdigit() or int(raw) <= 0:
        await _answer_callback_safe(callback, bot_obj, "Invalid order ID.", show_alert=True)
        return

    order_id = int(raw)
    if state is not None:
        await state.clear()

    sf = _resolve_session_factory(session_factory)
    try:
        async with sf() as session:
            async with _resolve_digiseller_client(digiseller_client, sf) as client:
                await send_family_delivery_offer(
                    session,
                    order_id,
                    client,
                    bot_obj,
                    chat_id=target_chat,
                )
    except (OrderNotFoundError, OrderAlreadyProcessedError, PanicStopError, Exception) as exc:
        logger.error("send_family_offer failed for Order #{}: {}", order_id, exc)
        await _answer_callback_safe(callback, bot_obj, str(exc)[:180], show_alert=True)
        await _send_wizard_message(
            target_msg,
            f"❌ Failed to send Family delivery offer for Order #{order_id}: {exc}",
            bot=bot_obj,
            chat_id=target_chat,
        )
        return

    await _answer_callback_safe(callback, bot_obj, f"✅ Family offer sent (#{order_id})")


async def cb_order_chat(
    callback: CallbackQuery,
    state: Optional[FSMContext] = None,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
) -> None:
    """Handle [💬 رسالة للعميل في الشات] (order_chat:{invoice_id}) inline callback."""
    bot_obj, target_msg, target_chat = _callback_context(callback, bot=bot)
    raw = callback.data or ""
    invoice_id = raw[len("order_chat:") :].strip() if raw.startswith("order_chat:") else ""
    if not invoice_id:
        await _answer_callback_safe(callback, bot_obj, "Invalid invoice ID.", show_alert=True)
        return

    if state is not None:
        await state.clear()

    actor_uid = _extract_admin_actor_uid(callback)
    if actor_uid is not None:
        sf = _resolve_session_factory(session_factory)
        async with sf() as session:
            await _save_admin_chat_reply_intent(session, actor_uid, invoice_id)
            await session.flush()

    await _answer_callback_safe(callback, bot_obj, f"Chat reply ready (#{invoice_id})")
    await _send_wizard_message(
        target_msg,
        f"💬 Reply to Buyer in Digiseller Chat | الرد على العميل في الشات\n\n"
        f"• Invoice ID: {invoice_id}\n"
        "👉 Send your message text now (active for 30 min), or send /cancel to abort:\n"
        "أرسل نص الرسالة الآن ليتم إرساله لشات الطلب على Digiseller (أو /cancel للإلغاء):",
        bot=bot_obj,
        chat_id=target_chat,
    )


async def fsm_admin_chat_reply_fallback(
    message: Message,
    state: Optional[FSMContext] = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
) -> Any:
    """Send admin text message to Digiseller order chat when ``ADMIN_CHAT_REPLY:{admin_id}`` is pending."""
    sf = _resolve_session_factory(session_factory)
    actor_uid = _extract_admin_actor_uid(message)
    async with sf() as session:
        invoice_id = await _load_admin_chat_reply_intent(session, actor_uid)
        await session.flush()

    if invoice_id is None:
        return UNHANDLED

    if not message.text or not message.text.strip():
        await message.answer("❌ Please send the message as text (or /cancel).")
        return None

    ok, reply_text = await _send_digiseller_chat_reply(
        invoice_id,
        message.text.strip(),
        session_factory=sf,
        digiseller_client=digiseller_client,
    )
    if ok:
        if state is not None:
            await state.clear()
        async with sf() as session:
            await _clear_admin_chat_reply_intent(session, actor_uid)
            await session.flush()
    else:
        reply_text += f"\n👉 Retry your message, run /chat {invoice_id} <message>, or send /cancel."

    await message.answer(reply_text)
    return None


# ------------------------------------------------------------------ #
#  Router Builder                                                      #
# ------------------------------------------------------------------ #


async def cmd_fix_categories(
    message: Message,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """
    /fix_categories: Run a non-mutating Plati category audit against Competitor Consensus
    and attach an inline [🔧 إصلاح الكل الآن] apply button.
    """
    from scripts.fix_categories import (
        format_telegram_audit_summary,
        run_fix_categories_audit,
    )

    sf = _resolve_session_factory(session_factory)
    try:
        async with sf() as session:
            async with _resolve_digiseller_client(digiseller_client, sf) as client:
                report = await run_fix_categories_audit(
                    session,
                    digiseller_client=client,
                    http_client=http_client,
                    apply=False,
                    also_sync_repricer=False,
                )
    except Exception as exc:
        logger.exception("/fix_categories failed: {}", exc)
        await message.answer(f"❌ Category audit failed: {exc}")
        return

    summary_text = format_telegram_audit_summary(report)
    markup = (
        InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="🔧 إصلاح الكل الآن",
                        callback_data="fix_categories_apply",
                    )
                ]
            ]
        )
        if report.mismatch_count > 0 or report.total_scanned > 0
        else None
    )
    await message.answer(summary_text, reply_markup=markup)


async def cb_fix_categories_apply(
    callback: CallbackQuery,
    bot: Any = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> None:
    """Handle [🔧 إصلاح الكل الآن] (fix_categories_apply) inline callback."""
    from scripts.fix_categories import (
        format_telegram_audit_summary,
        run_fix_categories_audit,
    )

    try:
        await callback.answer("Fixing categories & syncing repricer...")
    except Exception:
        pass

    sf = _resolve_session_factory(session_factory)
    try:
        async with sf() as session:
            async with _resolve_digiseller_client(digiseller_client, sf) as client:
                report = await run_fix_categories_audit(
                    session,
                    digiseller_client=client,
                    http_client=http_client,
                    apply=True,
                    also_sync_repricer=True,
                )
        reply_text = format_telegram_audit_summary(report)
    except Exception as exc:
        logger.exception("fix_categories_apply callback failed: {}", exc)
        reply_text = f"❌ Category fix failed: {exc}"

    if callback.message is not None:
        await callback.message.answer(reply_text)
    elif bot is not None and callback.from_user is not None:
        await bot.send_message(callback.from_user.id, reply_text)


def build_admin_router(admin_id: Optional[int] = None) -> Router:
    """Create a fresh Router with all admin command and FSM handlers bound."""
    router = Router(name="admin_commands")
    admin_filter = AdminOnlyFilter(admin_id=admin_id)
    router.message.filter(admin_filter)
    router.callback_query.filter(admin_filter)

    # Register slash commands first so commands like /cancel work inside FSM states.
    router.message.register(cmd_start_or_help, Command("start", "help"))
    router.message.register(cmd_cancel, Command("cancel"))
    router.message.register(cmd_status, Command("status"))
    router.message.register(cmd_accounts, Command("accounts"))
    router.message.register(cmd_add_acc, Command("add_acc"))
    router.message.register(cmd_import_accs, Command("import_accs"))
    router.message.register(cmd_add_steam_keys, Command("add_steam_keys"))
    router.message.register(cmd_update_rate, Command("update_rate"))
    router.message.register(cmd_update_balance, Command("update_balance"))
    router.message.register(cmd_refill_plan, Command("refill_plan"))
    router.message.register(cmd_retire_acc, Command("retire_acc"))
    router.message.register(cmd_scan, Command("scan"))
    router.message.register(cmd_check, Command("check"))
    router.message.register(cmd_listings, Command("listings"))
    router.message.register(cmd_unpause, Command("unpause"))
    router.message.register(cmd_unpause_all, Command("unpause_all"))
    router.message.register(cmd_set_floor, Command("set_floor"))
    router.message.register(cmd_set_stock, Command("set_stock"))
    router.message.register(cmd_pin_comp, Command("pin_comp"))
    router.message.register(cmd_exclude_comp, Command("exclude_comp"))
    router.message.register(cmd_auto_sync, Command("auto_sync"))
    router.message.register(cmd_unignore, Command("unignore"))
    router.message.register(cmd_ignore_partner, Command("ignore_partner"))
    router.message.register(cmd_sync_listings, Command("sync_listings"))
    router.message.register(cmd_link, Command("link"))
    router.message.register(cmd_reprice, Command("reprice"))
    router.message.register(cmd_fix_categories, Command("fix_categories"))
    router.message.register(cmd_reprice_off, Command("reprice_off"))
    router.message.register(cmd_reprice_on, Command("reprice_on"))
    router.message.register(cmd_chat, Command("chat"))
    router.message.register(cmd_panic_stop, Command("panic_stop"))
    router.message.register(cmd_resume, Command("resume"))

    # FSM state handlers (ignore slash-prefixed commands just in case)
    non_cmd = ~F.text.startswith("/")
    router.message.register(fsm_add_acc_email, StateFilter(AddAccountStates.email), non_cmd)
    router.message.register(fsm_add_acc_password, StateFilter(AddAccountStates.password), non_cmd)
    router.message.register(fsm_add_acc_totp, StateFilter(AddAccountStates.totp_secret), non_cmd)
    router.message.register(fsm_add_acc_proxy, StateFilter(AddAccountStates.proxy_url), non_cmd)
    router.message.register(fsm_add_acc_balance, StateFilter(AddAccountStates.balance_usd), non_cmd)
    router.message.register(fsm_add_acc_rate, StateFilter(AddAccountStates.funding_rate), non_cmd)
    router.message.register(
        fsm_import_accs_lines,
        StateFilter(ImportAccountsStates.waiting_for_lines),
        non_cmd,
    )
    router.message.register(
        fsm_add_steam_keys,
        StateFilter(AddSteamKeysStates.waiting_for_keys),
        non_cmd,
    )
    router.message.register(
        fsm_autosync_manual_target,
        StateFilter(ManualLinkStates.waiting_for_target),
        non_cmd,
    )
    router.message.register(
        fsm_admin_chat_reply_fallback,
        StateFilter(None),
        non_cmd,
    )
    router.callback_query.register(cb_add_acc_skip, F.data.startswith("add_acc_skip:"))
    router.callback_query.register(cb_pause_listing, F.data.startswith("pause_listing:"))
    router.callback_query.register(cb_unpause_listing, F.data.startswith("unpause_listing:"))
    router.callback_query.register(cb_reprice_exclude, F.data.startswith("reprice_exclude:"))
    router.callback_query.register(cb_reprice_pin, F.data.startswith("reprice_pin:"))
    router.callback_query.register(cb_autosync_track, F.data.startswith("autosync_track:"))
    router.callback_query.register(cb_autosync_ignore, F.data.startswith("autosync_ignore:"))
    router.callback_query.register(cb_autosync_unignore, F.data.startswith("autosync_unignore:"))
    router.callback_query.register(cb_autosync_manual, F.data.startswith("autosync_manual:"))
    router.callback_query.register(cb_autosync_review, F.data.startswith("autosync_review:"))
    router.callback_query.register(cb_order_chat, F.data.startswith("order_chat:"))
    router.callback_query.register(cb_manual_done, F.data.startswith("manual_done:"))
    router.callback_query.register(
        cb_send_family_offer, F.data.startswith("send_family_offer:")
    )
    router.callback_query.register(cb_fix_categories_apply, F.data == "fix_categories_apply")

    return router
