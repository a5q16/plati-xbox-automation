"""
tests/test_fulfillment_portal.py
================================
Unit & integration tests for Module D (FastAPI + Jinja2 Fulfillment Portal),
Automatic Chat Redirect Worker, Steam Key Management (/add_steam_keys),
and unified runner importability.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram.methods import AnswerCallbackQuery, SendMessage
from aiogram.types import Chat, InlineKeyboardMarkup, Message, Update, User
from cryptography.fernet import Fernet
from httpx import ASGITransport
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.config import settings
from src.core.exceptions import DigisellerPaymentUnverifiedError
from src.db.models import (
    Base,
    DigisellerListing,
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
from src.modules.fulfillment_portal.main import create_app
from src.modules.ms_gifter_worker.account_parser import (
    encrypt_account_credentials,
    parse_account_line,
)
from src.modules.ms_gifter_worker.assisted_fulfillment import (
    MANUAL_DELIVERED_IN_CHAT,
    complete_order_delivery,
)
from src.modules.ms_gifter_worker.outlook_oauth import DRY_RUN_XBOX_GIFT_CODE
from src.modules.telegram_bot.bot import create_bot_and_dispatcher
from src.modules.telegram_bot.scheduler import BotScheduler

ADMIN_ID = 987654321
TEST_BOT_TOKEN = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"


class RecordingBot:
    """Minimal Bot double capturing messages sent by Telegram handlers & dispatch."""

    def __init__(self, bot_id: int = 123456) -> None:
        self.id = bot_id
        self.sent_messages: list[str] = []
        self.sent_payloads: list[dict[str, Any]] = []
        self.answered_callbacks: list[str | None] = []
        self.session = MagicMock()
        self.session.close = AsyncMock()

    async def send_message(
        self,
        chat_id: int,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        parse_mode: str | None = None,
        **_: Any,
    ) -> MagicMock:
        self.sent_messages.append(text)
        self.sent_payloads.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_markup": reply_markup,
                "parse_mode": parse_mode,
            }
        )
        return MagicMock()

    async def __call__(self, method: object, request_timeout: object = None) -> MagicMock:
        if isinstance(method, SendMessage):
            self.sent_messages.append(method.text)
            self.sent_payloads.append(
                {
                    "chat_id": int(method.chat_id),
                    "text": method.text,
                    "reply_markup": method.reply_markup,
                    "parse_mode": method.parse_mode,
                }
            )
        elif isinstance(method, AnswerCallbackQuery):
            self.answered_callbacks.append(method.text)
        return MagicMock()


def make_message_update(
    text: str,
    *,
    user_id: int = ADMIN_ID,
    update_id: int = 1,
    message_id: int = 10,
) -> Update:
    return Update(
        update_id=update_id,
        message=Message(
            message_id=message_id,
            date=1700000000,
            chat=Chat(id=user_id, type="private"),
            from_user=User(id=user_id, is_bot=False, first_name="Admin"),
            text=text,
        ),
    )


@pytest.fixture
async def db_setup():
    """Fresh in-memory async SQLite DB + transactional session factory."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )

    @asynccontextmanager
    async def _session_ctx() -> AsyncGenerator[AsyncSession, None]:
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    try:
        yield _session_ctx
    finally:
        await engine.dispose()


@pytest.fixture
def configured_settings(monkeypatch: pytest.MonkeyPatch) -> bytes:
    fernet_key = Fernet.generate_key()
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", TEST_BOT_TOKEN)
    monkeypatch.setattr(settings, "ENCRYPTION_KEY", fernet_key.decode("ascii"))
    monkeypatch.setattr(settings, "PORTAL_BASE_URL", "https://portal.example.com")
    monkeypatch.setattr(settings, "DRY_RUN", True)
    return fernet_key


async def _seed_catalog_and_account(db_setup, fernet_key: bytes) -> tuple[int, int]:
    async with db_setup() as session:
        game = XboxGame(
            product_id="9NBLGGH537BL",
            title="Elden Ring",
            edition="Standard",
            us_list_price_usd=59.99,
            us_sale_price_usd=29.99,
            is_on_sale=True,
        )
        session.add(game)
        await session.flush()

        listing = DigisellerListing(
            digiseller_product_id=777001,
            xbox_product_id="9NBLGGH537BL",
            current_price_usd=39.99,
            is_active=True,
        )
        parsed = parse_account_line(
            "portalacc@outlook.com|PortalPass!1|RT_PORTAL|CID_PORTAL|"
            "socks5://u:p@10.0.0.50:1080|200.00|0.85"
        )
        enc_pw, enc_sec = encrypt_account_credentials(parsed, key=fernet_key)
        account = MSAccount(
            email=parsed.email,
            encrypted_password=enc_pw,
            encrypted_totp_secret=enc_sec,
            proxy_url=parsed.proxy_url or "socks5://u:p@10.0.0.50:1080",
            balance_usd=200.00,
            funding_rate=0.85,
            status=MSAccountStatus.active.value,
        )
        session.add_all([listing, account])
        await session.flush()
        return listing.digiseller_product_id, account.id


# ------------------------------------------------------------------ #
#  1. /health & /redeem HTML Security / Bilingual Tests               #
# ------------------------------------------------------------------ #


async def test_health_endpoint_reports_dry_run_and_panic_stop(
    db_setup, configured_settings: bytes
):
    app = create_app(session_factory=db_setup)
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp1 = await client.get("/health")
        assert resp1.status_code == 200
        assert resp1.json() == {"status": "ok", "dry_run": True, "panic_stop": False}

        async with db_setup() as session:
            session.add(SystemSetting(key="PANIC_STOP", value="true"))

        resp2 = await client.get("/health")
        assert resp2.status_code == 200
        assert resp2.json() == {"status": "ok", "dry_run": True, "panic_stop": True}


async def test_redeem_html_bilingual_and_never_leaks_key_in_source(
    db_setup, configured_settings: bytes
):
    await _seed_catalog_and_account(db_setup, configured_settings)

    secret_xbox_key = "ZXCVB-12345-ASDFG-67890-QWERT"
    secret_bonus_key = "STEAM-BONUS-99999"
    async with db_setup() as session:
        bonus = SteamBonusKey(key_value=secret_bonus_key, is_used=True)
        session.add(bonus)
        await session.flush()
        order = Order(
            invoice_id="INV-HTML-1",
            unique_code="UNIQUECODE123456",
            digiseller_product_id=777001,
            xbox_product_id="9NBLGGH537BL",
            sell_price_usd=39.99,
            delivered_xbox_key=secret_xbox_key,
            bonus_steam_key_id=bonus.id,
            status=OrderStatus.delivered.value,
        )
        session.add(order)

    app = create_app(session_factory=db_setup)
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # With uniquecode: bilingual RU/EN HTML, dynamic JS polling, NO key in raw HTML,
        # NO Steam Bonus Key card, direct Digiseller Chat & Feedback buttons present
        resp = await client.get("/redeem?uniquecode=UNIQUECODE123456")
        assert resp.status_code == 200
        html_body = resp.text
        assert "Русский" in html_body and "English" in html_body
        assert "/api/order-status" in html_body
        assert "https://digiseller.me/info/buy.asp?id_i=INV-HTML-1" in html_body
        assert "Open Order Chat on Digiseller" in html_body
        assert "Открыть чат с продавцом (Digiseller)" in html_body
        assert "Leave Feedback on Digiseller" in html_body
        assert "Оставить отзыв на Digiseller" in html_body
        assert "Digiseller order chat" in html_body
        assert "/api/claim-bonus" not in html_body
        assert "Complimentary Bonus Steam Key" not in html_body
        assert "temporarily out of stock" not in html_body.lower()
        assert "бонусный ключ steam" not in html_body.lower()
        assert "бонусный steam-ключ" not in html_body.lower()
        assert "положительный отзыв" not in html_body.lower()
        assert "positive review" not in html_body.lower()
        assert "honest review" in html_body.lower()
        assert "честный отзыв" in html_body.lower()
        assert secret_xbox_key not in html_body
        assert secret_bonus_key not in html_body

        # Without uniquecode: renders manual code form
        resp_empty = await client.get("/redeem")
        assert resp_empty.status_code == 200
        assert 'name="uniquecode"' in resp_empty.text
        assert "<form" in resp_empty.text


# ------------------------------------------------------------------ #
#  2. /api/order-status Payment Verify, Idempotency & Assisted Dispatch#
# ------------------------------------------------------------------ #


async def test_api_order_status_rejects_unpaid_and_dispatches_idempotently(
    db_setup, monkeypatch: pytest.MonkeyPatch, configured_settings: bytes
):
    digi_pid, acc_id = await _seed_catalog_and_account(db_setup, configured_settings)
    monkeypatch.setattr(settings, "DRY_RUN", False)

    bot = RecordingBot()
    digiseller = MagicMock()

    async def _verify(code: str, **_kw: Any) -> dict[str, Any]:
        if code == "UNPAIDCODE000000":
            raise DigisellerPaymentUnverifiedError("Unpaid order")
        if code == "PAIDCODE12345678":
            return {"retval": 0, "paid": 1, "id_goods": digi_pid, "inv": "INV-PAID-1"}
        raise AssertionError(f"Unexpected code: {code}")

    digiseller.verify_unique_code = AsyncMock(side_effect=_verify)
    digiseller.reply_to_chat = AsyncMock()

    app = create_app(
        session_factory=db_setup,
        digiseller_client=digiseller,
        bot=bot,
    )

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # Unpaid unique_code -> HTTP 402
        bad = await client.get("/api/order-status?uniquecode=UNPAIDCODE000000")
        assert bad.status_code == 402
        assert bad.json()["status"] == "unverified"

        # Valid paid unique_code -> creates Order, calls dispatch_assisted_order once
        first = await client.get("/api/order-status?uniquecode=PAIDCODE12345678")
        assert first.status_code == 200
        first_data = first.json()
        assert first_data["status"] == "processing"
        assert first_data["invoice_id"] == "INV-PAID-1"
        assert (
            first_data["digiseller_order_url"]
            == "https://digiseller.me/info/buy.asp?id_i=INV-PAID-1"
        )
        assert first_data["game_title"] == "Elden Ring"
        assert "message_ru" in first_data and "message_en" in first_data

        # Repeat request -> strict idempotency: no duplicate Order, no 2nd verify/dispatch
        second = await client.get("/api/order-status?uniquecode=PAIDCODE12345678")
        assert second.status_code == 200
        assert second.json()["status"] == "processing"

    assert digiseller.verify_unique_code.await_count == 2  # UNPAID + first PAID only
    assert len(bot.sent_payloads) == 1  # Admin Fulfillment Card sent once
    assert "portalacc@outlook.com" in bot.sent_payloads[0]["text"]

    async with db_setup() as session:
        orders = (await session.scalars(select(Order))).all()
        assert len(orders) == 1
        assert orders[0].assigned_ms_account_id == acc_id
        # Simulate admin completing order delivery via Module E
        await complete_order_delivery(
            session,
            orders[0].id,
            "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE",
            digiseller,
            bot,
        )

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        delivered_resp = await client.get("/api/order-status?uniquecode=PAIDCODE12345678")
        assert delivered_resp.status_code == 200
        assert delivered_resp.json() == {
            "status": "delivered",
            "order_id": 1,
            "invoice_id": "INV-PAID-1",
            "digiseller_order_url": "https://digiseller.me/info/buy.asp?id_i=INV-PAID-1",
            "game_title": "Elden Ring",
            "xbox_key": "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE",
            "bonus_claimed": False,
            "bonus_key": None,
            "dry_run": False,
        }


async def test_api_order_status_dry_run_returns_simulated_delivered_state(
    db_setup, configured_settings: bytes
):
    digi_pid, _ = await _seed_catalog_and_account(db_setup, configured_settings)
    digiseller = MagicMock()
    digiseller.verify_unique_code = AsyncMock(
        return_value={"retval": 0, "paid": 1, "id_goods": digi_pid, "inv": "INV-DRY-1"}
    )

    app = create_app(session_factory=db_setup, digiseller_client=digiseller)
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp = await client.get("/api/order-status?uniquecode=DRYCODE123456789")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "delivered"
        assert body["dry_run"] is True
        assert body["xbox_key"] == DRY_RUN_XBOX_GIFT_CODE


# ------------------------------------------------------------------ #
#  3. /api/claim-bonus Strict 1-Key-Per-Order (No Review Gating)      #
# ------------------------------------------------------------------ #


async def test_claim_bonus_without_review_gating_and_is_idempotent(
    db_setup, configured_settings: bytes
):
    await _seed_catalog_and_account(db_setup, configured_settings)

    async with db_setup() as session:
        session.add_all(
            [
                Order(
                    invoice_id="INV-BON-UNPAID",
                    unique_code="UNDELIVEREDCODE1",
                    digiseller_product_id=777001,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    status=OrderStatus.processing.value,
                ),
                Order(
                    invoice_id="INV-BON-1",
                    unique_code="BONUSTESTCODE123",
                    digiseller_product_id=777001,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    delivered_xbox_key="11111-22222-33333-44444-55555",
                    status=OrderStatus.delivered.value,
                ),
                SteamBonusKey(key_value="STEAM-11111-AAAAA", is_used=False),
                SteamBonusKey(key_value="STEAM-22222-BBBBB", is_used=False),
            ]
        )

    digiseller = MagicMock()
    digiseller.check_positive_review = AsyncMock(
        side_effect=AssertionError("check_positive_review must not be called")
    )

    app = create_app(session_factory=db_setup, digiseller_client=digiseller)
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # 1. Undelivered order cannot claim a bonus key yet
        r0 = await client.post("/api/claim-bonus", json={"uniquecode": "UNDELIVEREDCODE1"})
        assert r0.status_code == 409
        assert r0.json()["status"] == "order_not_delivered"

        # 2. Delivered order immediately claims exactly 1 unused SteamBonusKey with NO review gating
        r1 = await client.post("/api/claim-bonus", json={"uniquecode": "BONUSTESTCODE123"})
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["status"] == "claimed"
        assert d1["already_claimed"] is False
        assert d1["bonus_key"] == "STEAM-11111-AAAAA"
        assert "honest review" in d1["message_en"].lower()
        assert "positive review" not in d1["message_en"].lower()
        assert "положительный отзыв" not in d1["message_ru"].lower()

        # 3. Repeat request returns the exact same Steam key idempotently
        r2 = await client.post("/api/claim-bonus", json={"uniquecode": "BONUSTESTCODE123"})
        assert r2.status_code == 200
        d2 = r2.json()
        assert d2["status"] == "claimed"
        assert d2["already_claimed"] is True
        assert d2["bonus_key"] == "STEAM-11111-AAAAA"

    digiseller.check_positive_review.assert_not_awaited()

    async with db_setup() as session:
        keys = (
            await session.scalars(select(SteamBonusKey).order_by(SteamBonusKey.id.asc()))
        ).all()
        assert keys[0].is_used is True
        assert keys[0].assigned_order_id == 2
        assert keys[1].is_used is False
        assert keys[1].assigned_order_id is None


# ------------------------------------------------------------------ #
#  4. /add_steam_keys, /status Stock, & 2m Chat Redirect Worker        #
# ------------------------------------------------------------------ #


async def test_add_steam_keys_and_status_stock_reporting(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    # Inline paste with duplicate inside batch
    await dp.feed_update(
        bot,
        make_message_update(
            "/add_steam_keys\nSTM-AAA-111\nSTM-BBB-222\nSTM-AAA-111",
            update_id=1,
        ),  # type: ignore[arg-type]
    )
    reply1 = bot.sent_messages[-1]
    assert "Added | تمت إضافة: 2" in reply1
    assert "Skipped (duplicates/invalid) | مكرر/مرفوض: 1" in reply1
    assert "Available stock | المتاح حالياً: 2" in reply1

    # Interactive FSM paste with DB duplicate + 1 new key
    await dp.feed_update(bot, make_message_update("/add_steam_keys", update_id=2))  # type: ignore[arg-type]
    assert "Paste one Steam key per line" in bot.sent_messages[-1]

    await dp.feed_update(
        bot,
        make_message_update("STM-BBB-222\nSTM-CCC-333", update_id=3),  # type: ignore[arg-type]
    )
    reply2 = bot.sent_messages[-1]
    assert "Added | تمت إضافة: 1" in reply2
    assert "Skipped (duplicates/invalid) | مكرر/مرفوض: 1" in reply2
    assert "Available stock | المتاح حالياً: 3" in reply2

    # /status reports remaining Steam key stock
    await dp.feed_update(bot, make_message_update("/status", update_id=4))  # type: ignore[arg-type]
    status_text = bot.sent_messages[-1]
    assert "Available stock: 3 (total: 3)" in status_text


async def test_chat_redirect_worker_welcomes_new_sales_once(
    db_setup, configured_settings: bytes
):
    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.get_recent_sales = AsyncMock(
        return_value={
            "retval": 0,
            "rows": [
                {"invoice_id": "INV-SALE-1", "unique_code": "UC_SALE_1", "returned": 0},
                {"invoice_id": "INV-SALE-2", "unique_code": "UC_SALE_2", "returned": 0},
                {"invoice_id": "INV-RET-3", "unique_code": "UC_RET_3", "returned": 1},
            ],
        }
    )
    digiseller.reply_to_chat = AsyncMock()

    scheduler = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )
    job_ids = {job.id for job in scheduler.scheduler.get_jobs()}
    assert BotScheduler.JOB_CHAT_REDIRECT_ID in job_ids

    res1 = await scheduler.run_chat_redirect_worker()
    assert res1["welcomed"] == 2
    assert digiseller.reply_to_chat.await_count == 2

    first_call_inv, first_call_msg = digiseller.reply_to_chat.await_args_list[0].args
    assert first_call_inv == "INV-SALE-1"
    assert "https://portal.example.com/redeem?uniquecode=UC_SALE_1" in first_call_msg
    assert "Спасибо за покупку" in first_call_msg
    assert "Thank you for your purchase" in first_call_msg

    # Second cycle skips already-welcomed invoices (even with a fresh BotScheduler instance!)
    scheduler2 = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )
    res2 = await scheduler2.run_chat_redirect_worker()
    assert res2["welcomed"] == 0
    assert digiseller.reply_to_chat.await_count == 2


def test_unified_runner_module_imports():
    import src.main as unified_main
    from fastapi import FastAPI

    assert callable(unified_main.run_platform)
    assert callable(unified_main.main)
    assert isinstance(unified_main.app, FastAPI)
    assert unified_main.app.state.serverless_scan_limit == 3


# ------------------------------------------------------------------ #
#  5. Serverless Webhook, Setup-Webhook & External Cron Endpoints      #
# ------------------------------------------------------------------ #


async def test_telegram_webhook_and_setup_webhook_endpoints(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(settings, "CRON_SECRET", "super-secret-cron-token")
    monkeypatch.setattr(settings, "PORTAL_BASE_URL", "https://plati-bot.vercel.app")

    bot = RecordingBot()
    bot.set_webhook = AsyncMock(return_value=True)
    app = create_app(session_factory=db_setup, bot=bot)

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # 1. GET /api/setup-webhook rejects wrong secret
        bad_setup = await client.get("/api/setup-webhook?secret=wrong")
        assert bad_setup.status_code == 401
        bot.set_webhook.assert_not_awaited()

        # 2. GET /api/setup-webhook registers Telegram webhook with secret_token=CRON_SECRET
        ok_setup = await client.get("/api/setup-webhook?secret=super-secret-cron-token")
        assert ok_setup.status_code == 200
        assert ok_setup.json() == {
            "ok": True,
            "webhook_url": "https://plati-bot.vercel.app/api/telegram/webhook",
        }
        bot.set_webhook.assert_awaited_once_with(
            "https://plati-bot.vercel.app/api/telegram/webhook",
            secret_token="super-secret-cron-token",
        )

        # 3. POST /api/telegram/webhook rejects missing/wrong X-Telegram-Bot-Api-Secret-Token
        update_payload = {
            "update_id": 1001,
            "message": {
                "message_id": 11,
                "date": 1700000000,
                "chat": {"id": ADMIN_ID, "type": "private"},
                "from": {"id": ADMIN_ID, "is_bot": False, "first_name": "Admin"},
                "text": "/status",
            },
        }
        bad_hook = await client.post("/api/telegram/webhook", json=update_payload)
        assert bad_hook.status_code == 401
        assert bot.sent_messages == []

        # 4. Valid secret header feeds update to dp.feed_update and executes /status
        ok_hook = await client.post(
            "/api/telegram/webhook",
            json=update_payload,
            headers={"X-Telegram-Bot-Api-Secret-Token": "super-secret-cron-token"},
        )
        assert ok_hook.status_code == 200
        assert ok_hook.json() == {"ok": True}
        assert len(bot.sent_messages) == 1
        assert "System Status" in bot.sent_messages[0]


async def test_cron_fast_and_cron_scan_endpoints(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal
    from src.core.schemas import CompetitorListing
    from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
    from src.modules.market_scanner.scanner_service import ScanResult, ScannerService

    monkeypatch.setattr(settings, "CRON_SECRET", "cron-secret-xyz")
    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)

    now_utc = datetime.now(tz=timezone.utc)
    async with db_setup() as session:
        session.add_all(
            [
                XboxGame(
                    product_id="9NFAST000001",
                    title="Fast Cron Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NFAST000002",
                    title="Expensive Low Balance Game",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=55.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NSCANCRON01",
                    title="Scanned Deal Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=19.99,
                    is_on_sale=True,
                ),
            ]
        )
        await session.flush()

        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=880001,
                    xbox_product_id="9NFAST000001",
                    current_price_usd=30.00,
                    is_active=True,
                ),
                DigisellerListing(
                    digiseller_product_id=880002,
                    xbox_product_id="9NFAST000002",
                    current_price_usd=62.00,
                    is_active=True,
                ),
            ]
        )

        parsed = parse_account_line(
            "cronacc@outlook.com|Pass!123|RT_CRON|CID_CRON|socks5://u:p@10.0.0.77:1080|25.00|0.85"
        )
        enc_pw, enc_sec = encrypt_account_credentials(parsed, key=configured_settings)
        session.add(
            MSAccount(
                email=parsed.email,
                encrypted_password=enc_pw,
                encrypted_totp_secret=enc_sec,
                proxy_url=parsed.proxy_url or "socks5://u:p@10.0.0.77:1080",
                balance_usd=25.00,
                funding_rate=0.85,
                gifts_sent_24h=3,
                gifts_sent_14d=3,
                last_gift_at=now_utc - timedelta(hours=25),  # eligible for 24h quota reset!
                status=MSAccountStatus.active.value,
            )
        )

        opp = MarketOpportunity(
            xbox_product_id="9NSCANCRON01",
            lowest_plati_key_price_usd=29.99,
            competitor_product_id="990001",
            competitor_sales_count=40,
            suggested_sell_price_usd=29.89,
            expected_net_profit_usd=11.40,
            effective_funding_rate=0.85,
            status=OpportunityStatus.pending_approval.value,
        )
        session.add(opp)
        await session.flush()
        opp_id = opp.id

    digiseller = MagicMock()
    digiseller.update_prices_bulk = AsyncMock(return_value=None)
    digiseller.set_product_active = AsyncMock(return_value=None)
    digiseller.get_recent_sales = AsyncMock(
        return_value={"retval": 0, "rows": [{"invoice_id": "INV-CRON-1", "unique_code": "UC-CRON-1", "returned": 0}]}
    )
    digiseller.reply_to_chat = AsyncMock(return_value=None)

    analyzer = MagicMock(spec=PlatiAnalyzer)
    analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=97001,
                title="Fast Cron Game Xbox Key",
                price_usd=Decimal("28.00"),
                sales_count=20,
                seller_id=555555,
                seller_name="RivalCron",
            )
        ]
    )

    async def fake_scan_cycle(session: AsyncSession, **_: Any) -> ScanResult:
        row = await session.get(MarketOpportunity, opp_id)
        assert row is not None
        return ScanResult(games_scanned=5, games_upserted=5, opportunities=[row])

    scanner = MagicMock(spec=ScannerService)
    scanner.run_scan_cycle = AsyncMock(side_effect=fake_scan_cycle)

    bot = RecordingBot()
    app = create_app(
        session_factory=db_setup,
        digiseller_client=digiseller,
        bot=bot,
        plati_analyzer=analyzer,
        scanner_service=scanner,
    )

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # Unauthorized checks
        assert (await client.get("/api/cron/fast")).status_code == 401
        assert (await client.get("/api/cron/scan?secret=bad")).status_code == 401

        # /api/cron/fast via Authorization: Bearer header
        fast_resp = await client.get(
            "/api/cron/fast",
            headers={"Authorization": "Bearer cron-secret-xyz"},
        )
        assert fast_resp.status_code == 200
        fast_data = fast_resp.json()
        assert fast_data["status"] == "ok"
        assert fast_data["reprice"]["updated_count"] >= 1
        assert fast_data["chat_redirect"]["welcomed"] == 1
        assert fast_data["quota_and_low_balance"]["reset_count"] == 1
        assert fast_data["quota_and_low_balance"]["paused_product_ids"] == [880002]

        # /api/cron/scan via ?secret= query param
        scan_resp = await client.get("/api/cron/scan?secret=cron-secret-xyz")
        assert scan_resp.status_code == 200
        scan_data = scan_resp.json()
        assert scan_data["status"] == "ok"
        assert scan_data["games_scanned"] == 5
        assert scan_data["pending_deal_cards"] == 1
        assert "elapsed_seconds" in scan_data
        assert "games_evaluated" in scan_data

    assert any("Scanned Deal Game" in msg for msg in bot.sent_messages)

    async with db_setup() as session:
        acc = await session.scalar(select(MSAccount).where(MSAccount.email == "cronacc@outlook.com"))
        assert acc is not None and acc.gifts_sent_24h == 0
        l_fast = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 880001)
        )
        l_exp = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 880002)
        )
        assert l_fast is not None and l_fast.current_price_usd == pytest.approx(27.98)
        assert l_exp is not None and l_exp.is_active is False


async def test_cron_scan_serverless_limit_and_timeout_telemetry(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    """
    Verify serverless app wiring (``serverless_scan_limit=3``):
      1. ``create_app(..., serverless_scan_limit=3)`` configures ``XboxCatalogClient``
         with ``max_items_per_list=60`` (not 3) and ``ScannerService`` with
         ``max_games_per_cycle=3`` & ``catalog_deals_only=True``.
      2. ``/api/cron/scan`` reports exact ``current_step`` and elapsed seconds on timeout.
    """
    import asyncio
    from src.modules.fulfillment_portal import routes as routes_mod
    from src.modules.market_scanner.scanner_service import ScanProgress

    monkeypatch.setattr(settings, "CRON_SECRET", "cron-secret-xyz")
    monkeypatch.setattr(routes_mod, "DEFAULT_SCAN_TIMEOUT_SECONDS", 0.05)

    captured: dict[str, Any] = {}

    class SlowTelemetryScanner:
        def __init__(self, *, xbox_catalog, plati_analyzer, max_games_per_cycle, catalog_deals_only, catalog_max_items):
            captured["xbox_max_items"] = xbox_catalog._max_items_per_list
            captured["xbox_timeout_s"] = xbox_catalog._http._timeout_s
            captured["xbox_max_retries"] = xbox_catalog._http._max_retries
            captured["max_games_per_cycle"] = max_games_per_cycle
            captured["catalog_deals_only"] = catalog_deals_only
            captured["catalog_max_items"] = catalog_max_items
            self.last_progress: ScanProgress | None = None

        async def run_scan_cycle(self, session, **kwargs):
            prog = ScanProgress()
            prog.start_step("checking_plati:Timeout Test Game")
            self.last_progress = prog
            await asyncio.sleep(0.2)

    monkeypatch.setattr(routes_mod, "ScannerService", SlowTelemetryScanner)

    app = create_app(
        session_factory=db_setup,
        digiseller_client=MagicMock(),
        bot=RecordingBot(),
        serverless_scan_limit=3,
    )

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp = await client.get("/api/cron/scan?secret=cron-secret-xyz")
        assert resp.status_code == 200
        data = resp.json()

    assert captured["xbox_max_items"] == 60
    assert captured["xbox_timeout_s"] == 8.0
    assert captured["xbox_max_retries"] == 1
    assert captured["max_games_per_cycle"] == 3
    assert captured["catalog_deals_only"] is True
    assert captured["catalog_max_items"] == 60

    assert data["status"] == "timeout"
    assert data["current_step"] == "checking_plati:Timeout Test Game"
    assert "checking_plati:Timeout Test Game" in data["detail"]
    assert data["total_elapsed_seconds"] >= 0.0


async def test_cron_fast_sale_expiry_guard_pauses_expiring_and_expired_listings(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    """
    Verify `/api/cron/fast` runs the fast DB Sale Expiry Guard:
      - Listing with `sale_end_at` <= now + SALE_EXPIRY_SHUTOFF_HOURS (3h) is paused.
      - Listing with `sale_end_at` already passed is paused.
      - Listing with `sale_end_at` > 3h away stays active and runs through repricer normally.
      - Admin receives urgent Telegram alerts for each paused listing.
    """
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal
    from src.core.schemas import CompetitorListing
    from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer

    monkeypatch.setattr(settings, "CRON_SECRET", "cron-expiry-secret")
    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)
    monkeypatch.setattr(settings, "SALE_EXPIRY_SHUTOFF_MINUTES", 45)
    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)

    now_utc = datetime.now(tz=timezone.utc)
    async with db_setup() as session:
        session.add_all(
            [
                XboxGame(
                    product_id="9NSOONEXP001",
                    title="Expiring Within 25m",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                    sale_end_at=now_utc + timedelta(minutes=25),
                ),
                XboxGame(
                    product_id="9NALREADYEXP",
                    title="Already Expired Sale",
                    edition="Standard",
                    us_list_price_usd=129.99,
                    us_sale_price_usd=18.00,
                    is_on_sale=True,
                    sale_end_at=now_utc - timedelta(minutes=30),
                ),
                XboxGame(
                    product_id="9NSAFEWINDOW",
                    title="Safe Window Game",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                    sale_end_at=now_utc + timedelta(hours=10),
                ),
            ]
        )
        await session.flush()

        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=770001,
                    xbox_product_id="9NSOONEXP001",
                    current_price_usd=29.99,
                    is_active=True,
                ),
                DigisellerListing(
                    digiseller_product_id=770002,
                    xbox_product_id="9NALREADYEXP",
                    current_price_usd=27.99,
                    is_active=True,
                ),
                DigisellerListing(
                    digiseller_product_id=770003,
                    xbox_product_id="9NSAFEWINDOW",
                    current_price_usd=29.99,
                    is_active=True,
                ),
            ]
        )
        parsed = parse_account_line(
            "expguard@outlook.com|Pass!123|RT_EXP|CID_EXP|socks5://u:p@10.0.0.88:1080|100.00|0.85"
        )
        enc_pw, enc_sec = encrypt_account_credentials(parsed, key=configured_settings)
        session.add(
            MSAccount(
                email=parsed.email,
                encrypted_password=enc_pw,
                encrypted_totp_secret=enc_sec,
                proxy_url=parsed.proxy_url or "socks5://u:p@10.0.0.88:1080",
                balance_usd=100.00,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )

    digiseller = MagicMock()
    digiseller.set_product_active = AsyncMock(return_value=None)
    digiseller.update_prices_bulk = AsyncMock(return_value=None)
    digiseller.get_recent_sales = AsyncMock(return_value={"retval": 0, "rows": []})
    digiseller.reply_to_chat = AsyncMock(return_value=None)

    checked_by_repricer: list[str] = []

    class RecordingAnalyzer(PlatiAnalyzer):
        async def find_key_competitors(self, title: str, **_: Any):
            checked_by_repricer.append(title)
            return [
                CompetitorListing(
                    product_id=95001,
                    title=f"{title} Xbox Key",
                    price_usd=Decimal("28.50"),
                    sales_count=15,
                    seller_id=555555,
                    seller_name="Rival",
                )
            ]

    async with httpx.AsyncClient() as http_client:
        analyzer = RecordingAnalyzer(http_client, min_delay_s=0.0)
        mock_xbox = MagicMock()
        mock_xbox.fetch_product_metadata_relaxed = AsyncMock(return_value=None)
        bot = RecordingBot()
        app = create_app(
            session_factory=db_setup,
            digiseller_client=digiseller,
            bot=bot,
            plati_analyzer=analyzer,
            xbox_catalog=mock_xbox,
        )

        async with httpx.AsyncClient(
            transport=ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            resp = await client.get("/api/cron/fast?secret=cron-expiry-secret")
            assert resp.status_code == 200
            data = resp.json()

    assert data["status"] == "ok"
    assert data["expiry_guard"]["checked_listings"] == 3
    assert data["expiry_guard"]["expiring_count"] == 2
    assert data["expiry_guard"]["paused_product_ids"] == [770001, 770002]
    assert data["expiry_guard"]["failed_product_ids"] == []

    # Paused listings must be skipped by repricer in the same cycle; only safe listing checked
    assert checked_by_repricer == ["Safe Window Game"]

    digiseller.set_product_active.assert_any_await(770001, False)
    digiseller.set_product_active.assert_any_await(770002, False)
    assert digiseller.set_product_active.await_count == 2

    async with db_setup() as session:
        l1 = await session.scalar(select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 770001))
        l2 = await session.scalar(select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 770002))
        l3 = await session.scalar(select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 770003))
        assert l1 is not None and l1.is_active is False
        assert l2 is not None and l2.is_active is False
        assert l3 is not None and l3.is_active is True

    assert any("Expiring Within 25m" in msg and "sale_expiring_soon" in msg for msg in bot.sent_messages)
    assert any("Already Expired Sale" in msg and "sale_expired" in msg for msg in bot.sent_messages)


async def test_vercel_cold_start_skips_init_db_and_scan_replies_immediately(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    """
    Verify:
      1. `src.main` sets `app.state.init_db_on_startup=False` when `VERCEL` env var is present.
      2. `/scan` on Vercel (`VERCEL=1`) replies immediately in < 1s with the
         `run_winner_finder.py --max-candidates 40` instruction without opening DB or running ScannerService.
    """
    import importlib
    import src.main as unified_main
    from src.modules.market_scanner.scanner_service import ScannerService
    from src.modules.telegram_bot.bot import create_bot_and_dispatcher
    from tests.test_telegram_deals_scheduler import make_message_update

    monkeypatch.setenv("VERCEL", "1")
    importlib.reload(unified_main)
    assert unified_main.app.state.init_db_on_startup is False

    monkeypatch.delenv("VERCEL", raising=False)
    importlib.reload(unified_main)
    assert unified_main.app.state.init_db_on_startup is True

    monkeypatch.setenv("VERCEL", "1")
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock()
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        scanner_service=mock_scanner,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_message_update("/scan", update_id=9001))  # type: ignore[arg-type]
    mock_scanner.run_scan_cycle.assert_not_awaited()
    assert bot.sent_messages == [
        "💻 الفحص الشامل مفعّل على الحاسوب لتفادي مهلة السيرفر. شغّل الأمر التالي على جهازك لسحب العروض فوراً:\npython scripts/run_winner_finder.py --max-candidates 40"
    ]


async def test_sales_poller_dispatches_on_demand_orders_idempotently_and_respects_dry_run_and_stocked(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    """
    Verify:
      1. Active tracked on_demand listing sale triggers Order creation + Telegram Fulfillment Card
         (with MS Store search link for MANUAL642075), zero .vercel.app reply_to_chat spam.
      2. Re-polling identical invoice/unique_code across a fresh BotScheduler is strictly idempotent.
      3. Manual key entry completes delivery even across a serverless cold-start MemoryStorage reset.
      4. Active tracked stocked listing skips manual purchase fulfillment card & chat spam.
      5. DRY_RUN=True simulates without creating Order rows or mutating external state.
    """
    async with db_setup() as session:
        session.add(
            XboxGame(
                product_id="MANUAL642075",
                title="Grand Theft Auto VI",
                edition="Standard",
                us_list_price_usd=99.99,
                us_sale_price_usd=99.99,
                is_on_sale=False,
            )
        )
        session.add(
            XboxGame(
                product_id="9NSTOCKED001",
                title="Stocked Game",
                edition="Standard",
                us_list_price_usd=29.99,
                us_sale_price_usd=19.99,
                is_on_sale=True,
            )
        )
        session.add(
            DigisellerListing(
                digiseller_product_id=6420751,
                xbox_product_id="MANUAL642075",
                current_price_usd=109.99,
                is_active=True,
                fulfillment_mode="on_demand",
            )
        )
        session.add(
            DigisellerListing(
                digiseller_product_id=6420888,
                xbox_product_id="9NSTOCKED001",
                current_price_usd=25.99,
                is_active=True,
                fulfillment_mode="stocked",
            )
        )
        session.add(
            MSAccount(
                email="gta6buyer@outlook.com",
                encrypted_password=encrypt_account_credentials(
                    parse_account_line("gta6buyer@outlook.com|SecretPass!|manual"),
                    key=configured_settings,
                )[0],
                encrypted_totp_secret=encrypt_account_credentials(
                    parse_account_line("gta6buyer@outlook.com|SecretPass!|manual"),
                    key=configured_settings,
                )[1],
                proxy_url="direct://gta6buyer@outlook.com",
                balance_usd=250.0,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )

    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.list_seller_sales = AsyncMock(
        return_value={
            "retval": 0,
            "rows": [
                {
                    "invoice_id": "INV-GTA-1",
                    "product_id": 6420751,
                    "unique_code": "UC-GTA-1",
                    "returned": 0,
                },
                {
                    "invoice_id": "INV-STK-1",
                    "product_id": 6420888,
                    "unique_code": "UC-STK-1",
                    "returned": 0,
                },
            ],
        }
    )
    digiseller.reply_to_chat = AsyncMock(return_value=None)

    # 1. DRY_RUN=True simulates without creating Order rows or calling reply_to_chat
    monkeypatch.setattr(settings, "DRY_RUN", True)
    sched_dry = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )
    dry_res = await sched_dry.run_chat_redirect_worker()
    assert dry_res["dry_run_simulated"] == 1
    assert dry_res["skipped_stocked"] == 1
    assert dry_res["dispatched"] == 0
    assert digiseller.reply_to_chat.await_count == 0
    async with db_setup() as session:
        assert (await session.scalars(select(Order))).all() == []

    # 2. Live dispatch (DRY_RUN=False): creates Order + sends Fulfillment Card to Telegram
    monkeypatch.setattr(settings, "DRY_RUN", False)
    sched_live = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )
    res1 = await sched_live.run_chat_redirect_worker()
    assert res1["dispatched"] == 1
    assert res1["skipped_stocked"] == 1
    assert res1["welcomed"] == 0
    # Zero suspicious .vercel.app links sent into Digiseller order chat
    assert digiseller.reply_to_chat.await_count == 0

    assert len(bot.sent_payloads) == 1
    card_payload = bot.sent_payloads[-1]
    assert "Order Fulfillment Card" in card_payload["text"]
    assert "xbox.com/en-US/games/search?q=Grand%20Theft%20Auto%20VI" in card_payload["text"]
    assert "gta6buyer@outlook.com" in card_payload["text"]
    btn_texts = [
        btn.text for row in card_payload["reply_markup"].inline_keyboard for btn in row
    ]
    assert any("إدخال الكود يدوياً" in t for t in btn_texts)
    assert any("Order History" in t for t in btn_texts)

    # 3. Idempotent re-poll across fresh BotScheduler sends ZERO duplicate cards
    sched_repeat = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )
    res2 = await sched_repeat.run_chat_redirect_worker()
    assert res2["dispatched"] == 0
    assert len(bot.sent_payloads) == 1

    async with db_setup() as session:
        orders = (await session.scalars(select(Order))).all()
        assert len(orders) == 1
        order_id = orders[0].id
        assert orders[0].digiseller_product_id == 6420751
        assert orders[0].xbox_product_id == "MANUAL642075"

    # 4. Cold-start resilient manual_code flow completes delivery to Digiseller order chat
    from tests.test_telegram_deals_scheduler import make_callback_update, make_message_update

    _, dp1 = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=digiseller,
        enable_scheduler=False,
    )
    await dp1.feed_update(bot, make_callback_update(f"manual_code:{order_id}", update_id=9101))  # type: ignore[arg-type]

    # Wipe MemoryStorage with a fresh Dispatcher before admin pastes the 25-digit key
    _, dp2 = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=digiseller,
        enable_scheduler=False,
    )
    await dp2.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("AAAAA-BBBBB-CCCCC-DDDDD-EEEEE", update_id=9102),
    )

    digiseller.reply_to_chat.assert_awaited_once()
    chat_inv, chat_msg = digiseller.reply_to_chat.await_args.args
    assert chat_inv == "INV-GTA-1"
    assert "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE" in chat_msg
    async with db_setup() as session:
        delivered_order = await session.get(Order, order_id)
        assert delivered_order is not None
        assert delivered_order.status == OrderStatus.delivered.value


async def test_redeem_merges_unique_code_onto_poller_order_and_displays_delivered_key_without_duplicate_cards(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    digi_pid, _ = await _seed_catalog_and_account(db_setup, configured_settings)
    monkeypatch.setattr(settings, "DRY_RUN", False)

    # Seed two orders previously created by the sales poller with INV-... placeholder codes:
    # 1) Processing order (not yet delivered)
    # 2) Already delivered order (admin fulfilled using invoice before buyer visited /redeem)
    async with db_setup() as session:
        session.add_all(
            [
                Order(
                    invoice_id="99001122",
                    unique_code="INV-99001122",
                    digiseller_product_id=digi_pid,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    status=OrderStatus.processing.value,
                ),
                Order(
                    invoice_id="99002233",
                    unique_code="INV-99002233",
                    digiseller_product_id=digi_pid,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    status=OrderStatus.delivered.value,
                    delivered_xbox_key="ZZZZZ-11111-22222-33333-44444",
                ),
                SteamBonusKey(key_value="STEAM-MERGE-00001", is_used=False),
            ]
        )

    bot = RecordingBot()
    digiseller = MagicMock()

    async def _verify(code: str, **_kw: Any) -> dict[str, Any]:
        mapping = {
            "A1B2C3D4E5F60718": {
                "retval": 0,
                "inv": 99001122,
                "invoice_id": "99001122",
                "id_goods": digi_pid,
                "product_id": digi_pid,
                "amount_usd": 39.99,
                "date_pay": "2026-12-08 18:30:00",
                "unique_code_state": {"state": 1},
            },
            "CAFEBABE12345678": {
                "retval": 0,
                "inv": 99002233,
                "invoice_id": "99002233",
                "id_goods": digi_pid,
                "product_id": digi_pid,
                "amount_usd": 39.99,
                "date_pay": "2026-12-08 18:31:00",
                "unique_code_state": {"state": 1},
            },
            "DEADBEEF00001111": {
                "retval": 0,
                "inv": 99003344,
                "invoice_id": "99003344",
                "id_goods": digi_pid,
                "product_id": digi_pid,
                "amount_usd": 39.99,
                "date_pay": "2026-12-08 18:32:00",
                "unique_code_state": {"state": 1},
            },
        }
        return mapping[code]

    digiseller.verify_unique_code = AsyncMock(side_effect=_verify)
    digiseller.confirm_unique_code_delivery = AsyncMock(return_value=True)

    app = create_app(
        session_factory=db_setup,
        digiseller_client=digiseller,
        bot=bot,
    )

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # 1. Landing on /redeem?uniquecode=a1b2... merges real unique_code onto processing poller Order
        redeem_html = await client.get("/redeem?uniquecode=a1b2c3d4e5f60718")
        assert redeem_html.status_code == 200
        status_proc = await client.get("/api/order-status?uniquecode=a1b2c3d4e5f60718")
        assert status_proc.status_code == 200
        assert status_proc.json()["status"] == "processing"
        assert status_proc.json()["invoice_id"] == "99001122"
        # Zero duplicate Telegram cards for already-dispatched poller Order
        assert bot.sent_payloads == []

        # 2. Returning buyer on already-delivered poller Order merges code, confirms on Digiseller,
        #    notifies admin without duplicate Fulfillment Cards, and immediately displays delivered Xbox key
        status_deliv = await client.get("/api/order-status?uniquecode=CAFEBABE12345678")
        assert status_deliv.status_code == 200
        deliv_data = status_deliv.json()
        assert deliv_data["status"] == "delivered"
        assert deliv_data["xbox_key"] == "ZZZZZ-11111-22222-33333-44444"
        assert (
            deliv_data["digiseller_order_url"]
            == "https://digiseller.me/info/buy.asp?id_i=99002233"
        )
        digiseller.confirm_unique_code_delivery.assert_awaited_once_with("CAFEBABE12345678")
        assert not any("Order Fulfillment Card" in p["text"] for p in bot.sent_payloads)
        assert any(
            "✅ Unique Code captured & order automatically marked Delivered on Digiseller"
            in p["text"]
            for p in bot.sent_payloads
        )
        bot.sent_payloads.clear()
        bot.sent_messages.clear()

        bonus_resp = await client.post("/api/claim-bonus", json={"uniquecode": "cafebabe12345678"})
        assert bonus_resp.status_code == 200
        assert bonus_resp.json()["bonus_key"] == "STEAM-MERGE-00001"

        # 3. Brand-new order hitting /redeem before poller dispatches Telegram card immediately
        redeem_new = await client.get("/redeem?uniquecode=DEADBEEF00001111")
        assert redeem_new.status_code == 200
        assert len(bot.sent_payloads) == 1
        assert "🔐 Unique Code: VERIFIED (DEAD...1111)" in bot.sent_payloads[0]["text"]

    async with db_setup() as session:
        orders = (await session.scalars(select(Order).order_by(Order.id.asc()))).all()
        assert len(orders) == 3
        assert orders[0].unique_code == "A1B2C3D4E5F60718"
        assert orders[1].unique_code == "CAFEBABE12345678"
        assert orders[2].unique_code == "DEADBEEF00001111"


async def test_sales_poller_auto_captures_unique_code_from_order_chat(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    digi_pid, _ = await _seed_catalog_and_account(db_setup, configured_settings)
    monkeypatch.setattr(settings, "DRY_RUN", False)

    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.list_seller_sales = AsyncMock(
        return_value={
            "retval": 0,
            "rows": [
                {
                    "invoice_id": "88776655",
                    "product_id": digi_pid,
                    "unique_code": "",
                    "returned": 0,
                }
            ],
        }
    )

    chat_turns = iter(
        [
            # Run 1: no buyer unique_code in chat yet
            [],
            # Run 2: seller message + wrong-invoice code + real lowercase code from buyer
            [
                {
                    "id": 10,
                    "buyer": 0,
                    "seller": 1,
                    "message": "Please share code FFFF0000FFFF0000 if needed.",
                },
                {
                    "id": 11,
                    "buyer": 1,
                    "seller": 0,
                    "message": "Oops old code 1111222233334444, real one is aabbccddeeff0011",
                },
            ],
        ]
    )
    digiseller.get_chat_messages = AsyncMock(side_effect=lambda _inv: next(chat_turns))

    async def _verify(code: str, **_kw: Any) -> dict[str, Any]:
        if code == "1111222233334444":
            return {"retval": 0, "inv": 11111111, "invoice_id": "11111111", "id_goods": digi_pid}
        if code == "AABBCCDDEEFF0011":
            return {"retval": 0, "inv": 88776655, "invoice_id": "88776655", "id_goods": digi_pid}
        raise AssertionError(f"Unexpected code checked: {code}")

    digiseller.verify_unique_code = AsyncMock(side_effect=_verify)
    digiseller.reply_to_chat = AsyncMock(return_value=None)

    sched = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )

    # Run 1: dispatches card with NOT CAPTURED YET warning badge
    res1 = await sched.run_chat_redirect_worker()
    assert res1["dispatched"] == 1
    assert res1["captured_from_chat"] == 0
    assert (
        "⚠️ Unique Code: NOT CAPTURED YET (wait for auto-redirect or ask buyer in chat before releasing key)"
        in bot.sent_payloads[0]["text"]
    )

    # Run 2: captures buyer's 16-char code from chat, ignores wrong-invoice code, updates Order
    res2 = await sched.run_chat_redirect_worker()
    assert res2["dispatched"] == 0
    assert res2["captured_from_chat"] == 1
    assert any("Unique Code captured from chat" in msg and "AABB...0011" in msg for msg in bot.sent_messages)

    async with db_setup() as session:
        order = await session.scalar(select(Order).where(Order.invoice_id == "88776655"))
        assert order is not None
        assert order.unique_code == "AABBCCDDEEFF0011"


async def test_redeem_and_order_status_digiseller_url_all_states_and_clean_ui(
    db_setup, configured_settings: bytes
):
    await _seed_catalog_and_account(db_setup, configured_settings)
    async with db_setup() as session:
        session.add_all(
            [
                Order(
                    invoice_id="55001",
                    unique_code="AAAABBBBCCCC0001",
                    digiseller_product_id=777001,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    status=OrderStatus.new.value,
                ),
                Order(
                    invoice_id="55002",
                    unique_code="AAAABBBBCCCC0002",
                    digiseller_product_id=777001,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    status=OrderStatus.processing.value,
                ),
                Order(
                    invoice_id="55003",
                    unique_code="AAAABBBBCCCC0003",
                    digiseller_product_id=777001,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    delivered_xbox_key="QWERT-YUIOP-ASDFG-HJKLZ-XCVBN",
                    status=OrderStatus.delivered.value,
                ),
                Order(
                    invoice_id="55004",
                    unique_code="AAAABBBBCCCC0004",
                    digiseller_product_id=777001,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    status=OrderStatus.failed.value,
                ),
            ]
        )

    app = create_app(session_factory=db_setup)
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        for inv, code, expected_status in (
            ("55001", "AAAABBBBCCCC0001", "processing"),
            ("55002", "AAAABBBBCCCC0002", "processing"),
            ("55003", "AAAABBBBCCCC0003", "delivered"),
            ("55004", "AAAABBBBCCCC0004", "failed"),
        ):
            expected_url = f"https://digiseller.me/info/buy.asp?id_i={inv}"
            status_resp = await client.get(f"/api/order-status?uniquecode={code}")
            assert status_resp.status_code == 200
            data = status_resp.json()
            assert data["status"] == expected_status
            assert data["invoice_id"] == inv
            assert data["digiseller_order_url"] == expected_url

            page_resp = await client.get(f"/redeem?uniquecode={code}")
            assert page_resp.status_code == 200
            html_body = page_resp.text
            assert expected_url in html_body
            assert 'target="_blank"' in html_body
            assert 'rel="noopener noreferrer"' in html_body
            assert "btn-order-chat" in html_body
            assert "btn-leave-feedback" in html_body
            assert "bonus-card" not in html_body
            assert "Complimentary Bonus Steam Key" not in html_body
            assert "out of stock" not in html_body.lower()


async def test_scheduler_late_unique_code_capture_on_already_delivered_order_confirms_digiseller(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    digi_pid, _ = await _seed_catalog_and_account(db_setup, configured_settings)
    monkeypatch.setattr(settings, "DRY_RUN", False)

    async with db_setup() as session:
        session.add_all(
            [
                Order(
                    invoice_id="55667788",
                    unique_code="INV-55667788",
                    digiseller_product_id=digi_pid,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    delivered_xbox_key="AAAAA-BBBBB-CCCCC-DDDDD-EEEEE",
                    status=OrderStatus.delivered.value,
                ),
                Order(
                    invoice_id="55667799",
                    unique_code="INV-55667799",
                    digiseller_product_id=digi_pid,
                    xbox_product_id="9NBLGGH537BL",
                    sell_price_usd=39.99,
                    delivered_xbox_key="FFFFF-GGGGG-HHHHH-IIIII-JJJJJ",
                    status=OrderStatus.delivered.value,
                ),
            ]
        )

    bot = RecordingBot()
    digiseller = MagicMock()
    digiseller.list_seller_sales = AsyncMock(
        return_value={
            "retval": 0,
            "rows": [
                {
                    "invoice_id": "55667799",
                    "product_id": digi_pid,
                    "unique_code": "1234567890ABCDEF",
                    "returned": 0,
                }
            ],
        }
    )
    digiseller.get_chat_messages = AsyncMock(
        return_value=[
            {"id": 1, "buyer": 1, "seller": 0, "message": "My code: deadbeefcafebabe"}
        ]
    )
    digiseller.verify_unique_code = AsyncMock(
        return_value={"retval": 0, "inv": 55667788, "invoice_id": "55667788", "id_goods": digi_pid}
    )
    digiseller.confirm_unique_code_delivery = AsyncMock(side_effect=[True, False])
    digiseller.last_confirm_error = "HTTP 500 - Temporary error"

    sched = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=digiseller,
        admin_id=ADMIN_ID,
    )
    res = await sched.run_chat_redirect_worker()
    assert res["captured_from_chat"] == 1

    digiseller.confirm_unique_code_delivery.assert_any_await("1234567890ABCDEF")
    digiseller.confirm_unique_code_delivery.assert_any_await("DEADBEEFCAFEBABE")
    assert digiseller.confirm_unique_code_delivery.await_count == 2

    assert any(
        "✅ Unique Code captured & order automatically marked Delivered on Digiseller" in m
        for m in bot.sent_messages
    )
    assert any(
        "Digiseller delivery confirmation failed: HTTP 500 - Temporary error" in m
        for m in bot.sent_messages
    )

    async with db_setup() as session:
        o1 = await session.scalar(select(Order).where(Order.invoice_id == "55667788"))
        o2 = await session.scalar(select(Order).where(Order.invoice_id == "55667799"))
        assert o1 is not None and o1.unique_code == "DEADBEEFCAFEBABE"
        assert o2 is not None and o2.unique_code == "1234567890ABCDEF"


async def test_redeem_and_order_status_hide_manual_chat_sentinel_and_show_bilingual_notice(
    db_setup, configured_settings: bytes
):
    await _seed_catalog_and_account(db_setup, configured_settings)
    async with db_setup() as session:
        session.add(
            Order(
                invoice_id="66112233",
                unique_code="AAAABBBBCCCC9999",
                digiseller_product_id=777001,
                xbox_product_id="9NBLGGH537BL",
                sell_price_usd=39.99,
                delivered_xbox_key=MANUAL_DELIVERED_IN_CHAT,
                status=OrderStatus.delivered.value,
            )
        )

    app = create_app(session_factory=db_setup)
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        api_resp = await client.get("/api/order-status?uniquecode=AAAABBBBCCCC9999")
        assert api_resp.status_code == 200
        payload = api_resp.json()
        assert payload["status"] == "delivered"
        assert payload["xbox_key"] is None
        assert payload["delivered_in_chat"] is True
        assert payload["message_en"] == "Your key was delivered directly in Digiseller Order Chat"
        assert payload["message_ru"] == "Ваш ключ отправлен напрямую в чат заказа на Digiseller"
        assert payload["digiseller_order_url"] == "https://digiseller.me/info/buy.asp?id_i=66112233"

        html_resp = await client.get("/redeem?uniquecode=AAAABBBBCCCC9999")
        assert html_resp.status_code == 200
        body = html_resp.text
        assert MANUAL_DELIVERED_IN_CHAT not in body
        assert "Your key was delivered directly in Digiseller Order Chat" in body
        assert "Ваш ключ отправлен напрямую в чат заказа на Digiseller" in body
        assert "https://digiseller.me/info/buy.asp?id_i=66112233" in body
        assert "btn-order-chat" in body
        assert "btn-leave-feedback" in body
        assert body.find('id="xbox-key-box" class="key-box hidden"') != -1 or 'id="xbox-key-box" class="key-box hidden"' in body


async def test_cron_fast_executes_orders_poller_first_and_cron_orders_lightweight_endpoint(
    db_setup, configured_settings: bytes, monkeypatch: pytest.MonkeyPatch
):
    """
    Regression tests for Task 1:
      1. /api/cron/fast executes Sales Poller + Chat unique_code capture FIRST (Step 1)
         BEFORE Sale Expiry Guard, BEFORE RepricerService, and BEFORE Auto-Reactivation.
      2. Even if a previously 'stocked' listing (#6445070 FC 27 Standard) has 0 remaining
         InventoryLot stock (or is marked is_active=False in DB while buyer checkout finishes),
         incoming paid sales are dispatched IMMEDIATELY without a 3-hour delay.
      3. Dedicated GET /api/cron/orders (Bearer CRON_SECRET) runs ONLY the Sales Poller +
         Chat unique_code capture with zero repricer/expiry/reactivation calls.
    """
    from datetime import datetime, timedelta, timezone
    from src.db.models import InventoryLot
    from src.modules.fulfillment_portal import routes as routes_mod

    monkeypatch.setattr(settings, "CRON_SECRET", "orders-first-secret")
    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", True)

    now_utc = datetime.now(tz=timezone.utc)
    async with db_setup() as session:
        session.add(
            XboxGame(
                product_id="9NNFX161JGRJ",
                title="EA SPORTS FC 27 Standard Edition",
                edition="Standard",
                us_list_price_usd=69.99,
                us_sale_price_usd=20.99,
                is_on_sale=True,
                sale_end_at=now_utc + timedelta(hours=1),  # expiring within 3h!
            )
        )
        session.add(
            XboxGame(
                product_id="9NEXPFAST001",
                title="Expiring On-Demand Test Title",
                edition="Standard",
                us_list_price_usd=49.99,
                us_sale_price_usd=14.99,
                is_on_sale=True,
                sale_end_at=now_utc + timedelta(minutes=25),  # expiring within 45m!
            )
        )
        await session.flush()

        empty_lot = InventoryLot(
            xbox_product_id="9NNFX161JGRJ",
            digiseller_product_id=6445070,
            supplier_channel="manual_stock",
            quantity_total=3,
            quantity_remaining=0,  # depleted stocked lot!
            unit_cost_usd=20.00,
        )
        session.add(empty_lot)
        await session.flush()

        session.add(
            DigisellerListing(
                digiseller_product_id=6445070,
                xbox_product_id="9NNFX161JGRJ",
                current_price_usd=29.99,
                is_active=True,
                fulfillment_mode="stocked",
                inventory_lot_id=empty_lot.id,
            )
        )
        session.add(
            DigisellerListing(
                digiseller_product_id=6496210,
                xbox_product_id="9NEXPFAST001",
                current_price_usd=22.99,
                is_active=True,
                fulfillment_mode="on_demand",
            )
        )
        parsed = parse_account_line(
            "fc27buyer@outlook.com|Pass!123|RT_FC|CID_FC|socks5://u:p@10.0.0.91:1080|150.00|0.70"
        )
        enc_pw, enc_sec = encrypt_account_credentials(parsed, key=configured_settings)
        session.add(
            MSAccount(
                email=parsed.email,
                encrypted_password=enc_pw,
                encrypted_totp_secret=enc_sec,
                proxy_url=parsed.proxy_url or "socks5://u:p@10.0.0.91:1080",
                balance_usd=150.00,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )

    execution_order: list[str] = []
    digiseller = MagicMock()

    async def _list_sales(**kw: Any) -> dict[str, Any]:
        execution_order.append("1_sales_poller")
        # Verify date_finish carries the +1h safety buffer over date_start + 24h
        if "date_start" in kw and "date_finish" in kw:
            assert (kw["date_finish"] - kw["date_start"]) == timedelta(hours=25)
        return {
            "retval": 0,
            "rows": [
                {
                    "invoice_id": "309108211",
                    "product_id": 6445070,
                    "unique_code": "",
                    "price_usd": 29.99,
                    "returned": 0,
                }
            ],
        }

    digiseller.list_seller_sales = AsyncMock(side_effect=_list_sales)
    digiseller.get_chat_messages = AsyncMock(return_value=[])
    digiseller.verify_unique_code = AsyncMock()
    digiseller.set_product_active = AsyncMock(
        side_effect=lambda pid, active: execution_order.append(f"2_expiry_pause:{pid}")
    )
    digiseller.update_prices_bulk = AsyncMock()

    repricer_svc = MagicMock()
    repricer_svc.run_reprice_cycle = AsyncMock(
        side_effect=RuntimeError("simulated Plati list2 timeout in step 3")
    )

    async def _spy_reactivate(*args: Any, **kwargs: Any) -> dict[str, Any]:
        execution_order.append("4_auto_reactivate")
        return {"checked_count": 0, "reactivated_product_ids": []}

    monkeypatch.setattr(routes_mod, "check_and_reactivate_paused_listings", _spy_reactivate)

    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(return_value=None)
    bot = RecordingBot()
    app = create_app(
        session_factory=db_setup,
        digiseller_client=digiseller,
        bot=bot,
        xbox_catalog=mock_xbox,
    )
    app.state.repricer_service = repricer_svc

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # 1. /api/cron/fast runs Sales Poller FIRST, dispatching Order #309108211 BEFORE
        #    expiry_guard pauses #6496210 (on_demand, while skipping stocked #6445070)
        #    and BEFORE repricer raises a timeout!
        resp = await client.get(
            "/api/cron/fast",
            headers={"Authorization": "Bearer orders-first-secret"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["chat_redirect"]["dispatched"] == 1
        assert execution_order[0] == "1_sales_poller"
        assert "2_expiry_pause:6496210" in execution_order
        assert "2_expiry_pause:6445070" not in execution_order
        assert "4_auto_reactivate" in execution_order
        assert execution_order.index("1_sales_poller") < execution_order.index("2_expiry_pause:6496210")

        # Sacred Order Fulfillment Card WAS sent to Telegram even with TELEGRAM_QUIET_MODE=True,
        # while routine URGENT LISTING PAUSED spam was suppressed!
        assert len(bot.sent_messages) == 1
        assert "Order Fulfillment Card" in bot.sent_messages[0]
        assert "309108211" in bot.sent_messages[0]

        # 2. Dedicated GET /api/cron/orders: 401 unauthorized, 200 authorized, runs ONLY sales poller
        unauth = await client.get("/api/cron/orders")
        assert unauth.status_code == 401

        execution_order.clear()
        repricer_svc.run_reprice_cycle.reset_mock()
        digiseller.get_chat_messages = AsyncMock(
            return_value=[{"id": 1, "buyer": 1, "seller": 0, "message": "Code: A1B2C3D4E5F60718"}]
        )
        digiseller.verify_unique_code = AsyncMock(
            return_value={"retval": 0, "inv": 309108211, "invoice_id": "309108211", "id_goods": 6445070}
        )

        orders_resp = await client.get(
            "/api/cron/orders",
            headers={"Authorization": "Bearer orders-first-secret"},
        )
        assert orders_resp.status_code == 200
        orders_json = orders_resp.json()
        assert orders_json["status"] == "ok"
        assert orders_json["chat_redirect"]["captured_from_chat"] == 1
        assert execution_order == ["1_sales_poller"]
        repricer_svc.run_reprice_cycle.assert_not_awaited()
