"""
tests/test_telegram_handlers.py
===============================
Unit tests for Module C Part 1 (src/modules/telegram_bot/):
  - AdminGuardMiddleware & AdminOnlyFilter strict blocking (messages & callbacks)
  - /start, /help, /status, /accounts
  - /add_acc (FSM flow + key=value args, Fernet encryption, duplicate rejection, >$850 warning)
  - /update_rate (specific account & SystemSetting DEFAULT_FUNDING_RATE + validation)
  - /update_balance (account top-up + high balance warning)
  - /panic_stop (sets PANIC_STOP='true', pauses active listings via DigisellerClient)
  - /resume (sets PANIC_STOP='false' without re-enabling old listings, reminds /scan)
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram import Bot, Dispatcher
from aiogram.methods import SendMessage
from aiogram.types import CallbackQuery, Chat, Message, Update, User
from cryptography.fernet import Fernet
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.config import settings
from src.core.crypto import decrypt
from src.core.exceptions import DigisellerAPIError
from src.core.schemas import CompetitorListing, XboxGameData
from src.db.models import (
    Base,
    DigisellerListing,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    Order,
    OrderStatus,
    SystemSetting,
    XboxGame,
)
from src.main import warn_if_encryption_key_missing
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.ms_gifter_worker.account_parser import (
    decrypt_account_secret,
    encode_manual_secret,
    encode_outlook_oauth2_secret,
    encode_totp_secret,
)
from src.modules.telegram_bot.bot import create_bot_and_dispatcher
from src.modules.telegram_bot.guards import AdminGuardMiddleware, AdminOnlyFilter

ADMIN_ID = 987654321
NON_ADMIN_ID = 111222333
TEST_BOT_TOKEN = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"


class RecordingBot:
    """Minimal Bot double capturing aiogram SendMessage method calls."""

    def __init__(self, bot_id: int = 123456) -> None:
        self.id = bot_id
        self.sent_messages: list[str] = []
        self.calls: list[SendMessage] = []
        self.session = MagicMock()
        self.session.close = AsyncMock()

    async def __call__(self, method: object, request_timeout: object = None) -> MagicMock:
        if isinstance(method, SendMessage):
            self.calls.append(method)
            self.sent_messages.append(method.text)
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
            from_user=User(id=user_id, is_bot=False, first_name="Tester"),
            text=text,
        ),
    )


def make_callback_update(
    data: str,
    *,
    user_id: int = NON_ADMIN_ID,
    update_id: int = 2,
) -> Update:
    return Update(
        update_id=update_id,
        callback_query=CallbackQuery(
            id="cb_test_1",
            from_user=User(id=user_id, is_bot=False, first_name="Tester"),
            chat_instance="ci_1",
            data=data,
        ),
    )


@pytest.fixture
async def db_setup(tmp_path):
    """Create an isolated SQLite DB and matching get_session-style factory."""
    db_path = tmp_path / "telegram_bot_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    maker = async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    @asynccontextmanager
    async def session_factory() -> AsyncGenerator[AsyncSession, None]:
        async with maker() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    yield session_factory
    await engine.dispose()


@pytest.fixture
def fernet_key(monkeypatch) -> bytes:
    key_bytes = Fernet.generate_key()
    monkeypatch.setattr(settings, "ENCRYPTION_KEY", key_bytes.decode("ascii"))
    return key_bytes


@pytest.fixture
def configured_settings(monkeypatch, fernet_key):
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", TEST_BOT_TOKEN)
    monkeypatch.setattr(settings, "DRY_RUN", True)
    monkeypatch.setattr(settings, "MAX_ACCOUNT_BALANCE_USD", 850.0)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    return fernet_key


def build_test_app(
    session_factory,
    *,
    digiseller_client=None,
    plati_analyzer=None,
    xbox_catalog=None,
) -> tuple[RecordingBot, Dispatcher]:
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=session_factory,
        digiseller_client=digiseller_client,
        plati_analyzer=plati_analyzer,
        xbox_catalog=xbox_catalog,
        enable_scheduler=False,
    )
    return bot, dp


# ------------------------------------------------------------------ #
#  1. Strict Admin Guard Tests                                         #
# ------------------------------------------------------------------ #


async def test_non_admin_user_strictly_blocked_on_messages_and_callbacks(
    db_setup, configured_settings
):
    bot, dp = build_test_app(db_setup)

    # Non-admin tries /status, /add_acc, /panic_stop
    for idx, cmd in enumerate(("/start", "/status", "/panic_stop hacked", "/add_acc"), start=1):
        await dp.feed_update(
            bot,  # type: ignore[arg-type]
            make_message_update(cmd, user_id=NON_ADMIN_ID, update_id=idx),
        )

    assert bot.sent_messages == []

    # Non-admin callback query is also strictly dropped by AdminGuardMiddleware
    guard = AdminGuardMiddleware()
    inner_handler = AsyncMock()
    cb_update = make_callback_update("approve:42", user_id=NON_ADMIN_ID)
    result = await guard(inner_handler, cb_update, {})
    assert result is None
    inner_handler.assert_not_awaited()

    # Ensure PANIC_STOP was NOT written to DB by blocked non-admin /panic_stop
    async with db_setup() as session:
        assert await session.get(SystemSetting, "PANIC_STOP") is None


async def test_admin_guard_blocks_when_admin_id_unconfigured(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", 0)
    guard = AdminGuardMiddleware()
    admin_filter = AdminOnlyFilter()

    inner_handler = AsyncMock()
    upd = make_message_update("/status", user_id=ADMIN_ID)

    assert await guard(inner_handler, upd, {}) is None
    inner_handler.assert_not_awaited()
    assert await admin_filter(upd.message) is False


async def test_admin_guard_allows_mock_message_for_admin(configured_settings):
    guard = AdminGuardMiddleware()
    inner_handler = AsyncMock(return_value="ok")
    mock_msg = MagicMock()
    mock_msg.from_user = MagicMock(id=ADMIN_ID)

    assert await guard(inner_handler, mock_msg, {}) == "ok"
    inner_handler.assert_awaited_once()

    mock_non_admin = MagicMock()
    mock_non_admin.from_user = MagicMock(id=NON_ADMIN_ID)
    inner_handler.reset_mock()
    assert await guard(inner_handler, mock_non_admin, {}) is None
    inner_handler.assert_not_awaited()


# ------------------------------------------------------------------ #
#  2. /add_acc Tests (Encryption, Duplicates, FSM, Warning)            #
# ------------------------------------------------------------------ #


async def test_add_acc_kv_encrypts_credentials_and_rejects_duplicates(
    db_setup, configured_settings
):
    fernet_key = configured_settings
    bot, dp = build_test_app(db_setup)

    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/add_acc email=VendorOne@Live.com password=MySuperSecret!123 "
            "totp_secret='JBSW Y3DP EHPK 3PXP' proxy_url=socks5://user:pass@10.0.0.1:1080 "
            "balance_usd=420.50 funding_rate=0.86",
            update_id=1,
        ),
    )

    assert len(bot.sent_messages) == 1
    reply = bot.sent_messages[-1]
    assert "added successfully" in reply
    assert "MySuperSecret!123" not in reply
    assert "JBSWY3DPEHPK3PXP" not in reply
    assert "user:pass" not in reply

    async with db_setup() as session:
        acc = await session.scalar(select(MSAccount).where(MSAccount.email == "vendorone@live.com"))
        assert acc is not None
        assert acc.encrypted_password != "MySuperSecret!123"
        assert acc.encrypted_totp_secret != "JBSWY3DPEHPK3PXP"
        assert decrypt(acc.encrypted_password, fernet_key) == "MySuperSecret!123"
        assert decrypt(acc.encrypted_totp_secret, fernet_key) == "JBSWY3DPEHPK3PXP"
        assert acc.balance_usd == pytest.approx(420.50)
        assert acc.funding_rate == pytest.approx(0.86)
        assert acc.status == MSAccountStatus.active.value

    # Duplicate proxy_url must be rejected cleanly
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/add_acc email=second@live.com password=pw2 totp_secret=ABCDEF "
            "proxy_url=socks5://user:pass@10.0.0.1:1080 balance_usd=100 funding_rate=0.85",
            update_id=2,
        ),
    )
    assert "Duplicate proxy_url" in bot.sent_messages[-1]

    # Duplicate email must also be rejected cleanly
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/add_acc email=vendorone@live.com password=pw2 totp_secret=ABCDEF "
            "proxy_url=socks5://user:pass@10.0.0.2:1080 balance_usd=100 funding_rate=0.85",
            update_id=3,
        ),
    )
    assert "Duplicate email" in bot.sent_messages[-1]

    async with db_setup() as session:
        rows = (await session.scalars(select(MSAccount))).all()
        assert len(rows) == 1


async def test_add_acc_fsm_flow_with_high_balance_warning_and_duplicate_proxy_guard(
    db_setup, configured_settings
):
    fernet_key = configured_settings
    bot, dp = build_test_app(db_setup)

    # Pre-seed an account with an existing proxy
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="existing@live.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@1.1.1.1:1080",
                balance_usd=100.0,
                funding_rate=0.85,
            )
        )

    steps = [
        "/add_acc",
        "fsm.user@outlook.com",
        "FsmPass#99",
        "SECRET2FAKEY",
        "socks5://u:p@1.1.1.1:1080",  # duplicate proxy -> rejected inline in FSM
        "socks5://u:p@2.2.2.2:1080",  # valid unique proxy
        "920.00",  # > $850 MAX_ACCOUNT_BALANCE_USD -> triggers warning
        "0.84",
    ]
    for idx, text in enumerate(steps, start=10):
        await dp.feed_update(bot, make_message_update(text, update_id=idx))  # type: ignore[arg-type]

    # Duplicate proxy prompt warning appeared
    assert any("Duplicate proxy_url" in msg for msg in bot.sent_messages)
    # Balance > $850 warning appeared at balance prompt and final summary
    assert any("exceeds MAX_ACCOUNT_BALANCE_USD ($850.00)" in msg for msg in bot.sent_messages)
    final_reply = bot.sent_messages[-1]
    assert "added successfully" in final_reply
    assert "WARNING" in final_reply

    async with db_setup() as session:
        acc = await session.scalar(select(MSAccount).where(MSAccount.email == "fsm.user@outlook.com"))
        assert acc is not None
        assert decrypt(acc.encrypted_password, fernet_key) == "FsmPass#99"
        assert decrypt(acc.encrypted_totp_secret, fernet_key) == "SECRET2FAKEY"
        assert acc.balance_usd == pytest.approx(920.0)
        assert acc.funding_rate == pytest.approx(0.84)


async def test_add_acc_fsm_cancel_aborts_cleanly(db_setup, configured_settings):
    bot, dp = build_test_app(db_setup)
    await dp.feed_update(bot, make_message_update("/add_acc", update_id=1))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("/cancel", update_id=2))  # type: ignore[arg-type]
    assert "cancelled" in bot.sent_messages[-1].lower()


# ------------------------------------------------------------------ #
#  3. /update_rate & /update_balance Tests                             #
# ------------------------------------------------------------------ #


async def test_update_rate_account_and_default_setting(db_setup, configured_settings):
    bot, dp = build_test_app(db_setup)

    async with db_setup() as session:
        acc = MSAccount(
            email="rate@live.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="socks5://127.0.0.1:9001",
            balance_usd=200.0,
            funding_rate=0.85,
        )
        session.add(acc)
        await session.flush()
        acc_id = acc.id

    # Update specific account (positional)
    await dp.feed_update(
        bot, make_message_update(f"/update_rate {acc_id} 0.88", update_id=1)  # type: ignore[arg-type]
    )
    assert "0.85 → 0.88" in bot.sent_messages[-1]

    # Update default setting
    await dp.feed_update(
        bot, make_message_update("/update_rate default 0.82", update_id=2)  # type: ignore[arg-type]
    )
    assert "DEFAULT_FUNDING_RATE" in bot.sent_messages[-1]

    # Invalid rate (0 or >1) is rejected
    await dp.feed_update(
        bot, make_message_update(f"/update_rate {acc_id} 1.25", update_id=3)  # type: ignore[arg-type]
    )
    assert "0 < rate <= 1" in bot.sent_messages[-1]
    await dp.feed_update(
        bot, make_message_update("/update_rate default 0", update_id=4)  # type: ignore[arg-type]
    )
    assert "0 < rate <= 1" in bot.sent_messages[-1]

    async with db_setup() as session:
        updated_acc = await session.get(MSAccount, acc_id)
        assert updated_acc is not None
        assert updated_acc.funding_rate == pytest.approx(0.88)

        default_setting = await session.get(SystemSetting, "DEFAULT_FUNDING_RATE")
        assert default_setting is not None
        assert default_setting.value == "0.82"


async def test_update_balance_updates_and_warns_above_limit(db_setup, configured_settings):
    bot, dp = build_test_app(db_setup)

    async with db_setup() as session:
        acc = MSAccount(
            email="bal@live.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="socks5://127.0.0.1:9002",
            balance_usd=150.0,
            funding_rate=0.85,
        )
        session.add(acc)
        await session.flush()
        acc_id = acc.id

    await dp.feed_update(
        bot, make_message_update(f"/update_balance {acc_id} 910.25", update_id=1)  # type: ignore[arg-type]
    )
    reply = bot.sent_messages[-1]
    assert "$150.00 → $910.25" in reply
    assert "WARNING" in reply

    async with db_setup() as session:
        updated = await session.get(MSAccount, acc_id)
        assert updated is not None
        assert updated.balance_usd == pytest.approx(910.25)


# ------------------------------------------------------------------ #
#  4. /panic_stop & /resume Tests                                      #
# ------------------------------------------------------------------ #


async def test_panic_stop_activates_flag_and_pauses_all_active_listings(
    db_setup, configured_settings
):
    mock_client = MagicMock(spec=DigisellerClient)
    mock_client.set_product_active = AsyncMock(return_value=None)

    bot, dp = build_test_app(db_setup, digiseller_client=mock_client)

    async with db_setup() as session:
        session.add_all(
            [
                XboxGame(product_id="9NBLGGH00001", title="Game One", us_list_price_usd=59.99),
                XboxGame(product_id="9NBLGGH00002", title="Game Two", us_list_price_usd=39.99),
                XboxGame(product_id="9NBLGGH00003", title="Game Three", us_list_price_usd=19.99),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=1001,
                    xbox_product_id="9NBLGGH00001",
                    current_price_usd=29.99,
                    is_active=True,
                ),
                DigisellerListing(
                    digiseller_product_id=1002,
                    xbox_product_id="9NBLGGH00002",
                    current_price_usd=19.99,
                    is_active=True,
                ),
                DigisellerListing(
                    digiseller_product_id=1003,
                    xbox_product_id="9NBLGGH00003",
                    current_price_usd=9.99,
                    is_active=False,  # already paused
                ),
            ]
        )

    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/panic_stop MS account rate-limited", update_id=1),
    )

    reply = bot.sent_messages[-1]
    assert "⛔ PANIC STOP activated. All operations halted." in reply
    assert "MS account rate-limited" in reply
    assert "2/2" in reply

    # Only the 2 active listings should have been paused via DigisellerClient
    assert mock_client.set_product_active.await_count == 2
    mock_client.set_product_active.assert_any_await(1001, False)
    mock_client.set_product_active.assert_any_await(1002, False)

    async with db_setup() as session:
        panic = await session.get(SystemSetting, "PANIC_STOP")
        assert panic is not None
        assert panic.value == "true"

        listings = (
            await session.scalars(select(DigisellerListing).order_by(DigisellerListing.id.asc()))
        ).all()
        assert all(not listing.is_active for listing in listings)

    # /resume clears PANIC_STOP without blindly re-enabling old listings and reminds /scan
    await dp.feed_update(bot, make_message_update("/resume", update_id=2))  # type: ignore[arg-type]
    resume_reply = bot.sent_messages[-1]
    assert "PANIC_STOP=false" in resume_reply
    assert "/scan" in resume_reply

    async with db_setup() as session:
        panic = await session.get(SystemSetting, "PANIC_STOP")
        assert panic is not None
        assert panic.value == "false"

        listings = (await session.scalars(select(DigisellerListing))).all()
        assert all(not listing.is_active for listing in listings)


async def test_panic_stop_with_real_digiseller_client_partial_failure_keeps_failed_active(
    db_setup, configured_settings, monkeypatch
):
    """Verify real DigisellerClient.set_product_active(pid, False) works while PANIC_STOP=true."""
    monkeypatch.setattr(settings, "DRY_RUN", False)

    async def _panic_checker() -> bool:
        async with db_setup() as session:
            row = await session.get(SystemSetting, "PANIC_STOP")
            return row is not None and row.value == "true"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/apilogin":
            return httpx.Response(200, json={"retval": 0, "token": "tok_test"})
        if request.url.path == "/api/product/edit/V2/status":
            if b"2002" in request.content:
                return httpx.Response(200, json={"retval": 500, "retdesc": "Simulated error"})
            return httpx.Response(200, json={"retval": 0})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    auth = DigisellerAuth(seller_id=123, api_key="secret_key")
    async with httpx.AsyncClient(transport=transport) as http:
        real_client = DigisellerClient(auth, http, panic_checker=_panic_checker)
        bot, dp = build_test_app(db_setup, digiseller_client=real_client)

        async with db_setup() as session:
            session.add_all(
                [
                    XboxGame(product_id="9NBLGGH00011", title="G1", us_list_price_usd=49.99),
                    XboxGame(product_id="9NBLGGH00012", title="G2", us_list_price_usd=49.99),
                ]
            )
            await session.flush()
            session.add_all(
                [
                    DigisellerListing(
                        digiseller_product_id=2001,
                        xbox_product_id="9NBLGGH00011",
                        current_price_usd=25.0,
                        is_active=True,
                    ),
                    DigisellerListing(
                        digiseller_product_id=2002,
                        xbox_product_id="9NBLGGH00012",
                        current_price_usd=25.0,
                        is_active=True,
                    ),
                ]
            )

        await dp.feed_update(bot, make_message_update("/panic_stop", update_id=1))  # type: ignore[arg-type]

    reply = bot.sent_messages[-1]
    assert "1/2" in reply
    assert "2002" in reply

    async with db_setup() as session:
        l1 = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 2001)
        )
        l2 = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 2002)
        )
        assert l1 is not None and l1.is_active is False
        assert l2 is not None and l2.is_active is True


# ------------------------------------------------------------------ #
#  5. /start, /help, /status & /accounts Tests                         #
# ------------------------------------------------------------------ #


async def test_start_help_status_and_accounts_reporting(db_setup, configured_settings):
    bot, dp = build_test_app(db_setup)

    async with db_setup() as session:
        session.add_all(
            [
                MSAccount(
                    email="alice.one@outlook.com",
                    encrypted_password="enc",
                    encrypted_totp_secret="enc",
                    proxy_url="socks5://u:p@10.0.0.10:1080",
                    balance_usd=300.0,
                    funding_rate=0.84,
                    gifts_sent_24h=2,
                    gifts_sent_14d=5,
                    status=MSAccountStatus.active.value,
                ),
                MSAccount(
                    email="bob.two@live.com",
                    encrypted_password="enc",
                    encrypted_totp_secret="enc",
                    proxy_url="socks5://u:p@10.0.0.11:1080",
                    balance_usd=200.0,
                    funding_rate=0.88,
                    gifts_sent_24h=1,
                    gifts_sent_14d=3,
                    status=MSAccountStatus.active.value,
                ),
                MSAccount(
                    email="cool.three@live.com",
                    encrypted_password="enc",
                    encrypted_totp_secret="enc",
                    proxy_url="socks5://u:p@10.0.0.12:1080",
                    balance_usd=900.0,
                    funding_rate=0.85,
                    gifts_sent_24h=3,
                    gifts_sent_14d=8,
                    status=MSAccountStatus.cooldown.value,
                ),
            ]
        )
        session.add(
            XboxGame(product_id="9NBLGGH00099", title="Status Game", us_list_price_usd=59.99)
        )
        await session.flush()
        session.add(
            DigisellerListing(
                digiseller_product_id=5001,
                xbox_product_id="9NBLGGH00099",
                current_price_usd=35.0,
                is_active=True,
            )
        )
        session.add_all(
            [
                Order(
                    invoice_id="INV-1",
                    unique_code="UC-1",
                    digiseller_product_id=5001,
                    xbox_product_id="9NBLGGH00099",
                    sell_price_usd=35.0,
                    status=OrderStatus.new.value,
                ),
                Order(
                    invoice_id="INV-2",
                    unique_code="UC-2",
                    digiseller_product_id=5001,
                    xbox_product_id="9NBLGGH00099",
                    sell_price_usd=35.0,
                    status=OrderStatus.processing.value,
                ),
                Order(
                    invoice_id="INV-3",
                    unique_code="UC-3",
                    digiseller_product_id=5001,
                    xbox_product_id="9NBLGGH00099",
                    sell_price_usd=35.0,
                    status=OrderStatus.delivered.value,  # closed, should not count as open
                ),
            ]
        )

    await dp.feed_update(bot, make_message_update("/start", update_id=1))  # type: ignore[arg-type]
    start_msg = bot.sent_messages[-1]
    assert "DRY_RUN: True" in start_msg
    assert "PANIC_STOP: False" in start_msg
    assert "/panic_stop" in start_msg

    await dp.feed_update(bot, make_message_update("/status", update_id=2))  # type: ignore[arg-type]
    status_msg = bot.sent_messages[-1]
    assert "Active accounts: 2 (total: 3)" in status_msg
    assert "$500.00" in status_msg
    assert "0.84 – 0.88" in status_msg
    assert "Active listings: 1" in status_msg
    assert "Open Orders" in status_msg and "(2)" in status_msg
    assert "new: 1" in status_msg
    assert "processing: 1" in status_msg

    await dp.feed_update(bot, make_message_update("/accounts", update_id=3))  # type: ignore[arg-type]
    acc_msg = bot.sent_messages[-1]
    assert "al***@outlook.com" in acc_msg
    assert "alice.one@outlook.com" not in acc_msg
    assert "gifts_24h/14d: 2/5" in acc_msg
    assert "status=cooldown" in acc_msg
    assert "$900.00 ⚠️" in acc_msg


# ------------------------------------------------------------------ #
#  6. Upgrade Tests: ENCRYPTION_KEY warning & Manual/Direct MS Accs    #
# ------------------------------------------------------------------ #


def test_env_example_and_startup_encryption_key_warning(monkeypatch):
    env_example = Path(__file__).resolve().parents[1] / ".env.example"
    content = env_example.read_text(encoding="utf-8")
    assert "ENCRYPTION_KEY=" in content
    assert "Fernet.generate_key()" in content

    logged_warnings: list[str] = []
    sink_id = logger.add(
        lambda msg: logged_warnings.append(str(msg)),
        level="WARNING",
    )
    try:
        monkeypatch.setattr(settings, "ENCRYPTION_KEY", "")
        assert warn_if_encryption_key_missing() is False
        assert any("ENCRYPTION_KEY is missing" in w for w in logged_warnings)

        logged_warnings.clear()
        monkeypatch.setattr(settings, "ENCRYPTION_KEY", "not-a-valid-key")
        assert warn_if_encryption_key_missing() is False
        assert any("ENCRYPTION_KEY is invalid" in w for w in logged_warnings)

        logged_warnings.clear()
        monkeypatch.setattr(
            settings,
            "ENCRYPTION_KEY",
            Fernet.generate_key().decode("ascii"),
        )
        assert warn_if_encryption_key_missing() is True
        assert logged_warnings == []
    finally:
        logger.remove(sink_id)


async def test_add_acc_optional_totp_and_proxy_skip_wizard_kv_and_accounts_display(
    db_setup, configured_settings
):
    fernet_key = configured_settings
    bot, dp = build_test_app(db_setup)

    # 1. Interactive FSM wizard with 'skip' for TOTP and 'no' for proxy
    wizard_steps = [
        "/add_acc",
        "OldAccountOne@Hotmail.com",
        "OldPass#1",
        "skip",  # TOTP skipped -> {"type": "manual"}
        "no",    # Proxy skipped -> direct://oldaccountone@hotmail.com
        "125.00",
        "default",
    ]
    for idx, text in enumerate(wizard_steps, start=1):
        await dp.feed_update(bot, make_message_update(text, update_id=idx))  # type: ignore[arg-type]

    assert "added successfully" in bot.sent_messages[-1]
    assert "Direct / Manual (بدون بروكسي)" in bot.sent_messages[-1]
    assert "Auth Mode: Manual" in bot.sent_messages[-1]

    # 2. key=value command with '-' / 'none' (and proxy_url before email)
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/add_acc proxy_url=none totp_secret=- email=OldAccountTwo@Live.com "
            "password=OldPass#2 balance_usd=60.00 funding_rate=0.87",
            update_id=20,
        ),
    )
    assert "added successfully" in bot.sent_messages[-1]
    assert "Direct / Manual (بدون بروكسي)" in bot.sent_messages[-1]

    # 3. Also add an OAuth2 and a TOTP account to verify /accounts Auth & Proxy labels
    async with db_setup() as session:
        from src.core.crypto import encrypt

        session.add_all(
            [
                MSAccount(
                    email="oauth.acc@outlook.com",
                    encrypted_password=encrypt("pw_oa", fernet_key),
                    encrypted_totp_secret=encrypt(
                        encode_outlook_oauth2_secret("RT_1", "CID_1"),
                        fernet_key,
                    ),
                    proxy_url="socks5://u:p@10.0.0.50:1080",
                    balance_usd=200.0,
                    funding_rate=0.85,
                ),
                MSAccount(
                    email="totp.acc@live.com",
                    encrypted_password=encrypt("pw_totp", fernet_key),
                    encrypted_totp_secret=encrypt(
                        encode_totp_secret("JBSWY3DPEHPK3PXP"),
                        fernet_key,
                    ),
                    proxy_url="http://u:p@10.0.0.51:8080",
                    balance_usd=180.0,
                    funding_rate=0.86,
                ),
            ]
        )

    async with db_setup() as session:
        acc1 = await session.scalar(
            select(MSAccount).where(MSAccount.email == "oldaccountone@hotmail.com")
        )
        acc2 = await session.scalar(
            select(MSAccount).where(MSAccount.email == "oldaccounttwo@live.com")
        )
        assert acc1 is not None and acc2 is not None
        assert acc1.proxy_url == "direct://oldaccountone@hotmail.com"
        assert acc2.proxy_url == "direct://oldaccounttwo@live.com"
        assert decrypt_account_secret(acc1, key=fernet_key) == {"type": "manual"}
        assert decrypt_account_secret(acc2, key=fernet_key) == {"type": "manual"}
        assert decrypt(acc1.encrypted_totp_secret, fernet_key) == encode_manual_secret()

    await dp.feed_update(bot, make_message_update("/accounts", update_id=30))  # type: ignore[arg-type]
    accounts_reply = bot.sent_messages[-1]
    assert "Direct / Manual (بدون بروكسي)" in accounts_reply
    assert "Auth: Manual" in accounts_reply
    assert "Auth: OAuth2" in accounts_reply
    assert "Auth: TOTP" in accounts_reply


async def test_add_acc_inline_skip_buttons_work(db_setup, configured_settings):
    fernet_key = configured_settings
    bot, dp = build_test_app(db_setup)

    await dp.feed_update(bot, make_message_update("/add_acc", update_id=1))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("inline.skip@live.com", update_id=2))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("InlinePass!1", update_id=3))  # type: ignore[arg-type]

    # Step 3 inline skip button
    cb_totp = Update(
        update_id=4,
        callback_query=CallbackQuery(
            id="cb_skip_totp",
            from_user=User(id=ADMIN_ID, is_bot=False, first_name="Tester"),
            chat_instance="ci_skip",
            data="add_acc_skip:totp_secret",
            message=Message(
                message_id=40,
                date=1700000000,
                chat=Chat(id=ADMIN_ID, type="private"),
                from_user=User(id=123456, is_bot=True, first_name="Bot"),
                text="3/6",
            ),
        ),
    )
    await dp.feed_update(bot, cb_totp)  # type: ignore[arg-type]
    assert "4/6" in bot.sent_messages[-1]

    # Step 4 inline skip button
    cb_proxy = Update(
        update_id=5,
        callback_query=CallbackQuery(
            id="cb_skip_proxy",
            from_user=User(id=ADMIN_ID, is_bot=False, first_name="Tester"),
            chat_instance="ci_skip",
            data="add_acc_skip:proxy_url",
            message=Message(
                message_id=41,
                date=1700000000,
                chat=Chat(id=ADMIN_ID, type="private"),
                from_user=User(id=123456, is_bot=True, first_name="Bot"),
                text="4/6",
            ),
        ),
    )
    await dp.feed_update(bot, cb_proxy)  # type: ignore[arg-type]
    assert "5/6" in bot.sent_messages[-1]

    await dp.feed_update(bot, make_message_update("90.00", update_id=6))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("0.85", update_id=7))  # type: ignore[arg-type]

    async with db_setup() as session:
        acc = await session.scalar(
            select(MSAccount).where(MSAccount.email == "inline.skip@live.com")
        )
        assert acc is not None
        assert acc.proxy_url == "direct://inline.skip@live.com"
        assert decrypt_account_secret(acc, key=fernet_key) == {"type": "manual"}


async def test_refill_plan_and_retire_acc_commands(db_setup, configured_settings):
    from src.core.crypto import encrypt

    fernet_key = configured_settings
    bot, dp = build_test_app(db_setup)

    async with db_setup() as session:
        acc_dust = MSAccount(
            email="dust15@live.com",
            encrypted_password=encrypt("Pass!1", key=fernet_key),
            encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
            proxy_url="direct://dust15@live.com",
            balance_usd=10.50,
            funding_rate=0.80,
            status=MSAccountStatus.active.value,
        )
        acc_zero = MSAccount(
            email="tiny@live.com",
            encrypted_password=encrypt("Pass!2", key=fernet_key),
            encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
            proxy_url="direct://tiny@live.com",
            balance_usd=0.45,
            funding_rate=0.80,
            status=MSAccountStatus.active.value,
        )
        session.add_all([acc_dust, acc_zero])
        session.add(
            XboxGame(
                product_id="9NREFILL0001",
                title="Target Drain Game",
                edition="Standard",
                us_list_price_usd=19.99,
                us_sale_price_usd=19.99,
                is_on_sale=True,
            )
        )
        session.add(
            DigisellerListing(
                digiseller_product_id=77001,
                xbox_product_id="9NREFILL0001",
                current_price_usd=24.00,
                is_active=True,
            )
        )
        await session.flush()
        dust_id = acc_dust.id
        zero_id = acc_zero.id

    await dp.feed_update(bot, make_message_update("/refill_plan", update_id=80))  # type: ignore[arg-type]
    plan_msg = bot.sent_messages[-1]
    assert f"#{dust_id}" in plan_msg
    # Balance $10.50 + $10 gift card = $20.50 -> buys $19.99 game -> leaves $0.51 (< $1.00 auto-retire!)
    assert "+$10 gift card" in plan_msg
    assert "Target Drain Game" in plan_msg
    assert "$0.51" in plan_msg
    assert f"/retire_acc {zero_id}" in plan_msg

    # Manually retire acc_dust via /retire_acc
    await dp.feed_update(bot, make_message_update(f"/retire_acc {dust_id}", update_id=81))  # type: ignore[arg-type]
    assert "retired_manual" in bot.sent_messages[-1]

    # Retire acc_zero (< $1.00 -> retired_zeroed)
    await dp.feed_update(bot, make_message_update(f"/retire_acc {zero_id}", update_id=82))  # type: ignore[arg-type]
    assert "retired_zeroed" in bot.sent_messages[-1]

    async with db_setup() as session:
        a1 = await session.get(MSAccount, dust_id)
        a2 = await session.get(MSAccount, zero_id)
        assert a1 is not None and a1.status == MSAccountStatus.disabled.value and a1.notes == "retired_manual"
        assert a2 is not None and a2.status == MSAccountStatus.disabled.value and a2.notes == "retired_zeroed"


# ------------------------------------------------------------------ #
#  7. Instant On-Demand /check <game title> Command Tests              #
# ------------------------------------------------------------------ #


async def test_check_command_usage_and_non_admin_blocked(db_setup, configured_settings):
    bot, dp = build_test_app(db_setup)

    # Non-admin cannot trigger /check
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/check Elden Ring", user_id=NON_ADMIN_ID, update_id=1),
    )
    assert bot.sent_messages == []

    # Admin sending /check without args gets usage instructions
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/check", user_id=ADMIN_ID, update_id=2),
    )
    assert len(bot.sent_messages) == 1
    assert "Usage: /check <game title>" in bot.sent_messages[-1]


async def test_check_command_profitable_stages_deal_card_with_active_account_rate(
    db_setup, configured_settings
):
    from src.core.crypto import encrypt
    from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

    fernet_key = configured_settings
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="rate79@outlook.com",
                encrypted_password=encrypt("Pass!79", key=fernet_key),
                encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
                proxy_url="direct://rate79@outlook.com",
                balance_usd=250.0,
                funding_rate=0.79,
                status=MSAccountStatus.active.value,
            )
        )

    sale_end = datetime.now(tz=timezone.utc) + timedelta(days=2)
    mock_xbox = MagicMock(spec=XboxCatalogClient)
    mock_xbox.search_xbox_product_by_title = AsyncMock(
        return_value=XboxGameData(
            product_id="9NWITCHER3US",
            title="The Witcher 3: Wild Hunt — Remastered",
            edition="Standard",
            us_list_price_usd=Decimal("39.99"),
            us_sale_price_usd=Decimal("14.99"),
            is_on_sale=True,
            sale_end_at=sale_end,
            is_giftable=True,
        )
    )
    mock_plati = MagicMock(spec=PlatiAnalyzer)
    mock_plati.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=9001,
                title="The Witcher 3: Wild Hunt XBOX KEY",
                price_usd=Decimal("22.99"),
                sales_count=48,
                seller_name="IgorDeRish",
                seller_id=701,
            ),
            CompetitorListing(
                product_id=9002,
                title="The Witcher 3: Wild Hunt Xbox Key US",
                price_usd=Decimal("24.50"),
                sales_count=15,
                seller_name="Seller2",
                seller_id=702,
            ),
            CompetitorListing(
                product_id=9003,
                title="The Witcher 3: Wild Hunt Xbox Key Global",
                price_usd=Decimal("26.00"),
                sales_count=9,
                seller_name="Seller3",
                seller_id=703,
            ),
        ]
    )

    bot, dp = build_test_app(
        db_setup,
        xbox_catalog=mock_xbox,
        plati_analyzer=mock_plati,
    )

    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/check The Witcher 3: Wild Hunt", update_id=10),
    )

    mock_xbox.search_xbox_product_by_title.assert_awaited_once_with("The Witcher 3: Wild Hunt")
    mock_plati.find_key_competitors.assert_awaited_once_with(
        "The Witcher 3: Wild Hunt — Remastered",
        edition="Standard",
        limit=3,
    )

    assert len(bot.calls) == 1
    card_msg = bot.calls[-1].text
    markup = bot.calls[-1].reply_markup
    assert markup is not None
    # Net cost: 14.99 * 0.79 = 11.8421 -> $11.84; Sell: 22.99 - 0.10 = $22.89;
    # Net profit: 22.89 - 14.99*0.79 - 22.89*0.05 = 22.89 - 11.8421 - 1.1445 = 9.9034 -> $9.90
    assert "The Witcher 3: Wild Hunt — Remastered" in card_msg
    assert "0.79" in card_msg
    assert "$11.84" in card_msg
    assert "#1: $22.99 (IgorDeRish, 48 sales) | #2: $24.50 | #3: $26.00" in card_msg
    assert "$22.89" in card_msg
    assert "$9.90" in card_msg

    async with db_setup() as session:
        game = await session.get(XboxGame, "9NWITCHER3US")
        opp = await session.scalar(
            select(MarketOpportunity).where(
                MarketOpportunity.xbox_product_id == "9NWITCHER3US"
            )
        )
        assert game is not None
        assert opp is not None
        assert opp.status == OpportunityStatus.pending_approval.value
        assert opp.effective_funding_rate == pytest.approx(0.79)
        assert opp.lowest_plati_key_price_usd == pytest.approx(22.99)
        assert opp.suggested_sell_price_usd == pytest.approx(22.89)
        assert opp.expected_net_profit_usd == pytest.approx(9.90)


async def test_check_command_unprofitable_and_no_match_show_breakdown_without_staging(
    db_setup, configured_settings
):
    from src.core.crypto import encrypt
    from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

    fernet_key = configured_settings
    # Even with low balance ($5.00), active DB account rate (0.79) is used for /check math
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="lowbal79@outlook.com",
                encrypted_password=encrypt("Pass!79", key=fernet_key),
                encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
                proxy_url="direct://lowbal79@outlook.com",
                balance_usd=5.0,
                funding_rate=0.79,
                status=MSAccountStatus.active.value,
            )
        )

    mock_xbox = MagicMock(spec=XboxCatalogClient)
    mock_xbox.search_xbox_product_by_title = AsyncMock(
        return_value=XboxGameData(
            product_id="9NRDR2ULT001",
            title="Red Dead Redemption 2: Ultimate Edition",
            edition="Ultimate",
            us_list_price_usd=Decimal("99.99"),
            us_sale_price_usd=Decimal("19.99"),
            is_on_sale=True,
            is_giftable=True,
        )
    )
    mock_plati = MagicMock(spec=PlatiAnalyzer)
    mock_plati.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=7101,
                title="Red Dead Redemption 2:Ultimate Edition XBOX ONE X|S KEY",
                price_usd=Decimal("15.98"),
                sales_count=42,
                seller_name="NeMeNi",
                seller_id=901,
            ),
            CompetitorListing(
                product_id=7102,
                title="RED DEAD REDEMPTION 2 ULTIMATE XBOX KEY",
                price_usd=Decimal("16.15"),
                sales_count=31,
                seller_name="SellerB",
                seller_id=902,
            ),
        ]
    )

    bot, dp = build_test_app(
        db_setup,
        xbox_catalog=mock_xbox,
        plati_analyzer=mock_plati,
    )

    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/check Red Dead Redemption 2: Ultimate Edition", update_id=20),
    )

    reply = bot.sent_messages[-1]
    # 19.99 * 0.79 = 15.7921 -> $15.79; Suggested = 15.88; Net profit = 15.88 - 15.7921 - 0.794 = -0.7061 -> $-0.71
    # Min sell price for $3.50 profit = (15.7921 + 3.50) / 0.95 = 20.3074 -> $20.31
    assert "Red Dead Redemption 2: Ultimate Edition" in reply
    assert "0.79" in reply
    assert "$15.79" in reply
    assert "$20.31" in reply
    assert "#1: $15.98 (NeMeNi, 42 sales) | #2: $16.15" in reply
    assert "$15.88" in reply
    assert "$-0.71" in reply
    assert "Not Profitable" in reply

    async with db_setup() as session:
        assert (await session.scalars(select(MarketOpportunity))).all() == []

    # No Xbox match case
    mock_xbox.search_xbox_product_by_title = AsyncMock(return_value=None)
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/check Unknown Nonexistent Game", update_id=21),
    )
    assert "No matching giftable Xbox US game found" in bot.sent_messages[-1]


async def test_cmd_link_manual_price_xbox_url_usage_hint_and_dynamic_db_rate(
    db_setup, configured_settings
):
    """Verify 1-step /link for manual listings (price-only, URL, pre-order URL+price, missing arg)."""
    from src.core.crypto import encrypt
    from src.core.schemas import DigisellerProduct
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

    fernet_key = configured_settings
    # Seed owner's real active MSAccount at funding_rate=0.70 + an AUTO_SYNC_IGNORED row
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="rate70@outlook.com",
                encrypted_password=encrypt("Pass!70", key=fernet_key),
                encrypted_totp_secret=encrypt('{"type": "manual"}', key=fernet_key),
                proxy_url="direct://rate70@outlook.com",
                balance_usd=500.0,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        session.add(SystemSetting(key="AUTO_SYNC_IGNORED:6420751", value="1"))

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.get_product_data = AsyncMock(
        return_value={
            "retval": 0,
            "product": {
                "id": 6420751,
                "name": "Grand Theft Auto VI Xbox Series X|S Key US",
                "prices": {"default": {"USD": "109.99"}},
            },
        }
    )
    mock_digi.get_bulk_products_info = AsyncMock(
        return_value={
            6420751: DigisellerProduct(
                product_id=6420751,
                name="Grand Theft Auto VI Xbox Series X|S Key US",
                price_usd=Decimal("109.99"),
                category_id=20884,
            )
        }
    )

    mock_xbox = MagicMock(spec=XboxCatalogClient)
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        return_value=XboxGameData(
            product_id="9PN8DW2WTFF8",
            title="Grand Theft Auto VI",
            edition="Standard",
            us_list_price_usd=Decimal("89.99"),
            us_sale_price_usd=None,
            is_on_sale=False,
            is_giftable=True,
        )
    )

    bot, dp = build_test_app(
        db_setup,
        digiseller_client=mock_digi,
        xbox_catalog=mock_xbox,
    )

    # 1. Missing price/URL -> 2-line usage hint with exact /link 6420751 99.99 example
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/link 6420751", update_id=50),
    )
    hint_msg = bot.sent_messages[-1]
    assert len(hint_msg.splitlines()) == 2
    assert "/link 6420751 99.99" in hint_msg

    # 2. Price-only link -> creates MANUAL642075 + clears AUTO_SYNC_IGNORED + uses live DB rate 0.70
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/link 6420751 99.99", update_id=51),
    )
    reply_price = bot.sent_messages[-1]
    assert "#6420751" in reply_price
    assert "Automatic Order Fulfillment Cards + Repricer" in reply_price
    assert "MANUAL642075" in reply_price
    assert "$109.99" in reply_price
    assert "$99.99" in reply_price
    assert "0.7000" in reply_price  # live active DB funding rate, NOT 0.85
    # 99.99 * 0.70 = 69.993 -> breakeven 69.993 / 0.95 = 73.68; floor (69.993 + 3.50)/0.95 = 77.37
    assert "$73.68" in reply_price
    assert "$77.37" in reply_price

    async with db_setup() as session:
        assert await session.get(SystemSetting, "AUTO_SYNC_IGNORED:6420751") is None
        game = await session.get(XboxGame, "MANUAL642075")
        assert game is not None
        assert game.us_list_price_usd == 99.99
        assert game.us_sale_price_usd == 99.99
        listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == 6420751
            )
        )
        assert listing is not None
        assert listing.is_active is True
        assert listing.fulfillment_mode == "on_demand"
        assert listing.xbox_product_id == "MANUAL642075"

    # 3. Xbox URL link -> hydrates via fetch_product_metadata_relaxed and upgrades listing link
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/link 6420751 https://www.xbox.com/en-us/games/store/-/9PN8DW2WTFF8",
            update_id=52,
        ),
    )
    mock_xbox.fetch_product_metadata_relaxed.assert_awaited_once_with("9PN8DW2WTFF8")
    reply_url = bot.sent_messages[-1]
    assert "9PN8DW2WTFF8" in reply_url
    assert "$89.99" in reply_url

    # 4. Xbox URL with unpriced pre-order falls back to explicit optional price arg
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(return_value=None)
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/link 6420752 https://www.xbox.com/en-us/games/store/-/9PN8DW2WTFF8 99.99",
            update_id=53,
        ),
    )
    # 9PN8DW2WTFF8 is already linked to 6420751 -> returns explicit conflict guard without crashing
    assert "already linked" in bot.sent_messages[-1]

    # Clean new pre-order product via bulk fallback (when get_product_data raises)
    mock_digi.get_product_data = AsyncMock(side_effect=RuntimeError("unlisted"))
    mock_digi.get_bulk_products_info = AsyncMock(
        return_value={
            6420999: DigisellerProduct(
                product_id=6420999,
                name="Preorder Title #6420999",
                price_usd=Decimal("119.99"),
                category_id=20884,
            )
        }
    )
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/link 6420999 https://www.xbox.com/en-us/games/store/-/9PN8PREORDER 99.99",
            update_id=54,
        ),
    )
    assert "#6420999" in bot.sent_messages[-1]
    assert "9PN8PREORDER" in bot.sent_messages[-1]
    assert "$119.99" in bot.sent_messages[-1]
    assert "$99.99" in bot.sent_messages[-1]


# ------------------------------------------------------------------ #
#  8. Quick Admin-to-Buyer Digiseller Chat (/chat & order_chat:)       #
# ------------------------------------------------------------------ #


async def test_chat_command_and_serverless_order_chat_inline_reply_flow(
    db_setup, configured_settings, monkeypatch
):
    import json as _json
    import time as _time
    from src.modules.telegram_bot.handlers import (
        ADMIN_CHAT_REPLY_PREFIX,
        ADMIN_CHAT_REPLY_TTL_SECONDS,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.reply_to_chat = AsyncMock(return_value=None)

    bot, dp1 = build_test_app(db_setup, digiseller_client=mock_digi)

    # 1. Non-admin /chat and order_chat: callback blocked strictly
    await dp1.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/chat 99887766 Hello", user_id=NON_ADMIN_ID, update_id=1),
    )
    await dp1.feed_update(
        bot,  # type: ignore[arg-type]
        make_callback_update("order_chat:99887766", user_id=NON_ADMIN_ID, update_id=2),
    )
    assert bot.sent_messages == []
    mock_digi.reply_to_chat.assert_not_awaited()

    # 2. /chat without enough args shows usage hint
    await dp1.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/chat 99887766", user_id=ADMIN_ID, update_id=3),
    )
    assert "Usage: /chat <invoice_id> <message>" in bot.sent_messages[-1]
    mock_digi.reply_to_chat.assert_not_awaited()

    # 3. /chat <invoice_id> <message> posts directly to Digiseller order chat
    await dp1.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "/chat 99887766 Hello! Please check your Xbox account region.",
            user_id=ADMIN_ID,
            update_id=4,
        ),
    )
    mock_digi.reply_to_chat.assert_awaited_once_with(
        "99887766", "Hello! Please check your Xbox account region."
    )
    assert "99887766" in bot.sent_messages[-1]
    assert "Sent message to Digiseller order chat" in bot.sent_messages[-1]

    # 4. Clicking order_chat:{invoice_id} persists SystemSetting(ADMIN_CHAT_REPLY:{admin_id}) with 30-min TTL
    cb_reply = Update(
        update_id=5,
        callback_query=CallbackQuery(
            id="cb_order_chat_1",
            from_user=User(id=ADMIN_ID, is_bot=False, first_name="Admin"),
            chat_instance="ci_chat",
            data="order_chat:88776655",
            message=Message(
                message_id=50,
                date=1700000000,
                chat=Chat(id=ADMIN_ID, type="private"),
                from_user=User(id=123456, is_bot=True, first_name="Bot"),
                text="Fulfillment Card",
            ),
        ),
    )
    before_ts = _time.time()
    await dp1.feed_update(bot, cb_reply)  # type: ignore[arg-type]
    assert "88776655" in bot.sent_messages[-1]
    assert "/cancel" in bot.sent_messages[-1]

    async with db_setup() as session:
        row = await session.get(SystemSetting, f"{ADMIN_CHAT_REPLY_PREFIX}{ADMIN_ID}")
        assert row is not None
        payload = _json.loads(row.value)
        assert payload["invoice_id"] == "88776655"
        ttl_remaining = float(payload["expires_at"]) - before_ts
        assert (ADMIN_CHAT_REPLY_TTL_SECONDS - 10) <= ttl_remaining <= (ADMIN_CHAT_REPLY_TTL_SECONDS + 10)

    # 5. Simulate Vercel Serverless cold start (fresh Dispatcher + wiped MemoryStorage)
    bot2, dp2 = build_test_app(db_setup, digiseller_client=mock_digi)
    await dp2.feed_update(
        bot2,  # type: ignore[arg-type]
        make_message_update(
            "Thanks! Please paste your 16-char unique_code here.",
            user_id=ADMIN_ID,
            update_id=6,
        ),
    )
    mock_digi.reply_to_chat.assert_any_await(
        "88776655", "Thanks! Please paste your 16-char unique_code here."
    )
    assert "88776655" in bot2.sent_messages[-1]
    assert "Sent message to Digiseller order chat" in bot2.sent_messages[-1]

    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{ADMIN_CHAT_REPLY_PREFIX}{ADMIN_ID}") is None

    # 6. /cancel aborts pending ADMIN_CHAT_REPLY across cold starts without calling reply_to_chat
    cb_cancel = Update(
        update_id=7,
        callback_query=CallbackQuery(
            id="cb_order_chat_2",
            from_user=User(id=ADMIN_ID, is_bot=False, first_name="Admin"),
            chat_instance="ci_chat",
            data="order_chat:77665544",
            message=Message(
                message_id=51,
                date=1700000000,
                chat=Chat(id=ADMIN_ID, type="private"),
                from_user=User(id=123456, is_bot=True, first_name="Bot"),
                text="Delivered",
            ),
        ),
    )
    await dp2.feed_update(bot2, cb_cancel)  # type: ignore[arg-type]

    bot3, dp3 = build_test_app(db_setup, digiseller_client=mock_digi)
    await dp3.feed_update(
        bot3,  # type: ignore[arg-type]
        make_message_update("/cancel", user_id=ADMIN_ID, update_id=8),
    )
    assert "Operation cancelled" in bot3.sent_messages[-1]
    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{ADMIN_CHAT_REPLY_PREFIX}{ADMIN_ID}") is None
    assert mock_digi.reply_to_chat.await_count == 2

    # 7. Expired ADMIN_CHAT_REPLY intent is cleaned up cleanly and ignored
    async with db_setup() as session:
        session.add(
            SystemSetting(
                key=f"{ADMIN_CHAT_REPLY_PREFIX}{ADMIN_ID}",
                value=_json.dumps({"invoice_id": "66554433", "expires_at": _time.time() - 5}),
            )
        )
    await dp3.feed_update(
        bot3,  # type: ignore[arg-type]
        make_message_update("Random message after expiry", user_id=ADMIN_ID, update_id=9),
    )
    assert mock_digi.reply_to_chat.await_count == 2
    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{ADMIN_CHAT_REPLY_PREFIX}{ADMIN_ID}") is None


@pytest.mark.asyncio
async def test_listings_shows_paused_block_and_unpause_command_and_callback(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify:
      1. /listings displays ⏸️ Paused Listings below active ones with inline button
         `unpause_listing:{pid}`.
      2. /unpause <pid> checks live Xbox US price, MS account coverage & breakeven
         safety via locked pricing.py, activates listing, clears LISTING_PAUSE_REASON,
         and returns confirmation.
      3. /unpause blocks activation if active MS accounts cannot cover live Xbox cost or
         current sell price is below breakeven.
      4. `unpause_listing:{pid}` inline callback works identically.
    """
    from src.modules.market_scanner.scanner_service import (
        listing_pause_reason_key,
        save_listing_pause_reason,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.70)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="unpause@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="socks5://u:p@127.0.0.1:1080",
                balance_usd=45.00,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NACTIVE0001",
                    title="Active Listed Game",
                    edition="Standard",
                    us_list_price_usd=49.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NPAUSED0002",
                    title="Paused Profitable Game",
                    edition="Deluxe",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=30.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NLOWMNY0003",
                    title="Too Costly Paused Game",
                    edition="Ultimate",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=60.00,  # > $45 MS balance
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NLOSS000004",
                    title="Loss Making Paused Game",
                    edition="Standard",
                    us_list_price_usd=40.00,
                    us_sale_price_usd=40.00,  # breakeven > $25 sell price
                    is_on_sale=False,
                ),
            ]
        )
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=710001,
                    xbox_product_id="9NACTIVE0001",
                    current_price_usd=25.00,
                    is_active=True,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=710002,
                    xbox_product_id="9NPAUSED0002",
                    current_price_usd=30.00,  # profit: 30*0.95 - 30*0.70 = +$7.50
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=710003,
                    xbox_product_id="9NLOWMNY0003",
                    current_price_usd=55.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=710004,
                    xbox_product_id="9NLOSS000004",
                    current_price_usd=25.00,  # breakeven is 29.48 -> loss!
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await save_listing_pause_reason(
            session, 710002, reason="sale_expiring_soon", xbox_product_id="9NPAUSED0002"
        )
        await save_listing_pause_reason(
            session, 710003, reason="low_balance", xbox_product_id="9NLOWMNY0003"
        )
        await session.commit()

    live_map = {
        "9NPAUSED0002": XboxGameData(
            product_id="9NPAUSED0002",
            title="Paused Profitable Game",
            edition="Deluxe",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("30.00"),
            is_on_sale=True,
            sale_end_at=datetime.now(tz=timezone.utc) + timedelta(days=3),
            is_giftable=True,
        ),
        "9NLOWMNY0003": XboxGameData(
            product_id="9NLOWMNY0003",
            title="Too Costly Paused Game",
            edition="Ultimate",
            us_list_price_usd=Decimal("69.99"),
            us_sale_price_usd=Decimal("60.00"),
            is_on_sale=True,
            is_giftable=True,
        ),
        "9NLOSS000004": XboxGameData(
            product_id="9NLOSS000004",
            title="Loss Making Paused Game",
            edition="Standard",
            us_list_price_usd=Decimal("40.00"),
            us_sale_price_usd=None,
            is_on_sale=False,
            is_giftable=True,
        ),
    }

    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=lambda pid: live_map.get(pid))
    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})

    bot, dp = build_test_app(db_setup, digiseller_client=mock_digi, xbox_catalog=mock_xbox)

    # 1. /listings displays both Active and ⏸️ Paused Listings + inline button
    await dp.feed_update(bot, make_message_update("/listings", user_id=ADMIN_ID, update_id=101))  # type: ignore[arg-type]
    listings_text = bot.sent_messages[-1]
    assert "710001" in listings_text
    assert "⏸️ Paused Listings" in listings_text
    assert "710002" in listings_text
    assert "sale_expiring_soon" in listings_text
    markup = bot.calls[-1].reply_markup
    assert markup is not None
    cb_datas = [
        btn.callback_data
        for row in markup.inline_keyboard
        for btn in row
        if btn.callback_data
    ]
    assert "unpause_listing:710002" in cb_datas

    # 2. /unpause blocks low MS balance & loss-making listings
    await dp.feed_update(bot, make_message_update("/unpause 710003", user_id=ADMIN_ID, update_id=102))  # type: ignore[arg-type]
    assert "no active eligible MS account can cover" in bot.sent_messages[-1]
    await dp.feed_update(bot, make_message_update("/unpause 710004", user_id=ADMIN_ID, update_id=103))  # type: ignore[arg-type]
    assert "below mathematical breakeven" in bot.sent_messages[-1]
    mock_digi.set_product_active.assert_not_awaited()

    # 3. /unpause 710002 succeeds -> activates on Digiseller & clears LISTING_PAUSE_REASON
    await dp.feed_update(bot, make_message_update("/unpause 710002", user_id=ADMIN_ID, update_id=104))  # type: ignore[arg-type]
    unpause_reply = bot.sent_messages[-1]
    assert "Listing Re-Activated" in unpause_reply
    assert "#710002" in unpause_reply
    assert "$30.00" in unpause_reply
    mock_digi.set_product_active.assert_awaited_once_with(710002, True)

    async with db_setup() as session:
        l2 = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 710002)
        )
        assert l2 is not None and l2.is_active is True
        assert await session.get(SystemSetting, listing_pause_reason_key(710002)) is None

        # Re-pause 710002 manually in DB to test inline callback button too
        l2.is_active = False
        await save_listing_pause_reason(
            session, 710002, reason="sale_expired", xbox_product_id="9NPAUSED0002"
        )
        await session.commit()

    # 4. Callback `unpause_listing:710002` unpauses cleanly
    cb_upd = make_callback_update("unpause_listing:710002", user_id=ADMIN_ID, update_id=105)
    await dp.feed_update(bot, cb_upd)  # type: ignore[arg-type]
    assert mock_digi.set_product_active.await_count == 2
    assert "Listing Re-Activated" in bot.sent_messages[-1]
    assert "#710002" in bot.sent_messages[-1]
    async with db_setup() as session:
        l2_after = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 710002)
        )
        assert l2_after is not None and l2_after.is_active is True
        assert await session.get(SystemSetting, listing_pause_reason_key(710002)) is None


@pytest.mark.asyncio
async def test_unpause_all_command_evaluates_paces_and_summarizes(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify /unpause_all:
      1. Registered in ADMIN_COMMANDS.
      2. Re-evaluates all automatically paused on_demand listings (skipping manually
         paused, AUTO_SYNC_IGNORED, and stocked listings).
      3. Paces Digiseller set_product_active calls (0.5s) when >5 listings qualify.
      4. Prints compact summary: Reactivated: X | Still paused: Y (reasons).
    """
    from src.modules.market_scanner import scanner_service as scanner_mod
    from src.modules.market_scanner.scanner_service import (
        listing_pause_reason_key,
        save_listing_pause_reason,
    )
    from src.modules.telegram_bot.bot import ADMIN_COMMANDS

    assert any(c.command == "unpause_all" for c in ADMIN_COMMANDS)

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.70)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(scanner_mod.asyncio, "sleep", fake_sleep)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="unpauseall@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://unpauseall@outlook.com",
                balance_usd=45.00,
                funding_rate=0.70,
                gifts_sent_24h=0,
                gifts_sent_14d=0,
                status=MSAccountStatus.active.value,
            )
        )

        games = []
        listings = []
        live_map: dict[str, XboxGameData] = {}
        # 6 eligible auto-paused on_demand listings (triggers >5 pacing!)
        for idx in range(1, 7):
            xid = f"9NELIGIBLE0{idx}"
            pid = 820000 + idx
            games.append(
                XboxGame(
                    product_id=xid,
                    title=f"Eligible Game {idx}",
                    edition="Standard",
                    us_list_price_usd=39.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                )
            )
            listings.append(
                DigisellerListing(
                    digiseller_product_id=pid,
                    xbox_product_id=xid,
                    current_price_usd=25.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                )
            )
            live_map[xid] = XboxGameData(
                product_id=xid,
                title=f"Eligible Game {idx}",
                edition="Standard",
                us_list_price_usd=Decimal("39.99"),
                us_sale_price_usd=Decimal("20.00"),
                is_on_sale=True,
                sale_end_at=datetime.now(tz=timezone.utc) + timedelta(days=3),
                is_giftable=True,
            )

        # 1 low_balance + 1 below_breakeven + 1 manual pause (no LISTING_PAUSE_REASON)
        games.extend(
            [
                XboxGame(
                    product_id="9NTOOCOSTLY1",
                    title="Too Costly Game",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=60.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NBELOWEVEN1",
                    title="Below Breakeven Game",
                    edition="Standard",
                    us_list_price_usd=40.00,
                    is_on_sale=False,
                ),
                XboxGame(
                    product_id="9NMANPAUSE01",
                    title="Manual Paused Game",
                    edition="Standard",
                    us_list_price_usd=20.00,
                    is_on_sale=False,
                ),
            ]
        )
        listings.extend(
            [
                DigisellerListing(
                    digiseller_product_id=820101,
                    xbox_product_id="9NTOOCOSTLY1",
                    current_price_usd=55.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=820102,
                    xbox_product_id="9NBELOWEVEN1",
                    current_price_usd=25.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=820103,
                    xbox_product_id="9NMANPAUSE01",
                    current_price_usd=25.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        live_map["9NTOOCOSTLY1"] = XboxGameData(
            product_id="9NTOOCOSTLY1",
            title="Too Costly Game",
            edition="Standard",
            us_list_price_usd=Decimal("69.99"),
            us_sale_price_usd=Decimal("60.00"),
            is_on_sale=True,
            is_giftable=True,
        )
        live_map["9NBELOWEVEN1"] = XboxGameData(
            product_id="9NBELOWEVEN1",
            title="Below Breakeven Game",
            edition="Standard",
            us_list_price_usd=Decimal("40.00"),
            is_on_sale=False,
            is_giftable=True,
        )

        session.add_all(games)
        session.add_all(listings)
        await session.flush()

        for idx in range(1, 7):
            await save_listing_pause_reason(
                session, 820000 + idx, reason="quota_exhausted", xbox_product_id=f"9NELIGIBLE0{idx}"
            )
        await save_listing_pause_reason(
            session, 820101, reason="low_balance", xbox_product_id="9NTOOCOSTLY1"
        )
        await save_listing_pause_reason(
            session, 820102, reason="negative_margin", xbox_product_id="9NBELOWEVEN1"
        )
        await session.commit()

    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=lambda p: live_map.get(p))
    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})

    bot, dp = build_test_app(db_setup, digiseller_client=mock_digi, xbox_catalog=mock_xbox)
    await dp.feed_update(bot, make_message_update("/unpause_all", user_id=ADMIN_ID, update_id=301))  # type: ignore[arg-type]

    reply = bot.sent_messages[-1]
    assert "Reactivated: 6 | Still paused: 2" in reply
    assert "low_balance: 1" in reply
    assert "below_breakeven: 1" in reply
    assert mock_digi.set_product_active.await_count == 6
    assert sleeps == [0.5, 0.5, 0.5, 0.5, 0.5]

    async with db_setup() as session:
        for idx in range(1, 7):
            pid = 820000 + idx
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is True
            assert await session.get(SystemSetting, listing_pause_reason_key(pid)) is None

        # Manual pause & failed ones remain inactive
        for pid in (820101, 820102, 820103):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is False


@pytest.mark.asyncio
async def test_unpause_all_reactivates_quota_exhausted_when_account_over_soft_cap(
    db_setup, configured_settings, monkeypatch
):
    """
    Active MSAccount #1 ($98.07) with gifts_24h=4 (over soft cap 3) MUST still allow
    /unpause_all to reactivate listings previously paused with 'quota_exhausted'.
    """
    from src.modules.market_scanner.scanner_service import (
        listing_pause_reason_key,
        save_listing_pause_reason,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.70)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_24H", 3)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_14D", 8)

    async with db_setup() as session:
        session.add(
            MSAccount(
                id=1,
                email="overquota98@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://overquota98@outlook.com",
                balance_usd=98.07,
                funding_rate=0.70,
                gifts_sent_24h=4,
                gifts_sent_14d=7,
                last_gift_at=datetime.now(tz=timezone.utc) - timedelta(hours=1),
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NQUOTAUNP01",
                    title="Quota Paused Game 1",
                    edition="Standard",
                    us_list_price_usd=49.99,
                    us_sale_price_usd=29.99,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NQUOTAUNP02",
                    title="Quota Paused Game 2",
                    edition="Deluxe",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=45.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NLOWBALUN03",
                    title="Still Too Expensive",
                    edition="Standard",
                    us_list_price_usd=120.00,
                    is_on_sale=False,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=830001,
                    xbox_product_id="9NQUOTAUNP01",
                    current_price_usd=35.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=830002,
                    xbox_product_id="9NQUOTAUNP02",
                    current_price_usd=52.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=830003,
                    xbox_product_id="9NLOWBALUN03",
                    current_price_usd=140.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
            ]
        )
        await save_listing_pause_reason(
            session, 830001, reason="quota_exhausted", xbox_product_id="9NQUOTAUNP01"
        )
        await save_listing_pause_reason(
            session, 830002, reason="quota_exhausted", xbox_product_id="9NQUOTAUNP02"
        )
        await save_listing_pause_reason(
            session, 830003, reason="low_balance", xbox_product_id="9NLOWBALUN03"
        )
        await session.commit()

    live_map = {
        "9NQUOTAUNP01": XboxGameData(
            product_id="9NQUOTAUNP01",
            title="Quota Paused Game 1",
            edition="Standard",
            us_list_price_usd=Decimal("49.99"),
            us_sale_price_usd=Decimal("29.99"),
            is_on_sale=True,
            sale_end_at=datetime.now(tz=timezone.utc) + timedelta(days=3),
            is_giftable=True,
        ),
        "9NQUOTAUNP02": XboxGameData(
            product_id="9NQUOTAUNP02",
            title="Quota Paused Game 2",
            edition="Deluxe",
            us_list_price_usd=Decimal("59.99"),
            us_sale_price_usd=Decimal("45.00"),
            is_on_sale=True,
            sale_end_at=datetime.now(tz=timezone.utc) + timedelta(days=3),
            is_giftable=True,
        ),
        "9NLOWBALUN03": XboxGameData(
            product_id="9NLOWBALUN03",
            title="Still Too Expensive",
            edition="Standard",
            us_list_price_usd=Decimal("120.00"),
            is_on_sale=False,
            is_giftable=True,
        ),
    }

    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=lambda p: live_map.get(p))
    mock_digi = MagicMock()
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})

    bot, dp = build_test_app(db_setup, digiseller_client=mock_digi, xbox_catalog=mock_xbox)
    await dp.feed_update(bot, make_message_update("/unpause_all", user_id=ADMIN_ID, update_id=311))  # type: ignore[arg-type]

    reply = bot.sent_messages[-1]
    assert "Reactivated: 2 | Still paused: 1" in reply
    assert "low_balance: 1" in reply
    assert "quota_exhausted" not in reply
    mock_digi.set_product_active.assert_any_await(830001, True)
    mock_digi.set_product_active.assert_any_await(830002, True)

    async with db_setup() as session:
        for pid in (830001, 830002):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is True
            assert await session.get(SystemSetting, listing_pause_reason_key(pid)) is None


@pytest.mark.asyncio
async def test_send_family_offer_callback_posts_en_ru_template_to_digiseller_chat(
    db_setup, configured_settings, monkeypatch
):
    from src.core.crypto import encrypt
    from src.modules.ms_gifter_worker.assisted_fulfillment import (
        dispatch_assisted_order,
        format_family_delivery_offer_message,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_24H", 3)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_14D", 8)
    fernet_key = configured_settings

    async with db_setup() as session:
        acc = MSAccount(
            id=1,
            email="familycb@outlook.com",
            encrypted_password=encrypt("FamPass!1", fernet_key),
            encrypted_totp_secret=encrypt(encode_manual_secret(), fernet_key),
            proxy_url="direct://familycb@outlook.com",
            balance_usd=98.07,
            funding_rate=0.70,
            gifts_sent_24h=4,
            gifts_sent_14d=7,
            last_gift_at=datetime.now(tz=timezone.utc) - timedelta(hours=1),
            status=MSAccountStatus.active.value,
        )
        game = XboxGame(
            product_id="9NFAMILYCB01",
            title="Red Dead Redemption 2",
            us_list_price_usd=59.99,
            us_sale_price_usd=19.79,
            is_on_sale=True,
        )
        session.add_all([acc, game])
        await session.flush()

        order = Order(
            invoice_id="INV-FAM-CB-1",
            unique_code="A1B2C3D4E5F60718",
            digiseller_product_id=840001,
            xbox_product_id="9NFAMILYCB01",
            sell_price_usd=25.99,
            status=OrderStatus.new.value,
        )
        session.add(order)
        await session.flush()
        order_id = order.id

    mock_digi = MagicMock()
    mock_digi.reply_to_chat = AsyncMock(return_value=None)
    bot, dp = build_test_app(db_setup, digiseller_client=mock_digi)

    async with db_setup() as session:
        assigned_id = await dispatch_assisted_order(session, order_id, bot)
        assert assigned_id == 1

    card_text = bot.sent_messages[-1]
    assert "⚠️ Soft Gift Quota Reached (4/7)" in card_text
    card_markup = bot.calls[-1].reply_markup
    assert card_markup is not None
    assert any(
        btn.text == "👨👩👧 إرسال عرض Family للعميل"
        and btn.callback_data == f"send_family_offer:{order_id}"
        for row in card_markup.inline_keyboard
        for btn in row
    )

    # Non-admin user is blocked
    await dp.feed_update(
        bot,
        make_callback_update(f"send_family_offer:{order_id}", user_id=NON_ADMIN_ID, update_id=400),  # type: ignore[arg-type]
    )
    mock_digi.reply_to_chat.assert_not_awaited()

    # Admin clicks [👨👩👧 إرسال عرض Family للعميل]
    await dp.feed_update(
        bot,
        make_callback_update(f"send_family_offer:{order_id}", user_id=ADMIN_ID, update_id=401),  # type: ignore[arg-type]
    )

    expected_url = "https://www.xbox.com/en-US/games/store/-/9NFAMILYCB01"
    mock_digi.reply_to_chat.assert_awaited_once()
    sent_inv, sent_msg = mock_digi.reply_to_chat.await_args.args
    assert sent_inv == "INV-FAM-CB-1"
    assert sent_msg == format_family_delivery_offer_message(expected_url)
    assert '"You can open the Xbox link"' in sent_msg
    assert "Incognito / Private browser window" in sent_msg
    assert expected_url in sent_msg

    admin_confirm = bot.sent_messages[-1]
    assert f"Order #{order_id}." in admin_confirm
    assert '"You can open the Xbox link"' in admin_confirm
    assert "[✅ تم التسليم يدوياً]" in admin_confirm


@pytest.mark.asyncio
async def test_unpause_all_skips_live_on_digiseller_clears_stocked_and_enforces_35s_budget(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify /unpause_all:
      1. Fetches live Digiseller product status ONCE via get_bulk_products_info (list2).
      2. Skips set_product_active write calls for listings already ON on Digiseller while
         committing is_active=True and deleting LISTING_PAUSE_REASON:{pid}.
      3. Automatically clears stale 'low_balance' flags on stocked listings with stock > 0
         (e.g. #6445070 FC 27 Standard) and clears Paused Listings in /listings.
      4. Enforces 35-second wall-clock budget, committing completed items and reporting
         'Reactivated: X | Remaining: Y — send /unpause_all once more to finish'.
    """
    from src.core.schemas import DigisellerProduct
    from src.db.models import InventoryLot
    from src.modules.market_scanner.scanner_service import (
        listing_pause_reason_key,
        save_listing_pause_reason,
    )
    from src.modules.telegram_bot import handlers as handlers_mod

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)

    now = datetime.now(tz=timezone.utc)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="unpausefast@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://unpausefast@outlook.com",
                balance_usd=30.00,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NLIVEON0001",
                    title="Already Live On Digiseller",
                    edition="Standard",
                    us_list_price_usd=29.99,
                    us_sale_price_usd=15.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=4),
                ),
                XboxGame(
                    product_id="9NLIVEOFF002",
                    title="Needs Enable On Digiseller",
                    edition="Standard",
                    us_list_price_usd=29.99,
                    us_sale_price_usd=15.00,
                    is_on_sale=True,
                    sale_end_at=now + timedelta(days=4),
                ),
                XboxGame(
                    product_id="9NFC27STOCKH",
                    title="EA SPORTS FC 27 Standard",
                    edition="Standard",
                    us_list_price_usd=69.99,
                    is_on_sale=False,
                ),
            ]
        )
        await session.flush()

        lot_fc = InventoryLot(
            xbox_product_id="9NFC27STOCKH",
            digiseller_product_id=6445070,
            supplier_channel="manual_stock",
            quantity_total=5,
            quantity_remaining=5,
            unit_cost_usd=27.65,
            purchased_at=now,
        )
        session.add(lot_fc)
        await session.flush()

        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=840001,
                    xbox_product_id="9NLIVEON0001",
                    current_price_usd=18.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=840002,
                    xbox_product_id="9NLIVEOFF002",
                    current_price_usd=18.00,
                    is_active=False,
                    fulfillment_mode="on_demand",
                ),
                DigisellerListing(
                    digiseller_product_id=6445070,
                    xbox_product_id="9NFC27STOCKH",
                    current_price_usd=35.00,
                    is_active=False,
                    fulfillment_mode="stocked",
                    cost_basis_usd=27.65,
                    inventory_lot_id=lot_fc.id,
                ),
            ]
        )
        await save_listing_pause_reason(
            session, 840001, reason="sale_expired", xbox_product_id="9NLIVEON0001"
        )
        await save_listing_pause_reason(
            session, 840002, reason="sale_expired", xbox_product_id="9NLIVEOFF002"
        )
        await save_listing_pause_reason(
            session, 6445070, reason="low_balance", xbox_product_id="9NFC27STOCKH"
        )
        await session.commit()

    live_map = {
        "9NLIVEON0001": XboxGameData(
            product_id="9NLIVEON0001",
            title="Already Live On Digiseller",
            edition="Standard",
            us_list_price_usd=Decimal("29.99"),
            us_sale_price_usd=Decimal("15.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=4),
            is_giftable=True,
        ),
        "9NLIVEOFF002": XboxGameData(
            product_id="9NLIVEOFF002",
            title="Needs Enable On Digiseller",
            edition="Standard",
            us_list_price_usd=Decimal("29.99"),
            us_sale_price_usd=Decimal("15.00"),
            is_on_sale=True,
            sale_end_at=now + timedelta(days=4),
            is_giftable=True,
        ),
    }
    mock_xbox = MagicMock()
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(side_effect=lambda p: live_map.get(p))

    mock_digi = MagicMock()
    mock_digi.get_bulk_products_info = AsyncMock(
        return_value={
            840001: DigisellerProduct(
                product_id=840001,
                name="Already Live On Digiseller",
                price_usd=Decimal("18.00"),
                category_id=20887,
                is_active=True,
            ),
            840002: DigisellerProduct(
                product_id=840002,
                name="Needs Enable On Digiseller",
                price_usd=Decimal("18.00"),
                category_id=20887,
                is_active=False,
            ),
            6445070: DigisellerProduct(
                product_id=6445070,
                name="EA SPORTS FC 27 Standard",
                price_usd=Decimal("35.00"),
                category_id=20887,
                is_active=False,
            ),
        }
    )
    mock_digi.set_product_active = AsyncMock(return_value={"retval": 0})

    bot, dp = build_test_app(db_setup, digiseller_client=mock_digi, xbox_catalog=mock_xbox)
    await dp.feed_update(bot, make_message_update("/unpause_all", user_id=ADMIN_ID, update_id=410))  # type: ignore[arg-type]

    reply = bot.sent_messages[-1]
    assert "Reactivated: 3 | Still paused: 0" in reply
    assert "Already ON on Digiseller" in reply
    # 1 batch list2 fetch; set_product_active skipped for 840001 and called ONLY for 840002 & 6445070
    mock_digi.get_bulk_products_info.assert_awaited_once()
    called_pids = [call.args[0] for call in mock_digi.set_product_active.await_args_list]
    assert called_pids == [840002, 6445070]
    assert 840001 not in called_pids

    async with db_setup() as session:
        for pid in (840001, 840002, 6445070):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is True
            assert await session.get(SystemSetting, listing_pause_reason_key(pid)) is None

    # /listings now shows Paused Listings cleared (paused: 0)
    await dp.feed_update(bot, make_message_update("/listings", user_id=ADMIN_ID, update_id=411))  # type: ignore[arg-type]
    listings_reply = bot.sent_messages[-1]
    assert "paused: 0" in listings_reply
    assert "Paused Listings" not in listings_reply

    # Now verify 35-second wall-clock budget stops cleanly and commits partial progress
    async with db_setup() as session:
        for pid, xid in ((840001, "9NLIVEON0001"), (840002, "9NLIVEOFF002"), (6445070, "9NFC27STOCKH")):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None
            row.is_active = False
            await save_listing_pause_reason(session, pid, reason="low_balance", xbox_product_id=xid)
        await session.commit()

    orig_monotonic = handlers_mod._unpause_all_monotonic
    mono_vals = iter([10.0, 12.0, 46.0])  # after 2 items, elapsed >= 35.0s!
    monkeypatch.setattr(handlers_mod, "_unpause_all_monotonic", lambda: next(mono_vals, 46.0))
    mock_digi.set_product_active.reset_mock()
    mock_digi.get_bulk_products_info.reset_mock()

    await dp.feed_update(bot, make_message_update("/unpause_all", user_id=ADMIN_ID, update_id=412))  # type: ignore[arg-type]
    budget_reply = bot.sent_messages[-1]
    assert "Reactivated: 2 | Remaining: 1 — send /unpause_all once more to finish" in budget_reply

    async with db_setup() as session:
        assert (
            await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 840001)
            )
        ).is_active is True  # type: ignore[union-attr]
        assert (
            await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 840002)
            )
        ).is_active is True  # type: ignore[union-attr]
        assert (
            await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445070)
            )
        ).is_active is False  # type: ignore[union-attr]

    # Finish remaining 1 on second /unpause_all
    monkeypatch.setattr(handlers_mod, "_unpause_all_monotonic", orig_monotonic)

    await dp.feed_update(bot, make_message_update("/unpause_all", user_id=ADMIN_ID, update_id=413))  # type: ignore[arg-type]
    finish_reply = bot.sent_messages[-1]
    assert "Reactivated: 1 | Still paused: 0" in finish_reply
    async with db_setup() as session:
        assert (
            await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6445070)
            )
        ).is_active is True  # type: ignore[union-attr]
        assert await session.get(SystemSetting, listing_pause_reason_key(6445070)) is None
