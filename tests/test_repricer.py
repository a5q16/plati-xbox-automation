"""
tests/test_repricer.py
======================
Unit tests for:
  1. Pure ``compute_reprice_decision`` (undercut -$0.02, hard stop-loss floor,
     bounce-back upward recovery, noise hold threshold, no-competitor hold/floor)
  2. ``RepricerService.run_reprice_cycle`` (own DIGISELLER_SELLER_ID exclusion,
     out-of-stock is_available==0 exclusion via PlatiAnalyzer & service guard,
     DRY_RUN blocking live writes, live bulk update + DB mutation + stop-loss
     Telegram alert with [⏸️ إيقاف الإعلان مؤقتاً], PANIC_STOP abort)
  3. Telegram commands ``/listings``, ``/reprice``, ``pause_listing:`` callback,
     and ``BotScheduler.run_auto_repricer``
  4. ``scripts/verify_system.py`` read-only diagnostic helpers
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram.methods import AnswerCallbackQuery, SendMessage
from aiogram.types import CallbackQuery, Chat, InlineKeyboardMarkup, Message, Update, User
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from scripts.verify_system import (
    check_crypto_roundtrip,
    check_database_counts,
    check_database_dialect,
    check_digiseller_auth_and_perms,
    check_dry_run_mutation_guard,
    check_env_keys,
    check_portal_health,
    detect_database_dialect,
    fetch_database_snapshot,
    get_git_baseline,
    probe_plati_api_endpoints,
)
from src.core.config import settings
from src.core.crypto import encrypt
from src.core.pricing import calculate_min_sell_price, calculate_net_profit
from src.core.schemas import CompetitorListing
from src.db.models import (
    Base,
    DigisellerListing,
    MSAccount,
    MSAccountStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import RepricerService, compute_reprice_decision
from src.modules.telegram_bot.bot import create_bot_and_dispatcher
from src.modules.telegram_bot.scheduler import BotScheduler

ADMIN_ID = 987654321
TEST_BOT_TOKEN = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"


class RecordingBot:
    """Minimal Bot double capturing send_message & SendMessage payloads."""

    def __init__(self, bot_id: int = 123456) -> None:
        self.id = bot_id
        self.sent_messages: list[str] = []
        self.sent_payloads: list[tuple[int, str, InlineKeyboardMarkup | None]] = []
        self.session = MagicMock()
        self.session.close = AsyncMock()

    async def send_message(
        self,
        chat_id: int,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        **_: Any,
    ) -> MagicMock:
        self.sent_messages.append(text)
        self.sent_payloads.append((chat_id, text, reply_markup))
        return MagicMock()

    async def __call__(self, method: object, request_timeout: object = None) -> MagicMock:
        if isinstance(method, SendMessage):
            self.sent_messages.append(method.text)
            markup = (
                method.reply_markup
                if isinstance(method.reply_markup, InlineKeyboardMarkup)
                else None
            )
            self.sent_payloads.append((int(method.chat_id), method.text, markup))
        elif isinstance(method, AnswerCallbackQuery):
            pass
        return MagicMock()


def make_message_update(text: str, *, update_id: int = 1) -> Update:
    return Update(
        update_id=update_id,
        message=Message(
            message_id=10 + update_id,
            date=1700000000,
            chat=Chat(id=ADMIN_ID, type="private"),
            from_user=User(id=ADMIN_ID, is_bot=False, first_name="Admin"),
            text=text,
        ),
    )


def make_callback_update(
    data: str, *, update_id: int = 2, message_text: str = "Alert"
) -> Update:
    return Update(
        update_id=update_id,
        callback_query=CallbackQuery(
            id=f"cb_{update_id}",
            from_user=User(id=ADMIN_ID, is_bot=False, first_name="Admin"),
            chat_instance="ci_1",
            data=data,
            message=Message(
                message_id=20 + update_id,
                date=1700000000,
                chat=Chat(id=ADMIN_ID, type="private"),
                from_user=User(id=123456, is_bot=True, first_name="Bot"),
                text=message_text,
            ),
        ),
    )


@pytest.fixture
async def db_setup(tmp_path):
    db_path = tmp_path / "repricer_test.db"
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
def configured_settings(monkeypatch) -> bytes:
    key_bytes = Fernet.generate_key()
    monkeypatch.setattr(settings, "ENCRYPTION_KEY", key_bytes.decode("ascii"))
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", TEST_BOT_TOKEN)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)
    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)
    monkeypatch.setattr(settings, "DIGISELLER_API_KEY", "TEST_API_KEY")
    monkeypatch.setattr(settings, "DRY_RUN", True)
    monkeypatch.setattr(settings, "MIN_NET_PROFIT_USD", 3.50)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "REPRICER_UNDERCUT_USD", 0.02)
    monkeypatch.setattr(settings, "REPRICER_MIN_CHANGE_USD", 0.02)
    monkeypatch.setattr(settings, "REPRICER_INTERVAL_MINUTES", 5)
    return key_bytes


# ------------------------------------------------------------------ #
#  1. Pure compute_reprice_decision Tests                              #
# ------------------------------------------------------------------ #


def test_compute_reprice_decision_undercut_and_bounce_back_recovery():
    # Xbox cost = $20.00, rate = 0.85 -> real cost = $17.00
    # Floor for $3.50 net profit after 5% fee: (17.00 + 3.50) / 0.95 = 21.5789 -> $21.58
    expected_floor = calculate_min_sell_price(
        Decimal("20.00"), Decimal("0.85"), Decimal("3.50"), Decimal("0.05")
    )
    assert expected_floor == Decimal("21.58")

    # 1. Competitor drops to $27.50 -> undercut by $0.02 => $27.48
    d_down = compute_reprice_decision(
        current_price_usd=Decimal("28.00"),
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("27.50"),
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_down.floor_price_usd == Decimal("21.58")
    assert d_down.target_price_usd == Decimal("27.48")
    assert d_down.action == "undercut"
    assert d_down.stop_loss_hit is False
    assert d_down.should_update is True
    assert d_down.expected_net_profit_usd >= Decimal("3.50")

    # 2. Bounce-back recovery: cheapest competitor raises price (or sells out leaving $31.00)
    d_up = compute_reprice_decision(
        current_price_usd=Decimal("24.00"),
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("31.00"),
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_up.target_price_usd == Decimal("30.98")
    assert d_up.action == "recover_up"
    assert d_up.stop_loss_hit is False
    assert d_up.should_update is True

    # 3. Trivial delta (< $0.02) holds price
    d_hold = compute_reprice_decision(
        current_price_usd=Decimal("27.49"),
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("27.50"),
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_hold.action == "hold"
    assert d_hold.target_price_usd == Decimal("27.49")
    assert d_hold.should_update is False


def test_compute_reprice_decision_hard_stop_loss_floor_and_no_competitor():
    floor_price = calculate_min_sell_price(
        Decimal("20.00"), Decimal("0.85"), Decimal("3.50"), Decimal("0.05")
    )
    assert floor_price == Decimal("21.58")

    # Competitor dumping at $1.00 -> NEVER drop below $21.58!
    d_dump = compute_reprice_decision(
        current_price_usd=Decimal("25.00"),
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("1.00"),
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_dump.target_price_usd == floor_price
    assert d_dump.stop_loss_hit is True
    assert d_dump.action == "stop_loss"
    assert d_dump.should_update is True
    assert d_dump.expected_net_profit_usd >= Decimal("3.50")

    # Already pinned at floor when competitor dumps -> stop_loss_hit=True, no redundant API call
    d_pinned = compute_reprice_decision(
        current_price_usd=floor_price,
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("15.00"),
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_pinned.target_price_usd == floor_price
    assert d_pinned.stop_loss_hit is True
    assert d_pinned.action == "hold"
    assert d_pinned.should_update is False

    # All competitors sold out (None): hold if >= floor, raise cautiously if below floor
    d_none_ok = compute_reprice_decision(
        current_price_usd=Decimal("26.00"),
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=None,
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_none_ok.target_price_usd == Decimal("26.00")
    assert d_none_ok.action == "hold"
    assert d_none_ok.should_update is False

    d_none_low = compute_reprice_decision(
        current_price_usd=Decimal("18.00"),
        xbox_us_price_usd=Decimal("20.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=None,
        min_profit_usd=Decimal("3.50"),
        total_fee_pct=Decimal("0.05"),
    )
    assert d_none_low.target_price_usd == floor_price
    assert d_none_low.action == "recover_up"
    assert d_none_low.should_update is True


# ------------------------------------------------------------------ #
#  2. RepricerService Filtering, DRY_RUN & Live Stop-Loss Flows        #
# ------------------------------------------------------------------ #


async def _seed_listing(
    session_factory,
    fernet_key: bytes,
    *,
    xbox_pid: str = "9NREPR000001",
    title: str = "Elden Ring",
    xbox_sale_price: float = 20.00,
    digi_pid: int = 500001,
    current_price: float = 28.00,
) -> int:
    async with session_factory() as session:
        if (await session.get(XboxGame, xbox_pid)) is None:
            session.add(
                XboxGame(
                    product_id=xbox_pid,
                    title=title,
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=xbox_sale_price,
                    is_on_sale=True,
                )
            )
            await session.flush()

        listing = DigisellerListing(
            digiseller_product_id=digi_pid,
            xbox_product_id=xbox_pid,
            current_price_usd=current_price,
            is_active=True,
        )
        session.add(listing)

        existing_acc = await session.get(MSAccount, 1)
        if existing_acc is None:
            session.add(
                MSAccount(
                    email="repricer.acc@outlook.com",
                    encrypted_password=encrypt("Pw!123", fernet_key),
                    encrypted_totp_secret=encrypt('{"type":"manual"}', fernet_key),
                    proxy_url="direct://repricer.acc@outlook.com",
                    balance_usd=300.0,
                    funding_rate=0.85,
                    status=MSAccountStatus.active.value,
                )
            )
        await session.flush()
        return listing.id


async def test_repricer_excludes_own_seller_and_oos_competitors_via_real_plati_analyzer(
    db_setup, configured_settings
):
    await _seed_listing(
        db_setup,
        configured_settings,
        digi_pid=500001,
        current_price=24.00,  # previously low, should bounce back when cheap OOS sells out!
    )

    # Mock Plati search + product /data returning:
    # 1. Own seller (id_seller=1460977) at $19.00 -> MUST be excluded
    # 2. Out-of-stock competitor (is_available=0) at $21.00 -> MUST be excluded
    # 3. Active valid competitor at $32.50 -> target should bounce up to $32.48!
    def http_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(200, json=[])
        if "/cataloguer/front/products" in url_str:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "content": {
                        "total_count": 3,
                        "items": [
                            {
                                "product_id": 99001,
                                "name": [{"locale": "en-US", "value": "Elden Ring Xbox US 25-Digit Key"}],
                                "price": 19.00,
                                "currency": "USD",
                                "seller_id": 1460977,
                                "total_sales": 5,
                            },
                            {
                                "product_id": 99002,
                                "name": [{"locale": "en-US", "value": "Elden Ring Xbox US 25-Digit Key"}],
                                "price": 21.00,
                                "currency": "USD",
                                "seller_id": 222222,
                                "total_sales": 5,
                            },
                            {
                                "product_id": 99003,
                                "name": [{"locale": "en-US", "value": "Elden Ring Xbox US 25-Digit Key"}],
                                "price": 32.50,
                                "currency": "USD",
                                "seller_id": 333333,
                                "total_sales": 15,
                            },
                        ],
                    },
                },
            )
        if "/api/products/list2" in url_str:
            return httpx.Response(
                200,
                json=[
                    {"id": 99002, "id_seller": 222222, "name": "Elden Ring Xbox US 25-Digit Key", "price_usd": 21.00, "in_stock": 0},
                    {"id": 99003, "id_seller": 333333, "name": "Elden Ring Xbox US 25-Digit Key", "info": "25-digit key", "price_usd": 32.50, "in_stock": 1},
                ],
            )
        if "/api/products/99003/data" in url_str:
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "product": {
                        "id": 99003,
                        "name": "Elden Ring Xbox US 25-Digit Key",
                        "is_available": 1,
                        "prices": {"default": {"USD": "32.50"}},
                        "statistics": {"sales": 15, "good_reviews": 14},
                        "seller": {"id": 333333, "name": "Rival"},
                        "info": "25-digit Xbox US digital key code",
                    },
                },
            )
        raise AssertionError(f"Unexpected HTTP call: {request.url}")

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)
    bot = RecordingBot()

    async with httpx.AsyncClient(transport=httpx.MockTransport(http_handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0)
        async with db_setup() as session:
            result = await RepricerService().run_reprice_cycle(
                session, analyzer, mock_digi, bot
            )

    assert result.checked_count == 1
    assert result.updated_count == 1
    assert result.stop_loss_count == 0
    decision = result.outcomes[0].decision
    assert decision.lowest_competitor_usd == Decimal("32.50")
    assert decision.target_price_usd == Decimal("32.48")
    assert decision.action == "recover_up"
    mock_digi.update_prices_bulk.assert_awaited_once_with({500001: Decimal("32.48")})


async def test_repricer_service_also_filters_own_and_oos_from_mocked_analyzer_and_respects_dry_run(
    db_setup, configured_settings
):
    listing_id = await _seed_listing(
        db_setup,
        configured_settings,
        digi_pid=500002,
        current_price=30.00,
    )

    class OOSCompetitor(CompetitorListing):
        is_available: int = 0

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            # Own seller ID -> excluded
            CompetitorListing(
                product_id=88001,
                title="Elden Ring Xbox Key",
                price_usd=Decimal("10.00"),
                sales_count=5,
                seller_id=1460977,
            ),
            # Own digiseller_product_id -> excluded
            CompetitorListing(
                product_id=500002,
                title="Elden Ring Xbox Key",
                price_usd=Decimal("12.00"),
                sales_count=5,
                seller_id=999999,
            ),
            # Out of stock -> excluded
            OOSCompetitor(
                product_id=88002,
                title="Elden Ring Xbox Key",
                price_usd=Decimal("14.00"),
                sales_count=5,
                seller_id=999998,
                is_available=0,
            ),
            # Valid competitor -> $27.50 -> target $27.48
            CompetitorListing(
                product_id=88003,
                title="Elden Ring Xbox Key",
                price_usd=Decimal("27.50"),
                sales_count=20,
                seller_id=777777,
            ),
        ]
    )

    # Real DigisellerClient with transport that FAILS if any write HTTP call happens in DRY_RUN!
    def fail_if_called(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"DRY_RUN must block Digiseller HTTP writes, got {request.url}")

    auth = DigisellerAuth(1460977, "TEST_API_KEY")
    async with httpx.AsyncClient(transport=httpx.MockTransport(fail_if_called)) as http:
        real_client = DigisellerClient(auth, http)
        bot = RecordingBot()
        async with db_setup() as session:
            res = await RepricerService().run_reprice_cycle(
                session, mock_analyzer, real_client, bot
            )

    assert res.dry_run is True
    assert res.updated_count == 1
    assert res.outcomes[0].decision.target_price_usd == Decimal("27.48")

    # DB current_price_usd remains 30.00 in DRY_RUN mode
    async with db_setup() as session:
        row = await session.get(DigisellerListing, listing_id)
        assert row is not None
        assert row.current_price_usd == pytest.approx(30.00)


async def test_repricer_live_stop_loss_alert_inline_pause_button_and_panic_stop(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    listing1_id = await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NREPR000010",
        title="Undercut Game",
        xbox_sale_price=20.00,
        digi_pid=600001,
        current_price=29.00,
    )
    listing2_id = await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NREPR000011",
        title="Dump Target Game",
        xbox_sale_price=20.00,
        digi_pid=600002,
        current_price=26.00,
    )

    async def fake_find(title: str, **_: Any) -> list[CompetitorListing]:
        if "Undercut" in title:
            return [
                CompetitorListing(
                    product_id=91001,
                    title=title,
                    price_usd=Decimal("27.50"),
                    sales_count=10,
                    seller_id=555111,
                )
            ]
        return [
            CompetitorListing(
                product_id=91002,
                title=title,
                price_usd=Decimal("16.00"),  # dump below floor $21.58!
                sales_count=10,
                seller_id=555222,
            )
        ]

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(side_effect=fake_find)

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)
    mock_digi.set_product_active = AsyncMock(return_value=None)

    bot = RecordingBot()
    async with db_setup() as session:
        res = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )

    assert res.updated_count == 2
    assert res.stop_loss_count == 1
    mock_digi.update_prices_bulk.assert_awaited_once_with(
        {
            600001: Decimal("27.48"),
            600002: Decimal("21.58"),  # pinned at hard stop-loss floor!
        }
    )

    # DB prices updated in live mode
    async with db_setup() as session:
        l1 = await session.get(DigisellerListing, listing1_id)
        l2 = await session.get(DigisellerListing, listing2_id)
        assert l1 is not None and l1.current_price_usd == pytest.approx(27.48)
        assert l2 is not None and l2.current_price_usd == pytest.approx(21.58)

    # Telegram alert sent with inline [⏸️ إيقاف الإعلان مؤقتاً] button
    assert len(bot.sent_payloads) == 1
    _, summary_text, markup = bot.sent_payloads[0]
    assert "STOP-LOSS ALERTS" in summary_text
    assert "Dump Target Game" in summary_text
    assert markup is not None
    pause_btn = markup.inline_keyboard[0][0]
    assert pause_btn.text == "⏸️ إيقاف الإعلان مؤقتاً"
    assert pause_btn.callback_data == f"pause_listing:{listing2_id}"

    # Clicking [⏸️ إيقاف الإعلان مؤقتاً] pauses listing #600002 in Digiseller & DB
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        plati_analyzer=mock_analyzer,
        enable_scheduler=False,
    )
    await dp.feed_update(bot, make_callback_update(pause_btn.callback_data, update_id=5))  # type: ignore[arg-type]
    mock_digi.set_product_active.assert_awaited_once_with(600002, False)

    async with db_setup() as session:
        l2_after = await session.get(DigisellerListing, listing2_id)
        assert l2_after is not None and l2_after.is_active is False

    # Enable PANIC_STOP -> repricer aborts immediately
    async with db_setup() as session:
        session.add(SystemSetting(key="PANIC_STOP", value="true"))
    mock_analyzer.find_key_competitors.reset_mock()
    mock_digi.update_prices_bulk.reset_mock()

    async with db_setup() as session:
        panic_res = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )
    assert panic_res.panic_stopped is True
    mock_analyzer.find_key_competitors.assert_not_awaited()
    mock_digi.update_prices_bulk.assert_not_awaited()


# ------------------------------------------------------------------ #
#  3. Scheduler Job + /listings & /reprice Commands                    #
# ------------------------------------------------------------------ #


async def test_scheduler_repricer_job_and_telegram_listings_reprice_commands(
    db_setup, configured_settings
):
    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NCMD0000001",
        title="Alan Wake 2",
        xbox_sale_price=20.00,
        digi_pid=700001,
        current_price=28.00,
    )

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=92001,
                title="Alan Wake 2 Xbox Key",
                price_usd=Decimal("26.50"),
                sales_count=12,
                seller_id=444444,
            )
        ]
    )
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        plati_analyzer=mock_analyzer,
        enable_scheduler=True,
    )

    sched: BotScheduler = dp["scheduler"]
    assert BotScheduler.JOB_REPRICER_ID in {j.id for j in sched.scheduler.get_jobs()}

    # /listings shows active price, floor, net profit & link
    await dp.feed_update(bot, make_message_update("/listings", update_id=1))  # type: ignore[arg-type]
    listings_msg = bot.sent_messages[-1]
    assert "#700001" in listings_msg
    assert "Alan Wake 2" in listings_msg
    assert "Price: $28.00" in listings_msg
    assert "Floor: $21.58" in listings_msg
    assert "Net Profit: $9.60" in listings_msg
    assert "https://plati.market/itm/700001" in listings_msg

    # /reprice runs immediate cycle and replies with summary
    await dp.feed_update(bot, make_message_update("/reprice", update_id=2))  # type: ignore[arg-type]
    reprice_msg = bot.sent_messages[-1]
    assert "Auto-Repricer Summary" in reprice_msg
    assert "$28.00 → $26.48" in reprice_msg

    # Scheduler job invokes RepricerService cleanly
    sched_res = await sched.run_auto_repricer()
    assert sched_res.checked_count == 1
    assert sched_res.updated_count == 1


# ------------------------------------------------------------------ #
#  4. scripts/verify_system.py Diagnostic Checks                       #
# ------------------------------------------------------------------ #


async def test_verify_system_diagnostic_checks(tmp_path, db_setup, configured_settings, monkeypatch):
    # 1. .env check: valid temporary .env passes, missing key fails
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                f"ENCRYPTION_KEY={settings.ENCRYPTION_KEY}",
                "TELEGRAM_BOT_TOKEN=123:ABC",
                "TELEGRAM_ADMIN_ID=1935101763",
                "DIGISELLER_SELLER_ID=1460977",
                "DIGISELLER_API_KEY=SECRETKEY",
                "PORTAL_BASE_URL=https://redeem.myplati.store",
            ]
        ),
        encoding="utf-8",
    )
    assert check_env_keys(env_file).passed is True
    assert check_env_keys(tmp_path / "missing.env").passed is False

    # Placeholder example.com URL must be rejected
    bad_env = tmp_path / ".bad.env"
    bad_env.write_text(
        env_file.read_text(encoding="utf-8").replace(
            "https://redeem.myplati.store", "https://portal.example.com"
        ),
        encoding="utf-8",
    )
    bad_res = check_env_keys(bad_env)
    assert bad_res.passed is False
    assert "example.com" in bad_res.detail

    # 2. Crypto roundtrip
    assert check_crypto_roundtrip().passed is True

    # 3. DB counts on temporary SQLite file
    db_file = tmp_path / "diag.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()
    db_res = await check_database_counts(f"sqlite+aiosqlite:///{db_file}")
    assert db_res.passed is True
    assert "MSAccount=0" in db_res.detail

    # 4 & 5. Live Digiseller login + /api/token/perms & Portal /health via MockTransport
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/apilogin":
            return httpx.Response(200, json={"retval": 0, "token": "DIAG_TOK"})
        if request.url.path == "/api/token/perms":
            assert request.url.params.get("token") == "DIAG_TOK"
            return httpx.Response(200, json={"retval": 0, "perms": ["product", "sales"]})
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok", "dry_run": True})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        digi_res = await check_digiseller_auth_and_perms(
            http_client=http,
            seller_id=1460977,
            api_key="SECRETKEY",
            base_url="https://api.digiseller.ru",
        )
        assert digi_res.passed is True
        assert "1460977" in digi_res.detail

        health_res = await check_portal_health(
            http_client=http,
            portal_base_url="https://portal.example.com",
        )
        assert health_res.passed is True
        assert "200 OK" in health_res.detail


async def test_verify_system_baseline_report_dialect_guard_and_plati_probe(
    tmp_path, configured_settings, monkeypatch
):
    # 1. Git baseline check returns non-empty commit hash & branch
    git_info = get_git_baseline()
    assert git_info["branch"]
    assert git_info["commit_hash"]

    # 2. Dialect check FAILS on sqlite with Supabase remediation & PASSES on postgres (masking password)
    assert detect_database_dialect("sqlite+aiosqlite:///./plati.db") == "sqlite"
    assert detect_database_dialect("postgresql://user:pass@host:6543/postgres") == "postgresql"

    sqlite_env = tmp_path / ".sqlite.env"
    sqlite_env.write_text(
        "DATABASE_URL=sqlite+aiosqlite:///./plati_arbitrage.db\n",
        encoding="utf-8",
    )
    sqlite_res = check_database_dialect(dotenv_path=sqlite_env)
    assert sqlite_res.passed is False
    assert "sqlite" in sqlite_res.detail
    assert "Supabase PostgreSQL" in sqlite_res.detail

    pg_res = check_database_dialect(
        database_url="postgresql://postgres.ref:SuperSecretPass123@aws-0-eu.pooler.supabase.com:6543/postgres"
    )
    assert pg_res.passed is True
    assert "postgresql" in pg_res.detail
    assert "SuperSecretPass123" not in pg_res.detail

    # 3. DRY_RUN mutation guard verification blocks Digiseller mutations (even if DRY_RUN=False initially)
    monkeypatch.setattr(settings, "DRY_RUN", False)
    guard_res = await check_dry_run_mutation_guard()
    assert guard_res.passed is True
    assert "0 HTTP calls" in guard_res.detail
    assert settings.DRY_RUN is False  # Restored cleanly!

    # 4. Snapshot reads active MSAccount min/max funding rates, active listings, ignored partners & PANIC_STOP
    db_file = tmp_path / "snap.db"
    db_url = f"sqlite+aiosqlite:///{db_file}"
    engine = create_async_engine(db_url, future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    maker = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    async with maker() as session:
        session.add_all(
            [
                XboxGame(
                    product_id="9NSNAP000001",
                    title="Snap Game",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=29.99,
                    is_on_sale=True,
                ),
                MSAccount(
                    email="a1@outlook.com",
                    encrypted_password=encrypt("pw1", configured_settings),
                    encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                    proxy_url="direct://a1@outlook.com",
                    balance_usd=100.0,
                    funding_rate=0.78,
                    status="active",
                ),
                MSAccount(
                    email="a2@outlook.com",
                    encrypted_password=encrypt("pw2", configured_settings),
                    encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                    proxy_url="direct://a2@outlook.com",
                    balance_usd=100.0,
                    funding_rate=0.84,
                    status="active",
                ),
                MSAccount(
                    email="a3@outlook.com",
                    encrypted_password=encrypt("pw3", configured_settings),
                    encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                    proxy_url="direct://a3@outlook.com",
                    balance_usd=0.0,
                    funding_rate=0.90,
                    status="disabled",
                ),
                DigisellerListing(
                    digiseller_product_id=111001,
                    xbox_product_id="9NSNAP000001",
                    current_price_usd=39.99,
                    is_active=True,
                ),
                SystemSetting(key="AUTO_SYNC_IGNORED:999001", value="true"),
                SystemSetting(key="AUTO_SYNC_IGNORED:999002", value="true"),
                SystemSetting(key="PANIC_STOP", value="true"),
            ]
        )
        await session.commit()
    await engine.dispose()

    snap = await fetch_database_snapshot(db_url)
    assert snap["ms_total"] == 3
    assert snap["ms_active"] == 2
    assert snap["min_rate"] == pytest.approx(0.78)
    assert snap["max_rate"] == pytest.approx(0.84)
    assert snap["listings_total"] == 1
    assert snap["listings_active"] == 1
    assert snap["ignored_partners"] == 2
    assert snap["panic_stop"] is True

    # 5. --probe-plati-api mock transport distinguishes usable JSON/XML vs guid_agent-gated XML
    def probe_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/?lang=en-US" in url_str:
            return httpx.Response(200, text="<html><title>API</title></html>")
        if "sections.asp" in url_str or "/goods.asp" in url_str or "responses.asp" in url_str or "seller_info.asp" in url_str:
            return httpx.Response(
                200,
                text='<?xml version="1.0" encoding="utf-8"?><digiseller.response><retval>-1</retval><retdesc>guid_agent required</retdesc></digiseller.response>',
            )
        if "seller_goods.asp" in url_str:
            return httpx.Response(
                200,
                text='<?xml version="1.0" encoding="utf-8"?><digiseller.response><retval>0</retval><cnt_goods>9</cnt_goods></digiseller.response>',
            )
        if "suggest.ashx" in url_str:
            return httpx.Response(200, json=[{"name": "Elden Ring"}])
        if "search.ashx" in url_str:
            return httpx.Response(200, json={"Pagenum": 1, "items": [{"id": 1}]})
        if "cataloguer/front/categories" in url_str:
            return httpx.Response(200, json={"retval": 0, "content": [{"category_id": 33177}]})
        if "cataloguer/front/products" in url_str:
            return httpx.Response(200, json={"retval": 0, "content": {"total_count": 27315, "items": []}})
        if "/api/reviews" in url_str:
            return httpx.Response(200, json={"retval": 0, "totalItems": 137, "review": []})
        if "feed_games.yml" in url_str:
            return httpx.Response(200, text='<?xml version="1.0"?><yml_catalog></yml_catalog>')
        if "/api/apilogin" in url_str:
            return httpx.Response(200, json={"retval": 0, "token": "PROBE_TOK"})
        if "/api/seller-goods" in url_str:
            return httpx.Response(200, json={"retval": 0, "cnt_goods": 11, "rows": []})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(probe_handler)) as http:
        probes = await probe_plati_api_endpoints(
            http_client=http,
            seller_id=1460977,
            api_key="SECRETKEY",
            digiseller_base_url="https://api.digiseller.ru",
        )

    by_name = {p.name: p for p in probes}
    assert by_name["plati_xml_seller_items"].usable is True
    assert by_name["plati_xml_categories"].usable is False
    assert "guid_agent" in by_name["plati_xml_categories"].detail
    assert by_name["digiseller_cataloguer_pop"].usable is True
    assert by_name["digiseller_reviews_json"].usable is True
    assert by_name["plati_yml_games_feed"].usable is True
    assert by_name["digiseller_seller_goods_json"].usable is True


# ------------------------------------------------------------------ #
#  5. Live Listing Enrollment (/auto_sync, /sync_listings) & Alerts
# ------------------------------------------------------------------ #


def test_repricer_interval_default_is_5_minutes():
    from src.core.config import Settings

    assert Settings(_env_file=None).REPRICER_INTERVAL_MINUTES == 5


async def test_repricer_sends_admin_alert_on_undercut_and_stop_loss(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)

    # 1. Undercut alert (with competitor seller name)
    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NALERT00001",
        title="Forza Horizon 5",
        xbox_sale_price=20.00,
        digi_pid=800001,
        current_price=30.00,
    )

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=95001,
                title="Forza Horizon 5 Xbox Key",
                price_usd=Decimal("28.50"),
                sales_count=25,
                seller_id=444555,
                seller_name="FastKeysUS",
            )
        ]
    )
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)

    bot = RecordingBot()
    async with db_setup() as session:
        res = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )

    assert res.updated_count == 1
    assert res.stop_loss_count == 0
    assert len(bot.sent_payloads) == 1
    chat_id, text, markup = bot.sent_payloads[0]
    assert chat_id == ADMIN_ID
    assert "#800001" in text
    assert "Forza Horizon 5" in text
    assert "FastKeysUS" in text
    assert "$28.50" in text
    assert "$30.00 → $28.48" in text
    assert "$21.58" in text  # Hard Stop-Loss Floor
    assert "$10.06" in text  # Expected Net Profit: 28.48 - 17.00 - 1.424 = 10.056 -> $10.06
    assert markup is None

    # 2. Stop-loss alert when already pinned at floor (should_update=False, stop_loss_hit=True)
    bot.sent_payloads.clear()
    async with db_setup() as session:
        from sqlalchemy import select

        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 800001)
        )
        assert listing is not None
        listing.current_price_usd = 21.58

    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=95002,
                title="Forza Horizon 5 Xbox Key",
                price_usd=Decimal("16.00"),
                sales_count=40,
                seller_id=444666,
                seller_name="DumpSeller",
            )
        ]
    )
    async with db_setup() as session:
        res2 = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )

    assert res2.stop_loss_count == 1
    assert res2.updated_count == 0
    assert len(bot.sent_payloads) == 1
    chat_id2, text2, markup2 = bot.sent_payloads[0]
    assert chat_id2 == ADMIN_ID
    assert "STOP-LOSS ALERTS" in text2
    assert "#800001" in text2
    assert "Forza Horizon 5" in text2
    assert "DumpSeller" in text2
    assert "$16.00" in text2
    assert "$21.58 → $21.58" in text2
    assert "$3.50" in text2
    assert markup2 is not None


async def test_search_xbox_product_by_title_autosuggest_and_edition_matching():
    from src.modules.market_scanner.xbox_catalog import search_xbox_product_by_title
    from tests.test_market_scanner import make_dc_product

    seen_queries: list[str] = []

    def ms_handler(request: httpx.Request) -> httpx.Response:
        if "productFamilies/autosuggest" in str(request.url):
            assert request.url.params.get("market") == "US"
            assert request.url.params.get("languages") == "en-US"
            q = request.url.params.get("query") or ""
            seen_queries.append(q)
            if "Cyberpunk" in q:
                return httpx.Response(
                    200,
                    json={
                        "Results": [
                            {
                                "ProductFamilyName": "Games",
                                "Products": [
                                    {"ProductId": "9P9G5WX8C0VH", "Title": "Cyberpunk 2077: Ultimate Edition"},
                                    {"ProductId": "BX3M8L83BBRW", "Title": "Cyberpunk 2077"},
                                ],
                            }
                        ]
                    },
                )
            if "Among Us" in q:
                return httpx.Response(
                    200,
                    json={
                        "Results": [
                            {
                                "ProductFamilyName": "Games",
                                "Products": [{"ProductId": "9NG07QJNKRH6", "Title": "Among Us"}],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={"Results": []})

        if "displaycatalog.mp.microsoft.com/v7.0/products" in str(request.url):
            big_ids = set((request.url.params.get("bigIds") or "").split(","))
            products = []
            if "9P9G5WX8C0VH" in big_ids:
                products.append(
                    make_dc_product(
                        product_id="9P9G5WX8C0VH",
                        title="Cyberpunk 2077: Ultimate Edition",
                        list_price=39.99,
                        msrp=79.99,
                        end_date="2026-12-10T10:00:00.0000000Z",
                    )
                )
            if "BX3M8L83BBRW" in big_ids:
                products.append(
                    make_dc_product(
                        product_id="BX3M8L83BBRW",
                        title="Cyberpunk 2077",
                        list_price=29.99,
                        msrp=59.99,
                        end_date="2026-12-10T10:00:00.0000000Z",
                    )
                )
            if "9NG07QJNKRH6" in big_ids:
                products.append(
                    make_dc_product(
                        product_id="9NG07QJNKRH6",
                        title="Among Us",
                        list_price=4.99,
                        msrp=4.99,
                        end_date="9998-12-30T00:00:00.0000000Z",
                    )
                )
            return httpx.Response(200, json={"Products": products})
        raise AssertionError(f"Unexpected Microsoft URL: {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(ms_handler)) as http:
        ult = await search_xbox_product_by_title(
            "Cyberpunk 2077: Ultimate Edition Xbox Series X|S Key (US)",
            httpx_client=http,
        )
        assert ult is not None
        assert ult.product_id == "9P9G5WX8C0VH"
        assert ult.edition == "Ultimate"
        assert ult.us_list_price_usd == Decimal("79.99")
        assert ult.us_sale_price_usd == Decimal("39.99")
        assert ult.sale_end_at == datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc)

        # Ensure "Among Us" preserves "Us" while stripping "(US)" seller tag
        among = await search_xbox_product_by_title(
            "Among Us Xbox Series X|S Key (US)",
            httpx_client=http,
        )
        assert among is not None
        assert among.product_id == "9NG07QJNKRH6"
        assert any("Among Us" in q for q in seen_queries)

        # Unmatched non-Xbox product returns None cleanly
        missing = await search_xbox_product_by_title(
            "Random Steam Account Offline",
            httpx_client=http,
        )
        assert missing is None


async def test_auto_sync_matches_xbox_store_upserts_db_reprices_and_flags_unmatched(
    db_setup, configured_settings, monkeypatch
):
    import json
    from sqlalchemy import select
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
    from tests.test_market_scanner import make_dc_product

    monkeypatch.setattr(settings, "DRY_RUN", False)

    # Seed one MS account (rate 0.85) so floor = $21.58 on $20.00 cost
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="autosync.acc@outlook.com",
                encrypted_password=encrypt("Pw!123", configured_settings),
                encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                proxy_url="direct://autosync.acc@outlook.com",
                balance_usd=200.0,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        # Pre-seed an already-tracked listing (#500001) so /auto_sync skips it
        session.add(
            XboxGame(
                product_id="9NALREADY001",
                title="Already Synced Game",
                edition="Standard",
                us_list_price_usd=39.99,
                us_sale_price_usd=19.99,
                is_on_sale=True,
            )
        )
        await session.flush()
        session.add(
            DigisellerListing(
                digiseller_product_id=500001,
                xbox_product_id="9NALREADY001",
                current_price_usd=29.99,
                is_active=True,
            )
        )

    updated_price_payloads: list[Any] = []

    def combined_http_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if request.url.path == "/api/apilogin":
            return httpx.Response(200, json={"retval": 0, "token": "TOK_AUTO"})
        if request.url.path == "/api/seller-goods":
            body = json.loads(request.content.decode("utf-8"))
            assert body["order_col"] == "cntsell"
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "rows": [
                        {
                            "id_goods": 500001,
                            "name_goods": "Already Synced Game Xbox Key",
                            "cnt_sell": 50,
                            "price_usd": "29.99",
                        },
                        {
                            "id_goods": 5957900,
                            "name_goods": "Cyberpunk 2077 Xbox Series X|S Key (US)",
                            "cnt_sell": 145,
                            "price_usd": "32.00",
                        },
                        {
                            "id_goods": 5997931,
                            "name_goods": "EA Sports FC 27 Xbox Key",
                            "cnt_sell": 80,
                            "price_usd": "28.00",
                        },
                        {
                            "id_goods": 6111222,
                            "name_goods": "Mysterious Unknown Bundle Key",
                            "cnt_sell": 5,
                            "price_usd": "15.00",
                        },
                        {
                            "id_goods": 6999999,
                            "name_goods": "Paused Inactive Game",
                            "cnt_sell": 1,
                            "price_usd": "10.00",
                            "is_available": 0,
                        },
                    ],
                },
            )
        if request.url.path == "/api/product/edit/prices":
            updated_price_payloads.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"retval": 0})
        if "productFamilies/autosuggest" in url_str:
            q = request.url.params.get("query") or ""
            if "Cyberpunk" in q:
                return httpx.Response(
                    200,
                    json={
                        "Results": [
                            {
                                "ProductFamilyName": "Games",
                                "Products": [{"ProductId": "BX3M8L83BBRW", "Title": "Cyberpunk 2077"}],
                            }
                        ]
                    },
                )
            if "FC 27" in q:
                return httpx.Response(
                    200,
                    json={
                        "Results": [
                            {
                                "ProductFamilyName": "Games",
                                "Products": [{"ProductId": "9NFC27TEST01", "Title": "EA Sports FC 27"}],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={"Results": []})
        if "displaycatalog.mp.microsoft.com/v7.0/products" in url_str:
            big_ids = set((request.url.params.get("bigIds") or "").split(","))
            products = []
            if "BX3M8L83BBRW" in big_ids:
                products.append(
                    make_dc_product(
                        product_id="BX3M8L83BBRW",
                        title="Cyberpunk 2077",
                        list_price=20.00,
                        msrp=59.99,
                    )
                )
            if "9NFC27TEST01" in big_ids:
                products.append(
                    make_dc_product(
                        product_id="9NFC27TEST01",
                        title="EA Sports FC 27",
                        list_price=20.00,
                        msrp=69.99,
                    )
                )
            return httpx.Response(200, json={"Products": products})
        raise AssertionError(f"Unexpected HTTP call: {url_str}")

    async def fake_find(title: str, **_: Any) -> list[CompetitorListing]:
        if "Cyberpunk" in title:
            return [
                CompetitorListing(
                    product_id=991001,
                    title="Cyberpunk 2077 Xbox Series X|S Key",
                    price_usd=Decimal("27.50"),
                    sales_count=50,
                    seller_id=278387,
                    seller_name="LMAO_94",
                )
            ]
        return [
            CompetitorListing(
                product_id=991002,
                title="EA Sports FC 27 Xbox Key",
                price_usd=Decimal("15.00"),  # below floor $21.58!
                sales_count=30,
                seller_id=333222,
                seller_name="CheapDumper",
            )
        ]

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(side_effect=fake_find)

    auth = DigisellerAuth(1460977, "TEST_API_KEY")
    async with httpx.AsyncClient(transport=httpx.MockTransport(combined_http_handler)) as http:
        real_digi = DigisellerClient(auth, http)
        xbox_cat = XboxCatalogClient(http, min_delay_s=0.0)
        bot = RecordingBot()
        _, dp = create_bot_and_dispatcher(
            bot=bot,  # type: ignore[arg-type]
            session_factory=db_setup,
            digiseller_client=real_digi,
            plati_analyzer=mock_analyzer,
            xbox_catalog=xbox_cat,
            enable_scheduler=False,
        )

        await dp.feed_update(bot, make_message_update("/auto_sync", update_id=10))  # type: ignore[arg-type]

        # 1. Partner-safe check: /auto_sync MUST NOT auto-insert any DigisellerListing or XboxGame
        #    and MUST NOT push any price updates!
        assert updated_price_payloads == []
        async with db_setup() as session:
            all_listings = (await session.scalars(select(DigisellerListing))).all()
            assert [row.digiseller_product_id for row in all_listings] == [500001]
            assert await session.get(XboxGame, "BX3M8L83BBRW") is None
            assert await session.get(XboxGame, "9NFC27TEST01") is None

        # Verify summary header, per-product interactive review cards, and unmatched panel
        header_text = bot.sent_payloads[0][1]
        assert "Auto-Sync Review" in header_text
        assert "Already tracked: 1" in header_text
        assert "Matched candidates awaiting approval: 2" in header_text
        assert "Paused Inactive Game" not in "\n".join(bot.sent_messages)

        cards_by_pid: dict[int, tuple[str, InlineKeyboardMarkup]] = {}
        unmatched_payload: tuple[str, InlineKeyboardMarkup] | None = None
        for _chat_id, text, markup in bot.sent_payloads[1:]:
            if markup is None:
                continue
            if "Candidate #5957900" in text:
                cards_by_pid[5957900] = (text, markup)
            elif "Candidate #5997931" in text:
                cards_by_pid[5997931] = (text, markup)
            elif "Unmatched Listings" in text:
                unmatched_payload = (text, markup)

        assert 5957900 in cards_by_pid
        assert 5997931 in cards_by_pid
        assert unmatched_payload is not None

        card_595_text, card_595_markup = cards_by_pid[5957900]
        assert "BX3M8L83BBRW" in card_595_text
        assert "Xbox US Price: $20.00" in card_595_text
        assert "Stop-Loss Floor: $21.58" in card_595_text
        btns_595 = {
            btn.text: btn.callback_data
            for row in card_595_markup.inline_keyboard
            for btn in row
        }
        assert btns_595["✅ إعلاني — تفعيل المراقبة"] == "autosync_track:5957900:BX3M8L83BBRW:20.00"
        assert btns_595["🚫 إعلان الشريك — تجاهل نهائياً"] == "autosync_ignore:5957900"

        card_599_text, card_599_markup = cards_by_pid[5997931]
        assert "9NFC27TEST01" in card_599_text
        btns_599 = {
            btn.text: btn.callback_data
            for row in card_599_markup.inline_keyboard
            for btn in row
        }
        assert btns_599["✅ إعلاني — تفعيل المراقبة"] == "autosync_track:5997931:9NFC27TEST01:20.00"
        assert btns_599["🚫 إعلان الشريك — تجاهل نهائياً"] == "autosync_ignore:5997931"

        unmatched_text, unmatched_markup = unmatched_payload
        assert "#6111222" in unmatched_text
        assert "Mysterious Unknown Bundle Key" in unmatched_text
        unmatched_btns = {
            btn.text: btn.callback_data
            for row in unmatched_markup.inline_keyboard
            for btn in row
        }
        assert unmatched_btns["🚫 إعلان الشريك — تجاهل نهائياً"] == "autosync_ignore:6111222"
        assert unmatched_btns["🔍 Review #6111222"] == "autosync_review:6111222"

        # 2. Admin opts in ONLY #5957900 -> inserts XboxGame + DigisellerListing(is_active=True)
        #    and runs RepricerService exclusively on #5957900
        await dp.feed_update(
            bot,
            make_callback_update(  # type: ignore[arg-type]
                "autosync_track:5957900:BX3M8L83BBRW:20.00",
                update_id=11,
                message_text=card_595_text,
            ),
        )
        track_msg = bot.sent_messages[-1]
        assert "Tracking Enabled" in track_msg
        assert "#5957900" in track_msg
        assert "LMAO_94 @ $27.50" in track_msg
        assert "$27.48" in track_msg
        assert updated_price_payloads == [[{"product_id": 5957900, "price": 27.48}]]

        # 3. Admin marks #5997931 as partner's listing -> stored in AUTO_SYNC_IGNORED:5997931,
        #    never inserted into DigisellerListing, never repriced
        await dp.feed_update(
            bot,
            make_callback_update(  # type: ignore[arg-type]
                "autosync_ignore:5997931",
                update_id=12,
                message_text=card_599_text,
            ),
        )
        assert "Partner listing #5997931 permanently ignored" in bot.sent_messages[-1]

        # 4. Click Review & Ignore on unmatched #6111222
        await dp.feed_update(
            bot, make_callback_update("autosync_review:6111222", update_id=13)  # type: ignore[arg-type]
        )
        review_msg = bot.sent_messages[-1]
        assert "Review Unmatched Listing #6111222" in review_msg
        assert "https://plati.market/itm/6111222" in review_msg
        assert "https://www.xbox.com/en-US/games/search?q=" in review_msg

        await dp.feed_update(
            bot, make_callback_update("autosync_ignore:6111222", update_id=14)  # type: ignore[arg-type]
        )
        assert "Partner listing #6111222 permanently ignored" in bot.sent_messages[-1]

        # 5. Re-running /auto_sync skips already-tracked (#500001, #5957900) and ignored (#5997931, #6111222)
        await dp.feed_update(bot, make_message_update("/auto_sync", update_id=15))  # type: ignore[arg-type]
        second_report = bot.sent_messages[-1]
        assert "Already tracked: 2" in second_report
        assert "Ignored (partner): 2" in second_report
        assert "New listings to review: 0" in second_report

    async with db_setup() as session:
        g1 = await session.get(XboxGame, "BX3M8L83BBRW")
        g2 = await session.get(XboxGame, "9NFC27TEST01")
        assert g1 is not None and g1.us_sale_price_usd == pytest.approx(20.00)
        assert g2 is None  # Partner listing's XboxGame was NOT inserted

        l1 = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 5957900)
        )
        l2 = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 5997931)
        )
        assert l1 is not None and l1.is_active is True and l1.current_price_usd == pytest.approx(27.48)
        assert l2 is None  # Partner listing was NEVER tracked

        ignored_partner = await session.get(SystemSetting, "AUTO_SYNC_IGNORED:5997931")
        ignored_unmatched = await session.get(SystemSetting, "AUTO_SYNC_IGNORED:6111222")
        assert ignored_partner is not None and ignored_partner.value == "true"
        assert ignored_unmatched is not None and ignored_unmatched.value == "true"

    assert updated_price_payloads == [
        [{"product_id": 5957900, "price": 27.48}]
    ]


async def test_autosync_track_stop_loss_alert_and_duplicate_xbox_guard(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify:
      1. Tracking a listing whose competitor is below stop-loss triggers floor pinning + pause button.
      2. If two untracked Digiseller listings share the same Xbox ID (e.g. seller vs partner),
         /auto_sync shows both; once one is tracked, attempting to track the second warns cleanly.
    """
    import json
    from sqlalchemy import select
    from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
    from tests.test_market_scanner import make_dc_product

    monkeypatch.setattr(settings, "DRY_RUN", False)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="shared.acc@outlook.com",
                encrypted_password=encrypt("Pw!123", configured_settings),
                encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                proxy_url="direct://shared.acc@outlook.com",
                balance_usd=200.0,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )

    updated_price_payloads: list[Any] = []

    def http_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if request.url.path == "/api/apilogin":
            return httpx.Response(200, json={"retval": 0, "token": "TOK_SHARED"})
        if request.url.path == "/api/seller-goods":
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "rows": [
                        {
                            "id_goods": 700001,
                            "name_goods": "EA Sports FC 27 Xbox Key (Seller)",
                            "cnt_sell": 20,
                            "price_usd": "28.00",
                        },
                        {
                            "id_goods": 700002,
                            "name_goods": "EA Sports FC 27 Xbox Key (Partner)",
                            "cnt_sell": 40,
                            "price_usd": "29.00",
                        },
                    ],
                },
            )
        if request.url.path == "/api/product/edit/prices":
            updated_price_payloads.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"retval": 0})
        if "productFamilies/autosuggest" in url_str:
            return httpx.Response(
                200,
                json={
                    "Results": [
                        {
                            "ProductFamilyName": "Games",
                            "Products": [{"ProductId": "9NFC27SHARED", "Title": "EA Sports FC 27"}],
                        }
                    ]
                },
            )
        if "displaycatalog.mp.microsoft.com/v7.0/products" in url_str:
            return httpx.Response(
                200,
                json={
                    "Products": [
                        make_dc_product(
                            product_id="9NFC27SHARED",
                            title="EA Sports FC 27",
                            list_price=20.00,
                            msrp=69.99,
                        )
                    ]
                },
            )
        raise AssertionError(f"Unexpected HTTP call: {url_str}")

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=999001,
                title="EA Sports FC 27 Xbox Key",
                price_usd=Decimal("15.00"),  # below floor $21.58
                sales_count=30,
                seller_id=333222,
                seller_name="CheapDumper",
            )
        ]
    )

    auth = DigisellerAuth(1460977, "TEST_API_KEY")
    async with httpx.AsyncClient(transport=httpx.MockTransport(http_handler)) as http:
        real_digi = DigisellerClient(auth, http)
        xbox_cat = XboxCatalogClient(http, min_delay_s=0.0)
        bot = RecordingBot()
        _, dp = create_bot_and_dispatcher(
            bot=bot,  # type: ignore[arg-type]
            session_factory=db_setup,
            digiseller_client=real_digi,
            plati_analyzer=mock_analyzer,
            xbox_catalog=xbox_cat,
            enable_scheduler=False,
        )

        # Both #700001 and #700002 appear in review cards
        await dp.feed_update(bot, make_message_update("/auto_sync", update_id=30))  # type: ignore[arg-type]
        cards = [
            (text, markup)
            for _cid, text, markup in bot.sent_payloads
            if markup is not None and "Candidate #" in text
        ]
        assert len(cards) == 2

        # Track #700001 -> pins at Stop-Loss Floor $21.58 + attaches pause button
        await dp.feed_update(
            bot,
            make_callback_update(  # type: ignore[arg-type]
                "autosync_track:700001:9NFC27SHARED:20.00",
                update_id=31,
                message_text=cards[0][0],
            ),
        )
        _cid, track_text, track_markup = bot.sent_payloads[-1]
        assert "STOP-LOSS" in track_text
        assert "$21.58" in track_text
        assert "CheapDumper @ $15.00" in track_text
        assert track_markup is not None
        pause_btns = [btn for row in track_markup.inline_keyboard for btn in row]
        assert any(btn.text == "⏸️ إيقاف الإعلان مؤقتاً" for btn in pause_btns)
        assert updated_price_payloads == [[{"product_id": 700001, "price": 21.58}]]

        # Trying to track partner's duplicate #700002 for same Xbox ID warns cleanly without DB error
        await dp.feed_update(
            bot,
            make_callback_update(  # type: ignore[arg-type]
                "autosync_track:700002:9NFC27SHARED:20.00",
                update_id=32,
                message_text=cards[1][0],
            ),
        )
        assert "already linked to Digiseller listing #700001" in bot.sent_messages[-1]

    async with db_setup() as session:
        rows = (await session.scalars(select(DigisellerListing))).all()
        assert len(rows) == 1
        assert rows[0].digiseller_product_id == 700001
        assert rows[0].current_price_usd == pytest.approx(21.58)


async def test_sync_listings_calls_get_seller_goods_and_marks_tracked_vs_untracked(
    db_setup, configured_settings
):
    import json

    # Seed one already-tracked listing (#5957900)
    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NSYNC000001",
        title="Tracked Game",
        xbox_sale_price=20.00,
        digi_pid=5957900,
        current_price=34.99,
    )

    captured_payloads: list[dict[str, Any]] = []

    def digi_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/apilogin":
            return httpx.Response(200, json={"retval": 0, "token": "TOK_SYNC"})
        if request.url.path == "/api/seller-goods":
            body = json.loads(request.content.decode("utf-8"))
            captured_payloads.append(body)
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "rows": [
                        {
                            "id_goods": 5957900,
                            "name_goods": "Tracked Game Xbox Key",
                            "cnt_sell": 145,
                            "price_usd": "34.99",
                        },
                        {
                            "id_goods": 6123456,
                            "name_goods": "Untracked Hit Game Xbox Key",
                            "cnt_sell": 88,
                            "price_usd": "42.50",
                        },
                    ],
                },
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    auth = DigisellerAuth(1460977, "TEST_API_KEY")
    async with httpx.AsyncClient(transport=httpx.MockTransport(digi_handler)) as http:
        real_digi = DigisellerClient(auth, http)
        bot = RecordingBot()
        _, dp = create_bot_and_dispatcher(
            bot=bot,  # type: ignore[arg-type]
            session_factory=db_setup,
            digiseller_client=real_digi,
            enable_scheduler=False,
        )
        await dp.feed_update(bot, make_message_update("/sync_listings", update_id=20))  # type: ignore[arg-type]

    assert len(captured_payloads) == 1
    assert captured_payloads[0] == {
        "id_seller": 1460977,
        "order_col": "cntsell",
        "order_dir": "desc",
        "rows": 100,
        "page": 1,
        "currency": "USD",
    }

    sync_msg = bot.sent_messages[-1]
    assert "#5957900" in sync_msg
    assert "Tracked Game Xbox Key" in sync_msg
    assert "Sales: 145" in sync_msg
    assert "$34.99" in sync_msg
    assert "✅ Tracked (Active, 9NSYNC000001)" in sync_msg

    assert "#6123456" in sync_msg
    assert "Untracked Hit Game Xbox Key" in sync_msg
    assert "Sales: 88" in sync_msg
    assert "$42.50" in sync_msg
    assert "🆕 Untracked" in sync_msg
    assert "/auto_sync" in sync_msg


async def test_session_engine_supports_sqlite_and_postgresql_asyncpg(tmp_path):
    from sqlalchemy import event
    from src.db.session import (
        _build_engine_kwargs,
        _sqlite_pragmas,
        create_configured_async_engine,
        normalize_database_url,
    )

    sqlite_url = f"sqlite+aiosqlite:///{tmp_path / 'dialect.db'}"
    sqlite_kwargs, is_sqlite = _build_engine_kwargs(sqlite_url)
    assert is_sqlite is True
    assert sqlite_kwargs["connect_args"] == {"check_same_thread": False, "timeout": 30}
    assert "pool_pre_ping" not in sqlite_kwargs

    sqlite_engine = create_configured_async_engine(sqlite_url)
    try:
        assert event.contains(sqlite_engine.sync_engine, "connect", _sqlite_pragmas) is True
    finally:
        await sqlite_engine.dispose()

    # postgres:// and postgresql:// normalize to postgresql+asyncpg:// and strip incompatible params
    assert (
        normalize_database_url(
            "postgres://postgres:secret@db.example.supabase.co:5432/postgres?sslmode=require&channel_binding=require"
        )
        == "postgresql+asyncpg://postgres:secret@db.example.supabase.co:5432/postgres"
    )
    assert (
        normalize_database_url(
            "postgresql://postgres:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres?pgbouncer=true&sslmode=require&application_name=plati"
        )
        == "postgresql+asyncpg://postgres:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres?application_name=plati"
    )

    pg_url = "postgresql://postgres:secret@db.example.supabase.co:5432/postgres?sslmode=require"
    pg_kwargs, is_pg_sqlite = _build_engine_kwargs(pg_url)
    assert is_pg_sqlite is False
    assert pg_kwargs["connect_args"] == {"ssl": "require"}
    assert pg_kwargs["pool_pre_ping"] is True

    pooler_url = "postgresql://postgres:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres?pgbouncer=true"
    pooler_kwargs, _ = _build_engine_kwargs(pooler_url)
    assert pooler_kwargs["connect_args"] == {"ssl": "require", "statement_cache_size": 0}
    assert pooler_kwargs["pool_pre_ping"] is True

    pg_engine = create_configured_async_engine(pg_url)
    try:
        assert pg_engine.pool._pre_ping is True
        assert pg_engine.url.drivername == "postgresql+asyncpg"
        assert event.contains(pg_engine.sync_engine, "connect", _sqlite_pragmas) is False
    finally:
        await pg_engine.dispose()



# ============================================================
#  7. Russian Title Matching, /auto_sync Undo, Bulk Ignore,
#     Manual Link & Option C Repricer Fast-Path Tests
# ============================================================


async def test_russian_edition_title_cleaning_and_autosuggest_match():
    """
    Verify Task 2 Russian-to-English title normalization (`Стандартное` -> `Standard`,
    `Ультимативное` -> `Ultimate`, `Делюкс` -> `Deluxe`, `&`/Cyrillic cleanup) and
    parenthetical alias matching (`GTA 6`) in `_clean_autosuggest_query` &
    `search_xbox_product_by_title`.
    """
    from src.modules.market_scanner.xbox_catalog import (
        _clean_autosuggest_query,
        search_xbox_product_by_title,
    )
    from tests.test_market_scanner import make_dc_product

    assert (
        _clean_autosuggest_query(
            "Ключ Ultimate Edition Grand Theft Auto VI (GTA 6) для Xbox Series X|S"
        )
        == "Ultimate Edition Grand Theft Auto VI (GTA 6)"
    )
    assert (
        _clean_autosuggest_query(
            "EA SPORTS FC 27 Стандартное издание XBOX One & XBOX Series X|S"
        )
        == "EA SPORTS FC 27 Standard Edition"
    )
    assert (
        _clean_autosuggest_query("Alan Wake 2 Делюкс издание для XBOX")
        == "Alan Wake 2 Deluxe Edition"
    )
    assert (
        _clean_autosuggest_query("Red Dead Redemption 2 Ультимативное издание Xbox")
        == "Red Dead Redemption 2 Ultimate Edition"
    )

    seen_queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "productFamilies/autosuggest" in url_str:
            q = request.url.params.get("query") or ""
            seen_queries.append(q)
            if "Grand Theft Auto VI" in q:
                return httpx.Response(
                    200,
                    json={
                        "Results": [
                            {
                                "ProductFamilyName": "Games",
                                "Products": [
                                    {"ProductId": "9NGTA6ULTIM8", "Title": "Grand Theft Auto VI: Ultimate Edition"},
                                    {"ProductId": "9NGTA6STANDR", "Title": "Grand Theft Auto VI"},
                                ],
                            }
                        ]
                    },
                )
            if "EA SPORTS FC 27" in q:
                return httpx.Response(
                    200,
                    json={
                        "Results": [
                            {
                                "ProductFamilyName": "Games",
                                "Products": [{"ProductId": "9NEASPORTS27", "Title": "EA SPORTS FC™ 27"}],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={"Results": []})
        if "displaycatalog.mp.microsoft.com" in url_str:
            big_ids = set((request.url.params.get("bigIds") or "").split(","))
            prods = []
            if "9NGTA6ULTIM8" in big_ids:
                prods.append(make_dc_product(product_id="9NGTA6ULTIM8", title="Grand Theft Auto VI: Ultimate Edition", list_price=99.99, msrp=99.99))
            if "9NGTA6STANDR" in big_ids:
                prods.append(make_dc_product(product_id="9NGTA6STANDR", title="Grand Theft Auto VI", list_price=69.99, msrp=69.99))
            if "9NEASPORTS27" in big_ids:
                prods.append(make_dc_product(product_id="9NEASPORTS27", title="EA SPORTS FC™ 27", list_price=69.99, msrp=69.99))
            return httpx.Response(200, json={"Products": prods})
        raise AssertionError(f"Unexpected URL: {url_str}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        gta6 = await search_xbox_product_by_title(
            "Ключ Ultimate Edition Grand Theft Auto VI (GTA 6) для Xbox Series X|S",
            httpx_client=http,
        )
        fc27 = await search_xbox_product_by_title(
            "EA SPORTS FC 27 Стандартное издание XBOX One & XBOX Series X|S",
            httpx_client=http,
        )

    assert gta6 is not None
    assert gta6.product_id == "9NGTA6ULTIM8"
    assert gta6.edition == "Ultimate"
    assert fc27 is not None
    assert fc27.product_id == "9NEASPORTS27"
    assert fc27.edition == "Standard"
    assert any("Grand Theft Auto VI" in q for q in seen_queries)
    assert any("EA SPORTS FC 27" in q for q in seen_queries)


async def test_autosync_undo_unignore_ignore_partner_and_manual_link_flow(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify all Task 2 Telegram admin additions:
      1. `autosync_ignore:{pid}` includes inline `[↩️ تراجع عن التجاهل / Undo]` (`autosync_unignore:{pid}`).
      2. Clicking Undo removes `AUTO_SYNC_IGNORED:{pid}`.
      3. `/unignore <id>` deletes `AUTO_SYNC_IGNORED:{id}`.
      4. `/ignore_partner <id1> <id2>` ignores multiple partner listings AND sets `is_active=False`
         if any were tracked in `digiseller_listings`.
      5. Unmatched items expose `[🔗 ربط يدوي بـ Xbox ID]` (`autosync_manual:{pid}`), allowing US
         cost entry (`69.99 Grand Theft Auto VI Ultimate`) to link & immediately trigger `-$0.02` Repricer.
    """
    from sqlalchemy import select
    from tests.test_market_scanner import make_dc_product

    monkeypatch.setattr(settings, "DRY_RUN", False)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="manual@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="enc",
                proxy_url="direct://manual@outlook.com",
                balance_usd=500.0,
                funding_rate=0.80,
                status=MSAccountStatus.active.value,
            )
        )
        session.add(
            XboxGame(
                product_id="9NPARTNER001",
                title="Partner Tracked Game",
                edition="Standard",
                us_list_price_usd=30.0,
                us_sale_price_usd=20.0,
                is_on_sale=True,
            )
        )
        await session.flush()
        session.add(
            DigisellerListing(
                digiseller_product_id=6400788,
                xbox_product_id="9NPARTNER001",
                current_price_usd=29.99,
                is_active=True,
            )
        )
        await session.commit()

    updated_price_payloads: list[dict[int, Decimal]] = []
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.get_seller_goods = AsyncMock(
        return_value=[
            {
                "id": 6420751,
                "name": "Ключ Ultimate Edition Grand Theft Auto VI (GTA 6) для Xbox Series X|S",
                "price_usd": "89.99",
                "is_available": 1,
            }
        ]
    )
    mock_digi.get_product_data = AsyncMock(
        return_value={
            "retval": 0,
            "product": {
                "id": 6420751,
                "name": "Ключ Ultimate Edition Grand Theft Auto VI (GTA 6) для Xbox Series X|S",
                "prices": {"default": {"USD": 89.99}},
            },
        }
    )

    async def fake_bulk_update(price_map: dict[int, Decimal]) -> dict[str, Any]:
        updated_price_payloads.append(dict(price_map))
        return {"retval": 0}

    mock_digi.update_prices_bulk = AsyncMock(side_effect=fake_bulk_update)

    mock_xbox = MagicMock()
    mock_xbox.search_xbox_product_by_title = AsyncMock(return_value=None)  # Unmatched pre-order
    mock_xbox.fetch_product_metadata_relaxed = AsyncMock(
        return_value=make_dc_product(
            product_id="9NGTA6PREORD",
            title="Grand Theft Auto VI: Ultimate Edition",
            list_price=99.99,
            msrp=99.99,
        )
    )

    mock_plati = MagicMock()
    # Competitor at $95.00; cost=$69.99 * 0.80 = $55.992, floor ~$62.62, target = $94.98
    mock_plati.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=9888001,
                title="Grand Theft Auto VI Ultimate Edition Xbox Key",
                price_usd=Decimal("95.00"),
                sales_count=20,
                seller_name="RivalKey",
                seller_id=999,
            )
        ]
    )

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,
        session_factory=db_setup,
        digiseller_client=mock_digi,
        xbox_catalog=mock_xbox,
        plati_analyzer=mock_plati,
        enable_scheduler=False,
    )

    # 1. Ignore #6420751 -> confirmation includes inline Undo button
    await dp.feed_update(bot, make_callback_update("autosync_ignore:6420751", update_id=101))  # type: ignore[arg-type]
    _, ignore_text, ignore_markup = bot.sent_payloads[-1]
    assert "AUTO_SYNC_IGNORED:6420751=true" in ignore_text
    assert ignore_markup is not None
    undo_btn = ignore_markup.inline_keyboard[0][0]
    assert undo_btn.callback_data == "autosync_unignore:6420751"

    # 2. Click Undo -> restores #6420751
    await dp.feed_update(bot, make_callback_update("autosync_unignore:6420751", update_id=102))  # type: ignore[arg-type]
    assert "Undo complete" in bot.sent_messages[-1]
    async with db_setup() as session:
        assert await session.get(SystemSetting, "AUTO_SYNC_IGNORED:6420751") is None

    # 3. Ignore again, then restore via /unignore command
    await dp.feed_update(bot, make_callback_update("autosync_ignore:6420751", update_id=103))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("/unignore 6420751", update_id=104))  # type: ignore[arg-type]
    assert "#6420751" in bot.sent_messages[-1]
    async with db_setup() as session:
        assert await session.get(SystemSetting, "AUTO_SYNC_IGNORED:6420751") is None

    # 4. /ignore_partner bulk ignores both #6400788 (deactivating tracked row!) and #6389571
    await dp.feed_update(bot, make_message_update("/ignore_partner 6400788 6389571", update_id=105))  # type: ignore[arg-type]
    ignore_bulk_msg = bot.sent_messages[-1]
    assert "#6400788" in ignore_bulk_msg and "#6389571" in ignore_bulk_msg
    async with db_setup() as session:
        assert (await session.get(SystemSetting, "AUTO_SYNC_IGNORED:6400788")).value == "true"  # type: ignore[union-attr]
        assert (await session.get(SystemSetting, "AUTO_SYNC_IGNORED:6389571")).value == "true"  # type: ignore[union-attr]
        partner_listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6400788)
        )
        assert partner_listing is not None and partner_listing.is_active is False

    # 5. Run /auto_sync -> #6420751 is unmatched and renders [🔗 ربط يدوي بـ Xbox ID]
    await dp.feed_update(bot, make_message_update("/auto_sync", update_id=106))  # type: ignore[arg-type]
    _, unmatched_text, unmatched_markup = bot.sent_payloads[-1]
    assert "#6420751" in unmatched_text
    assert unmatched_markup is not None
    unmatched_btns = {b.text: b.callback_data for row in unmatched_markup.inline_keyboard for b in row}
    assert unmatched_btns["🔗 ربط يدوي بـ Xbox ID"] == "autosync_manual:6420751"

    # 6. Click Manual Link button & send direct US cost USD for pre-order
    await dp.feed_update(bot, make_callback_update("autosync_manual:6420751", update_id=107))  # type: ignore[arg-type]
    assert "Manual Link for Plati Listing #6420751" in bot.sent_messages[-1]
    await dp.feed_update(
        bot,
        make_message_update("69.99 Grand Theft Auto VI Ultimate", update_id=108),  # type: ignore[arg-type]
    )
    confirm_msg = bot.sent_messages[-1]
    assert "Tracking Enabled" in confirm_msg
    assert "#6420751" in confirm_msg
    assert "$94.98" in confirm_msg
    assert updated_price_payloads == [{6420751: Decimal("94.98")}]

    async with db_setup() as session:
        gta_listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6420751)
        )
        assert gta_listing is not None
        assert gta_listing.is_active is True
        assert gta_listing.current_price_usd == pytest.approx(94.98)
        assert len(gta_listing.xbox_product_id) <= 12


async def test_repricer_fast_path_uses_plati_comp_cache_and_shared_list2(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify Option C Phase 3 fast Repricer path:
      - Reads PLATI_COMP_CACHE:{xbox_product_id} from SystemSetting.
      - Runs ONE shared POST /api/products/list2 call across cached competitor PIDs.
      - Runs lightweight cached block_goods_category_2.asp check WITHOUT calling
        suggest.ashx or /games/product/.
      - Detects a brand-new cheaper competitor and undercuts by -$0.02 above stop-loss.
    """
    from src.modules.market_scanner.repricer import parse_plati_comp_cache, save_plati_comp_cache

    monkeypatch.setattr(settings, "DRY_RUN", False)
    await _seed_listing(
        db_setup,
        configured_settings,
        digi_pid=500001,
        current_price=32.00,
    )
    async with db_setup() as session:
        await save_plati_comp_cache(
            session,
            "9NREPR000001",
            {
                "id_cb": 999,
                "id_cs": [1234],
                "cataloguer_q": "Elden Ring",
                "edition": "Standard",
                "competitor_pids": [77001],
            },
        )
        await session.commit()

    suggest_calls = 0
    list2_calls = 0
    block_calls = 0
    data_calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal suggest_calls, list2_calls, block_calls
        url_str = str(request.url)
        if "/api/suggest.ashx" in url_str:
            suggest_calls += 1
            raise AssertionError("Fast path should NOT call suggest.ashx when cache exists")
        if "/api/products/list2" in url_str:
            list2_calls += 1
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 77001,
                        "id_seller": 222,
                        "name": "Elden Ring Xbox Series X|S Key",
                        "info": "25-digit official Xbox key.",
                        "price_usd": 31.50,
                        "in_stock": 1,
                        "cnt_sell": 20,
                    }
                ],
            )
        if "/asp/block_goods_category_2.asp" in url_str:
            block_calls += 1
            html_payload = (
                '2|29|31|<li class="section-list__item">'
                '<a class="card" href="/itm/elden-ring/77002" title="Elden Ring Xbox Key" product_id="77002">'
                '<span class="title-bold">29.00&nbsp;$</span></a></li>'
                '<li class="section-list__item">'
                '<a class="card" href="/itm/elden-ring/77001" title="Elden Ring Xbox Key" product_id="77001">'
                '<span class="title-bold">31.50&nbsp;$</span></a></li>'
            )
            return httpx.Response(200, text=html_payload)
        if "/api/products/77002/data" in url_str:
            data_calls.append(77002)
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "product": {
                        "id": 77002,
                        "name": "Elden Ring Xbox Key",
                        "is_available": 1,
                        "prices": {"default": {"USD": 29.00}},
                        "statistics": {"sales": 30, "good_reviews": 29},
                        "seller": {"id": 333, "name": "FastUndercut"},
                        "info": "25-digit official Xbox key.",
                    },
                },
            )
        raise AssertionError(f"Unexpected HTTP call: {url_str}")

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    bot = RecordingBot()

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0)
        async with db_setup() as session:
            result = await RepricerService().run_reprice_cycle(session, analyzer, mock_digi, bot)
            await session.commit()
            updated_row = await session.get(SystemSetting, "PLATI_COMP_CACHE:9NREPR000001")

    assert suggest_calls == 0
    assert list2_calls == 1
    assert block_calls == 1
    assert data_calls == [77002]
    assert result.updated_count == 1
    assert result.outcomes[0].decision.target_price_usd == Decimal("28.98")
    mock_digi.update_prices_bulk.assert_awaited_once_with({500001: Decimal("28.98")})
    assert updated_row is not None
    parsed = parse_plati_comp_cache(updated_row.value)
    assert parsed is not None
    assert parsed["competitor_pids"] == [77002, 77001]


# ============================================================
#  8. Notification Deduplication & Per-Listing /set_floor Tests
# ============================================================


async def test_repricer_deduplication_suppresses_unchanged_cron_spam_and_allows_manual_reprice(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify Live Issue #1 (Stop Repetitive Repricer Telegram Spam):
      - Scheduled runs (via BotScheduler / /api/cron/fast) persist
        ``SystemSetting('REPRICE_LAST_SIG:{pid}')`` containing
        ``f'{dry_run}:{action}:{current_price}:{target_price}:{competitor_price}:{stop_loss_hit}'``.
      - Repeat scheduled runs with identical signatures suppress Telegram alerts.
      - Competitor/price/action/dry_run changes re-enable notification and update signature.
      - Manual ``/reprice`` ALWAYS replies to admin even when signatures match.
    """
    from src.modules.market_scanner.repricer import (
        build_reprice_signature,
        reprice_last_sig_key,
    )

    monkeypatch.setattr(settings, "DRY_RUN", True)
    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NDEDUP00001",
        title="Dedup Game",
        xbox_sale_price=20.00,
        digi_pid=610001,
        current_price=30.00,
    )

    comp_price = Decimal("28.50")

    def make_comps() -> list[CompetitorListing]:
        return [
            CompetitorListing(
                product_id=93001,
                title="Dedup Game Xbox Key",
                price_usd=comp_price,
                sales_count=20,
                seller_id=444001,
                seller_name="RivalDedup",
            )
        ]

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(side_effect=lambda *a, **kw: make_comps())
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        plati_analyzer=mock_analyzer,
        enable_scheduler=True,
    )
    sched: BotScheduler = dp["scheduler"]

    # 1. First scheduled run (DRY_RUN=True, undercut 30.00 -> 28.48) sends Telegram alert & saves sig
    res1 = await sched.run_auto_repricer()
    assert res1.updated_count == 1
    assert res1.notification_suppressed is False
    assert len(bot.sent_messages) == 1
    expected_sig1 = build_reprice_signature(True, res1.outcomes[0])
    assert expected_sig1 == "True:undercut:30.00:28.48:28.50:False"

    async with db_setup() as session:
        sig_row = await session.get(SystemSetting, reprice_last_sig_key(610001))
        assert sig_row is not None
        assert sig_row.value == expected_sig1

    # 2. Second scheduled run with unchanged market suppresses spam completely
    res2 = await sched.run_auto_repricer()
    assert res2.updated_count == 1
    assert res2.notification_suppressed is True
    assert len(bot.sent_messages) == 1

    # 3. Manual /reprice ALWAYS responds even though signature matches
    await dp.feed_update(bot, make_message_update("/reprice", update_id=50))  # type: ignore[arg-type]
    assert len(bot.sent_messages) == 2
    assert "$30.00 → $28.48" in bot.sent_messages[-1]

    # 4. Competitor lowers price -> signature changes -> scheduled run notifies again
    comp_price = Decimal("27.00")
    res3 = await sched.run_auto_repricer()
    assert res3.notification_suppressed is False
    assert len(bot.sent_messages) == 3
    assert "$26.98" in bot.sent_messages[-1]

    # 5. Live stop-loss pinned at floor ($21.58): alerts once on dump, suppresses repeats,
    #    and alerts again only when competitor drops further
    monkeypatch.setattr(settings, "DRY_RUN", False)
    async with db_setup() as session:
        from sqlalchemy import select

        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 610001)
        )
        assert listing is not None
        listing.current_price_usd = 21.58

    comp_price = Decimal("16.00")
    res4 = await sched.run_auto_repricer()
    assert res4.stop_loss_count == 1
    assert res4.notification_suppressed is False
    assert len(bot.sent_messages) == 4

    res5 = await sched.run_auto_repricer()
    assert res5.stop_loss_count == 1
    assert res5.notification_suppressed is True
    assert len(bot.sent_messages) == 4  # suppressed!

    comp_price = Decimal("15.50")
    res6 = await sched.run_auto_repricer()
    assert res6.stop_loss_count == 1
    assert res6.notification_suppressed is False
    assert len(bot.sent_messages) == 5


async def test_set_floor_command_overrides_stop_loss_and_displays_in_listings(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify Live Issue #4 (/set_floor <pid> <price|auto>) + Phase 1 Breakeven Guard:
      - Mathematical breakeven for $99.99 @ 0.85 (5% fee) = ceil((84.9915)/0.95) = $89.47;
        Auto floor ($3.50 min profit) = $93.15.
      - Hard safety guard REJECTS any custom floor below mathematical breakeven
        (e.g. $83.50 or $89.46) and rejects untracked product IDs without saving to DB.
      - /set_floor 6420751 90.00 (>= breakeven $89.47) persists
        SystemSetting('LISTING_FLOOR:6420751')='90.00'.
      - RepricerService uses 90.00 as the hard stop-loss floor (overriding the higher
        automatic $93.15 floor), allowing undercutting xboxigri @ $91.50 -> $91.48,
        and pinning to $90.00 when a competitor dumps below $90.00.
      - Even if a stale DB LISTING_FLOOR sits below breakeven, compute_reprice_decision
        clamps the floor up to breakeven ($89.47).
      - /listings displays the active custom floor alongside the auto floor.
      - /set_floor 6420751 auto removes the custom floor and restores the automatic floor.
    """
    from src.modules.market_scanner.repricer import listing_floor_key

    monkeypatch.setattr(settings, "DRY_RUN", False)

    # Seed GTA VI Ultimate: Xbox US $99.99 @ 0.85 -> breakeven = $89.47, auto floor = $93.15
    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NGTA6ULTIM8",
        title="Grand Theft Auto VI: Ultimate Edition",
        xbox_sale_price=99.99,
        digi_pid=6420751,
        current_price=94.50,
    )

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    comp_price = Decimal("91.50")
    mock_analyzer.find_key_competitors = AsyncMock(
        side_effect=lambda *a, **kw: [
            CompetitorListing(
                product_id=6424225,
                title="Grand Theft Auto VI Ultimate Edition XBOX",
                price_usd=comp_price,
                sales_count=0,
                seller_id=804316,
                seller_name="xboxigri",
            )
        ]
    )
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        plati_analyzer=mock_analyzer,
        enable_scheduler=False,
    )

    # Non-admin cannot invoke /set_floor
    from tests.test_telegram_handlers import NON_ADMIN_ID, make_message_update as make_msg_user

    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_msg_user("/set_floor 6420751 90.00", user_id=NON_ADMIN_ID, update_id=60),
    )
    assert bot.sent_messages == []

    # Invalid usage replies cleanly
    await dp.feed_update(bot, make_message_update("/set_floor 6420751", update_id=61))  # type: ignore[arg-type]
    assert "Usage" in bot.sent_messages[-1]

    # Untracked product ID rejected before saving
    await dp.feed_update(bot, make_message_update("/set_floor 9999999 50.00", update_id=610))  # type: ignore[arg-type]
    assert "not tracked" in bot.sent_messages[-1]
    async with db_setup() as session:
        assert await session.get(SystemSetting, listing_floor_key(9999999)) is None

    # Loss-making floors below mathematical breakeven ($89.47) MUST be rejected
    for bad_floor in ("83.50", "89.46"):
        await dp.feed_update(bot, make_message_update(f"/set_floor 6420751 {bad_floor}", update_id=611))  # type: ignore[arg-type]
        reject_msg = bot.sent_messages[-1]
        assert "Rejected" in reject_msg
        assert "$89.47" in reject_msg
        async with db_setup() as session:
            assert await session.get(SystemSetting, listing_floor_key(6420751)) is None

    # 1. Set safe custom floor $90.00 (>= breakeven $89.47) for #6420751
    await dp.feed_update(bot, make_message_update("/set_floor 6420751 90.00", update_id=62))  # type: ignore[arg-type]
    set_msg = bot.sent_messages[-1]
    assert "Custom Stop-Loss Floor Updated" in set_msg
    assert "$90.00" in set_msg
    assert "$89.47" in set_msg
    assert "$93.15" in set_msg

    async with db_setup() as session:
        setting = await session.get(SystemSetting, listing_floor_key(6420751))
        assert setting is not None
        assert setting.value == "90.00"

    # 2. /listings shows custom floor alongside auto floor
    await dp.feed_update(bot, make_message_update("/listings", update_id=63))  # type: ignore[arg-type]
    listings_msg = bot.sent_messages[-1]
    assert "#6420751" in listings_msg
    assert "Floor: $90.00 (Custom; Auto: $93.15)" in listings_msg

    # 3. /reprice undercuts xboxigri $91.50 -> $91.48 instead of pinning at $93.15
    await dp.feed_update(bot, make_message_update("/reprice", update_id=64))  # type: ignore[arg-type]
    reprice_msg = bot.sent_messages[-1]
    assert "$94.50 → $91.48" in reprice_msg
    assert "Hard Stop-Loss Floor: $90.00 [Custom]" in reprice_msg
    mock_digi.update_prices_bulk.assert_awaited_with({6420751: Decimal("91.48")})

    # 4. Competitor dumps below $90.00 -> pins to custom floor $90.00 (not $93.15)
    comp_price = Decimal("85.00")
    async with db_setup() as session:
        res_dump = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )
    assert res_dump.outcomes[0].decision.floor_price_usd == Decimal("90.00")
    assert res_dump.outcomes[0].decision.target_price_usd == Decimal("90.00")
    assert res_dump.outcomes[0].decision.stop_loss_hit is True
    assert res_dump.outcomes[0].custom_floor_active is True

    # Defense-in-depth: even if a legacy DB row has floor < breakeven ($80.00), Repricer clamps to $89.47
    async with db_setup() as session:
        row = await session.get(SystemSetting, listing_floor_key(6420751))
        assert row is not None
        row.value = "80.00"
        await session.flush()
        res_clamped = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )
    assert res_clamped.outcomes[0].decision.floor_price_usd == Decimal("89.47")
    assert res_clamped.outcomes[0].decision.target_price_usd == Decimal("89.47")
    assert res_clamped.outcomes[0].decision.expected_net_profit_usd >= Decimal("0.00")

    # 5. /set_floor 6420751 auto clears override & restores $93.15 auto floor
    await dp.feed_update(bot, make_message_update("/set_floor 6420751 auto", update_id=65))  # type: ignore[arg-type]
    auto_msg = bot.sent_messages[-1]
    assert "Custom Floor Cleared" in auto_msg
    assert "$93.15" in auto_msg

    async with db_setup() as session:
        assert await session.get(SystemSetting, listing_floor_key(6420751)) is None

    await dp.feed_update(bot, make_message_update("/listings", update_id=66))  # type: ignore[arg-type]
    assert "Floor: $93.15 |" in bot.sent_messages[-1]

    async with db_setup() as session:
        res_restored = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot
        )
    assert res_restored.outcomes[0].decision.floor_price_usd == Decimal("93.15")
    assert res_restored.outcomes[0].decision.target_price_usd == Decimal("93.15")
    assert res_restored.outcomes[0].custom_floor_active is False


async def test_cron_fast_suppresses_duplicate_reprice_telegram_notifications(
    db_setup, configured_settings, monkeypatch
):
    """Verify repeated ``GET /api/cron/fast`` calls suppress identical repricer alerts."""
    from httpx import ASGITransport
    from src.modules.fulfillment_portal.main import create_app

    monkeypatch.setattr(settings, "CRON_SECRET", "cron-dedup-secret")
    monkeypatch.setattr(settings, "DRY_RUN", True)

    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NCRONDEDUP1",
        title="Cron Dedup Game",
        xbox_sale_price=20.00,
        digi_pid=620001,
        current_price=30.00,
    )

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)
    mock_digi.set_product_active = AsyncMock(return_value=None)
    mock_digi.get_recent_sales = AsyncMock(return_value={"retval": 0, "rows": []})

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=94001,
                title="Cron Dedup Game Xbox Key",
                price_usd=Decimal("28.50"),
                sales_count=12,
                seller_id=444002,
                seller_name="RivalCronDedup",
            )
        ]
    )

    bot = RecordingBot()
    app = create_app(
        session_factory=db_setup,
        digiseller_client=mock_digi,
        bot=bot,
        plati_analyzer=mock_analyzer,
    )

    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp1 = await client.get("/api/cron/fast?secret=cron-dedup-secret")
        assert resp1.status_code == 200
        assert resp1.json()["reprice"]["updated_count"] == 1
        assert resp1.json()["reprice"]["notification_suppressed"] is False
        assert len(bot.sent_messages) == 1

        resp2 = await client.get("/api/cron/fast?secret=cron-dedup-secret")
        assert resp2.status_code == 200
        assert resp2.json()["reprice"]["updated_count"] == 1
        assert resp2.json()["reprice"]["notification_suppressed"] is True
        assert len(bot.sent_messages) == 1  # Suppressed identical spam!


# ============================================================
#  9. Phase 4: Fail-Closed Repricer, Pinned/Excluded,
#     Anomalies, Throttled History, Audit Trail & --pilot-check
# ============================================================


async def test_phase4_fail_closed_stale_cache_list2_failure_and_no_competitor(
    db_setup, configured_settings, monkeypatch
):
    from src.modules.market_scanner.repricer import parse_plati_comp_cache, save_plati_comp_cache

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "REPRICER_MAX_CACHE_AGE_HOURS", 24)

    # Xbox sale = $20.00 @ 0.85 -> breakeven = $17.90, auto hard floor = $21.58
    listing_id = await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NFAILCL0001",
        title="FailClosed Game",
        xbox_sale_price=20.00,
        digi_pid=650001,
        current_price=25.00,
    )

    now_utc = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
    stale_ts = (now_utc - timedelta(hours=30)).isoformat()

    async with db_setup() as session:
        await save_plati_comp_cache(
            session,
            "9NFAILCL0001",
            {
                "id_cb": 555,
                "id_cs": [777],
                "cataloguer_q": "FailClosed Game",
                "edition": "Standard",
                "competitor_pids": [88001],
            },
        )
        row = await session.get(SystemSetting, "PLATI_COMP_CACHE:9NFAILCL0001")
        assert row is not None
        parsed = parse_plati_comp_cache(row.value)
        assert parsed is not None
        parsed["ts"] = stale_ts
        import json as _json

        row.value = _json.dumps(parsed, separators=(",", ":"))
        await session.commit()

    # 1. Stale cache (>24h) + live refresh returns OOS / empty -> hold_stale, NO price mutation, old cache preserved
    def stale_oos_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/products/list2" in url_str:
            return httpx.Response(200, json=[{"id": 88001, "price_usd": 29.00, "in_stock": 0}])
        if "/asp/block_goods_category_2.asp" in url_str:
            return httpx.Response(200, text="")
        if "/api/suggest.ashx" in url_str:
            return httpx.Response(200, json=[])
        if "/cataloguer/front/products" in url_str:
            return httpx.Response(200, json={"retval": 0, "content": {"items": []}})
        raise AssertionError(f"Unexpected URL: {url_str}")

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    bot = RecordingBot()

    async with httpx.AsyncClient(transport=httpx.MockTransport(stale_oos_handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0, max_retries=0)
        async with db_setup() as session:
            res_stale = await RepricerService().run_reprice_cycle(
                session, analyzer, mock_digi, bot, now=now_utc
            )

    assert res_stale.checked_count == 1
    assert res_stale.updated_count == 0
    assert res_stale.outcomes[0].decision.action == "hold_stale"
    assert res_stale.outcomes[0].decision.target_price_usd == Decimal("25.00")
    assert res_stale.outcomes[0].decision.should_update is False
    mock_digi.update_prices_bulk.assert_not_awaited()

    async with db_setup() as session:
        preserved = parse_plati_comp_cache(
            (await session.get(SystemSetting, "PLATI_COMP_CACHE:9NFAILCL0001")).value  # type: ignore[union-attr]
        )
        assert preserved is not None
        assert preserved["competitor_pids"] == [88001]
        assert preserved["ts"] == stale_ts

    # 2. Stale cache + current_price between breakeven ($17.90) and hard_floor ($21.58) -> still hold_stale!
    async with db_setup() as session:
        lst = await session.get(DigisellerListing, listing_id)
        assert lst is not None
        lst.current_price_usd = 19.50

    async with httpx.AsyncClient(transport=httpx.MockTransport(stale_oos_handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0, max_retries=0)
        async with db_setup() as session:
            res_above_be = await RepricerService().run_reprice_cycle(
                session, analyzer, mock_digi, bot, now=now_utc
            )
    assert res_above_be.updated_count == 0
    assert res_above_be.outcomes[0].decision.action == "hold_stale"
    assert res_above_be.outcomes[0].decision.target_price_usd == Decimal("19.50")

    # 3. list2 failure/timeout + current_price >= breakeven -> hold_uncertain (0 HTTP mutations)
    async with db_setup() as session:
        lst = await session.get(DigisellerListing, listing_id)
        assert lst is not None
        lst.current_price_usd = 25.00
        # refresh timestamp so cache is fresh, isolating list2 failure
        row = await session.get(SystemSetting, "PLATI_COMP_CACHE:9NFAILCL0001")
        parsed = parse_plati_comp_cache(row.value)  # type: ignore[union-attr]
        assert parsed is not None
        parsed["ts"] = now_utc.isoformat()
        import json as _json

        row.value = _json.dumps(parsed, separators=(",", ":"))

    def list2_timeout_handler(request: httpx.Request) -> httpx.Response:
        if "/api/products/list2" in str(request.url):
            raise httpx.ReadTimeout("Simulated list2 timeout", request=request)
        raise AssertionError(f"Should fail closed without extra calls: {request.url}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(list2_timeout_handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0, max_retries=0)
        async with db_setup() as session:
            res_l2_fail = await RepricerService().run_reprice_cycle(
                session, analyzer, mock_digi, bot, now=now_utc
            )
    assert res_l2_fail.updated_count == 0
    assert res_l2_fail.outcomes[0].decision.action == "hold_uncertain"
    assert res_l2_fail.outcomes[0].decision.target_price_usd == Decimal("25.00")
    assert len(res_l2_fail.errors) == 1
    mock_digi.update_prices_bulk.assert_not_awaited()

    # 4. list2 failure when current_price < breakeven ($15.00 < $17.90) -> steps up to hard_floor ($21.58)!
    async with db_setup() as session:
        lst = await session.get(DigisellerListing, listing_id)
        assert lst is not None
        lst.current_price_usd = 15.00

    async with httpx.AsyncClient(transport=httpx.MockTransport(list2_timeout_handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0, max_retries=0)
        async with db_setup() as session:
            res_be_rescue = await RepricerService().run_reprice_cycle(
                session, analyzer, mock_digi, bot, now=now_utc
            )
    assert res_be_rescue.updated_count == 1
    assert res_be_rescue.outcomes[0].decision.action == "recover_up"
    assert res_be_rescue.outcomes[0].decision.target_price_usd == Decimal("21.58")
    mock_digi.update_prices_bulk.assert_awaited_once_with({650001: Decimal("21.58")})

    # 5. Fresh fetch with no competitor found -> hold_no_competitor when >= hard_floor; recover_up if < hard_floor
    mock_digi.update_prices_bulk.reset_mock()
    async with db_setup() as session:
        lst = await session.get(DigisellerListing, listing_id)
        assert lst is not None
        lst.current_price_usd = 24.00

    mock_analyzer_empty = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer_empty.find_key_competitors = AsyncMock(return_value=[])
    async with db_setup() as session:
        res_no_comp = await RepricerService().run_reprice_cycle(
            session, mock_analyzer_empty, mock_digi, bot, now=now_utc
        )
    assert res_no_comp.updated_count == 0
    assert res_no_comp.outcomes[0].decision.action == "hold_no_competitor"
    assert res_no_comp.outcomes[0].decision.target_price_usd == Decimal("24.00")

    async with db_setup() as session:
        lst = await session.get(DigisellerListing, listing_id)
        assert lst is not None
        lst.current_price_usd = 20.00  # below hard_floor $21.58
        res_no_comp_low = await RepricerService().run_reprice_cycle(
            session, mock_analyzer_empty, mock_digi, bot, now=now_utc
        )
    assert res_no_comp_low.updated_count == 1
    assert res_no_comp_low.outcomes[0].decision.action == "recover_up"
    assert res_no_comp_low.outcomes[0].decision.target_price_usd == Decimal("21.58")


async def test_phase4_anomaly_rejection_pinned_acceptance_and_deduplicated_alerts(
    db_setup, configured_settings, monkeypatch
):
    import json as _json
    from src.modules.market_scanner.repricer import save_plati_comp_cache

    monkeypatch.setattr(settings, "DRY_RUN", False)
    listing_id = await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NANOM000001",
        title="EA SPORTS FC 27",
        xbox_sale_price=20.00,
        digi_pid=6420751,
        current_price=33.00,
    )

    # Pin #77001 ($30.00), exclude #77009 on listing, exclude #77010 in PLATI_COMP_CACHE
    async with db_setup() as session:
        lst = await session.get(DigisellerListing, listing_id)
        assert lst is not None
        lst.pinned_competitor_ids = "[77001]"
        lst.excluded_competitor_ids = "[77009]"
        lst.pinned_plati_id_cb = 888
        lst.pinned_plati_id_c = 1234
        await save_plati_comp_cache(
            session,
            "9NANOM000001",
            {
                "id_cb": 888,
                "id_cs": [1234],
                "cataloguer_q": "EA SPORTS FC 27",
                "edition": "Standard",
                "competitor_pids": [77001],
                "excluded_pids": [77010],
            },
        )
        await session.commit()

    # list2 returns pinned #77001 @ $30.00; block_goods discovers:
    # - #77088 @ $3.63 (unpinned trading bot: <45% of $20 = $9.00 & <60% of $30 = $18.00)
    # - #77089 @ $15.00 (unpinned outlier: <60% of pinned median $30.00 = $18.00)
    # - #77009 @ $25.00 (explicitly excluded on listing -> never even fetched!)
    # - #77010 @ $24.00 (excluded in PLATI_COMP_CACHE -> never even fetched!)
    fetched_data_ids: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/products/list2" in url_str:
            body = _json.loads(request.content.decode("utf-8"))
            assert 77001 in body["ids"]
            assert 77009 not in body["ids"]
            assert 77010 not in body["ids"]
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 77001,
                        "id_seller": 222,
                        "seller_name": "TrustedPinned",
                        "name": "EA SPORTS FC 27 Xbox Key",
                        "info": "25-digit official Xbox key",
                        "price_usd": 30.00,
                        "in_stock": 1,
                    }
                ],
            )
        if "/asp/block_goods_category_2.asp" in url_str:
            html_payload = (
                '4|3.63|30|'
                '<li class="section-list__item"><a class="card" href="/itm/77088" title="EA SPORTS FC 27 Xbox Key" product_id="77088"><span class="title-bold">3.63&nbsp;$</span></a></li>'
                '<li class="section-list__item"><a class="card" href="/itm/77089" title="EA SPORTS FC 27 Xbox Key" product_id="77089"><span class="title-bold">15.00&nbsp;$</span></a></li>'
                '<li class="section-list__item"><a class="card" href="/itm/77009" title="EA SPORTS FC 27 Xbox Key" product_id="77009"><span class="title-bold">25.00&nbsp;$</span></a></li>'
                '<li class="section-list__item"><a class="card" href="/itm/77010" title="EA SPORTS FC 27 Xbox Key" product_id="77010"><span class="title-bold">24.00&nbsp;$</span></a></li>'
            )
            return httpx.Response(200, text=html_payload)
        if "/api/products/77088/data" in url_str:
            fetched_data_ids.append(77088)
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "product": {
                        "id": 77088,
                        "name": "EA SPORTS FC 27 Xbox Key",
                        "is_available": 1,
                        "prices": {"default": {"USD": 3.63}},
                        "statistics": {"sales": 5},
                        "seller": {"id": 991, "name": "CheapBot363"},
                        "info": "25-digit official Xbox key",
                    },
                },
            )
        if "/api/products/77089/data" in url_str:
            fetched_data_ids.append(77089)
            return httpx.Response(
                200,
                json={
                    "retval": 0,
                    "product": {
                        "id": 77089,
                        "name": "EA SPORTS FC 27 Xbox Key",
                        "is_available": 1,
                        "prices": {"default": {"USD": 15.00}},
                        "statistics": {"sales": 8},
                        "seller": {"id": 992, "name": "PeerOutlier15"},
                        "info": "25-digit official Xbox key",
                    },
                },
            )
        raise AssertionError(f"Unexpected HTTP call: {url_str}")

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    bot = RecordingBot()

    now_utc = datetime(2026, 12, 6, 14, 0, 0, tzinfo=timezone.utc)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0)
        async with db_setup() as session:
            res1 = await RepricerService().run_reprice_cycle(
                session, analyzer, mock_digi, bot, now=now_utc
            )

    # Excluded #77009 and #77010 were never even fetched from /data
    assert set(fetched_data_ids) == {77088, 77089}
    assert res1.updated_count == 1
    assert res1.anomaly_count == 2
    out1 = res1.outcomes[0]
    assert out1.anomaly_flagged is True
    assert [a.product_id for a in out1.anomalies] == [77088, 77089]
    # Undercuts ONLY trusted pinned #77001 ($30.00 -> $29.98), ignoring $3.63 & $15.00!
    assert out1.competitor_product_id == 77001
    assert out1.decision.target_price_usd == Decimal("29.98")
    mock_digi.update_prices_bulk.assert_awaited_once_with({6420751: Decimal("29.98")})

    # Telegram alert sent with [🚫 استبعاد] and [📌 تثبيت كمنافس] inline buttons
    assert len(bot.sent_payloads) == 1
    _, alert_text, alert_markup = bot.sent_payloads[0]
    assert "UNPINNED PRICE ANOMALY ALERTS" in alert_text
    assert "#77088" in alert_text and "$3.63" in alert_text
    assert alert_markup is not None
    cb_data_list = [
        btn.callback_data
        for row in alert_markup.inline_keyboard
        for btn in row
        if btn.callback_data
    ]
    assert "reprice_exclude:6420751:77088" in cb_data_list
    assert "reprice_pin:6420751:77088" in cb_data_list

    # Second run 5 minutes later with identical market & anomaly suppresses repeat Telegram spam!
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0)
        async with db_setup() as session:
            res2 = await RepricerService().run_reprice_cycle(
                session,
                analyzer,
                mock_digi,
                bot,
                now=now_utc + timedelta(minutes=5),
            )
    assert res2.notification_suppressed is True
    assert len(bot.sent_payloads) == 1


async def test_phase4_stocked_vs_on_demand_repricing_and_throttled_history(
    db_setup, configured_settings, monkeypatch
):
    from sqlalchemy import select
    from src.db.models import CompetitorPriceHistory, InventoryLot

    monkeypatch.setattr(settings, "DRY_RUN", False)
    now_utc = datetime(2026, 12, 6, 15, 0, 0, tzinfo=timezone.utc)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="phase4.stock@outlook.com",
                encrypted_password=encrypt("Pw!1", configured_settings),
                encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                proxy_url="direct://phase4.stock@outlook.com",
                balance_usd=300.0,
                funding_rate=0.80,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NPH4STOCK01",
                    title="Stocked Reprice Game",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=24.99,
                    is_on_sale=True,
                    sale_end_at=now_utc - timedelta(days=1),
                ),
                XboxGame(
                    product_id="9NPH4ONDEM02",
                    title="OnDemand Reprice Game",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                    sale_end_at=now_utc + timedelta(days=2),
                ),
            ]
        )
        await session.flush()

        lot = InventoryLot(
            xbox_product_id="9NPH4STOCK01",
            digiseller_product_id=750001,
            supplier_channel="manual_stock",
            quantity_total=4,
            quantity_remaining=4,
            unit_cost_usd=25.00,
            purchased_at=now_utc - timedelta(days=2),
        )
        session.add(lot)
        await session.flush()

        # Stocked listing with cost_basis_usd=None -> falls back to InventoryLot.unit_cost_usd=25.00 (rate=1.0)
        # Floor = ceil((25.00 + 3.50) / 0.95) = $30.00
        session.add(
            DigisellerListing(
                digiseller_product_id=750001,
                xbox_product_id="9NPH4STOCK01",
                current_price_usd=36.00,
                is_active=True,
                fulfillment_mode="stocked",
                cost_basis_usd=None,
                inventory_lot_id=lot.id,
            )
        )
        # On-demand listing: live Xbox cost $20.00 * 0.80 = $16.00 -> Floor = ceil((16.00 + 3.50) / 0.95) = $20.53
        session.add(
            DigisellerListing(
                digiseller_product_id=750002,
                xbox_product_id="9NPH4ONDEM02",
                current_price_usd=28.00,
                is_active=True,
                fulfillment_mode="on_demand",
            )
        )
        await session.commit()

    stock_comp_price = Decimal("28.00")  # below stocked floor $30.00 -> pins to $30.00
    ondem_comp_price = Decimal("25.00")  # above on_demand floor $20.53 -> undercuts to $24.98

    def fake_find(title: str, **_: Any) -> list[CompetitorListing]:
        if "Stocked" in title:
            return [
                CompetitorListing(
                    product_id=850001,
                    title="Stocked Reprice Game Xbox Key",
                    price_usd=stock_comp_price,
                    sales_count=10,
                    seller_id=901,
                    seller_name="StockComp",
                )
            ]
        return [
            CompetitorListing(
                product_id=850002,
                title="OnDemand Reprice Game Xbox Key",
                price_usd=ondem_comp_price,
                sales_count=15,
                seller_id=902,
                seller_name="OnDemComp",
            )
        ]

    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(side_effect=fake_find)
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    bot = RecordingBot()

    # Cycle 1 at t0 -> records 2 CompetitorPriceHistory snapshots & checks floors
    async with db_setup() as session:
        res1 = await RepricerService().run_reprice_cycle(
            session, mock_analyzer, mock_digi, bot, now=now_utc
        )
    by_pid = {o.digiseller_product_id: o for o in res1.outcomes}
    assert by_pid[750001].is_stocked is True
    assert by_pid[750001].funding_rate == Decimal("1.0")
    assert by_pid[750001].decision.floor_price_usd == Decimal("30.00")
    assert by_pid[750001].decision.target_price_usd == Decimal("30.00")
    assert by_pid[750001].decision.stop_loss_hit is True
    assert by_pid[750002].is_stocked is False
    assert by_pid[750002].funding_rate == Decimal("0.8")
    assert by_pid[750002].decision.floor_price_usd == Decimal("20.53")
    assert by_pid[750002].decision.target_price_usd == Decimal("24.98")
    assert res1.history_recorded_count == 2
    assert res1.history_skipped_count == 0

    # Cycle 2 at t0 + 15m with UNCHANGED prices -> throttled (0 written, 2 skipped!)
    async with db_setup() as session:
        res2 = await RepricerService().run_reprice_cycle(
            session,
            mock_analyzer,
            mock_digi,
            bot,
            now=now_utc + timedelta(minutes=15),
        )
    assert res2.history_recorded_count == 0
    assert res2.history_skipped_count == 2

    # Cycle 3 at t0 + 30m with 1 CHANGED competitor price -> writes ONLY the changed one!
    ondem_comp_price = Decimal("24.50")
    async with db_setup() as session:
        res3 = await RepricerService().run_reprice_cycle(
            session,
            mock_analyzer,
            mock_digi,
            bot,
            now=now_utc + timedelta(minutes=30),
        )
    assert res3.history_recorded_count == 1
    assert res3.history_skipped_count == 1

    # Cycle 4 at t0 + 95m (>60m since t0+30m) with unchanged prices -> writes both!
    async with db_setup() as session:
        res4 = await RepricerService().run_reprice_cycle(
            session,
            mock_analyzer,
            mock_digi,
            bot,
            now=now_utc + timedelta(minutes=95),
        )
    assert res4.history_recorded_count == 2
    assert res4.history_skipped_count == 0

    async with db_setup() as session:
        hist_rows = (await session.scalars(select(CompetitorPriceHistory))).all()
        assert len(hist_rows) == 5


async def test_phase4_pin_exclude_commands_inline_callbacks_listings_and_audit_ring_buffer(
    db_setup, configured_settings
):
    import json as _json
    from sqlalchemy import select
    from src.modules.market_scanner.repricer import (
        AUDIT_REPRICER_OVERRIDES_KEY,
        parse_competitor_id_list,
        parse_plati_comp_cache,
        record_repricer_audit,
        save_plati_comp_cache,
    )
    from src.modules.telegram_bot.bot import ADMIN_COMMANDS

    assert len(ADMIN_COMMANDS) == 33
    cmd_names = {c.command for c in ADMIN_COMMANDS}
    assert "link" in cmd_names
    assert "fix_categories" in cmd_names
    assert "chat" in cmd_names
    assert "unpause" in cmd_names
    assert "unpause_all" in cmd_names
    assert "pin_comp" in cmd_names
    assert "exclude_comp" in cmd_names
    assert "reprice_off" in cmd_names
    assert "reprice_on" in cmd_names

    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NPINEXCL001",
        title="Pin Exclude Game",
        xbox_sale_price=20.00,
        digi_pid=6420751,
        current_price=29.00,
    )
    async with db_setup() as session:
        await save_plati_comp_cache(
            session,
            "9NPINEXCL001",
            {
                "id_cb": 111,
                "id_cs": [222],
                "competitor_pids": [501],
                "excluded_pids": [77701],
            },
        )
        await session.commit()

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    # 1. /pin_comp adds #77701 & #77702, removing #77701 from PLATI_COMP_CACHE.excluded_pids
    await dp.feed_update(bot, make_message_update("/pin_comp 6420751 77701 77702", update_id=1))  # type: ignore[arg-type]
    assert "#77701" in bot.sent_messages[-1]
    assert "#77702" in bot.sent_messages[-1]

    async with db_setup() as session:
        lst = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6420751)
        )
        assert lst is not None
        assert parse_competitor_id_list(lst.pinned_competitor_ids) == [77701, 77702]
        cache_after = parse_plati_comp_cache(
            (await session.get(SystemSetting, "PLATI_COMP_CACHE:9NPINEXCL001")).value  # type: ignore[union-attr]
        )
        assert cache_after is not None
        assert 77701 not in (cache_after.get("excluded_pids") or [])

    # 2. /exclude_comp moves #77702 from pinned -> excluded
    await dp.feed_update(bot, make_message_update("/exclude_comp 6420751 77702 77703", update_id=2))  # type: ignore[arg-type]
    assert "#77702" in bot.sent_messages[-1]
    async with db_setup() as session:
        lst = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6420751)
        )
        assert lst is not None
        assert parse_competitor_id_list(lst.pinned_competitor_ids) == [77701]
        assert parse_competitor_id_list(lst.excluded_competitor_ids) == [77702, 77703]

    # 3. /listings shows compact Pinned: N | Excl: M alongside floor
    await dp.feed_update(bot, make_message_update("/listings", update_id=3))  # type: ignore[arg-type]
    listings_msg = bot.sent_messages[-1]
    assert "Pinned: 1 | Excl: 2" in listings_msg
    assert "Floor: $21.58" in listings_msg

    # 4. Inline callbacks reprice_exclude: & reprice_pin:
    await dp.feed_update(bot, make_callback_update("reprice_exclude:6420751:88801", update_id=4))  # type: ignore[arg-type]
    assert "Excluded" in bot.sent_messages[-1] or "استبعاد" in bot.sent_messages[-1]
    await dp.feed_update(bot, make_callback_update("reprice_pin:6420751:88801", update_id=5))  # type: ignore[arg-type]
    assert "Pinned" in bot.sent_messages[-1] or "تثبيت" in bot.sent_messages[-1]

    async with db_setup() as session:
        lst = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6420751)
        )
        assert lst is not None
        assert parse_competitor_id_list(lst.pinned_competitor_ids) == [77701, 88801]
        assert parse_competitor_id_list(lst.excluded_competitor_ids) == [77702, 77703]

    # 5. Clear commands + /set_floor + /set_stock audit logging
    await dp.feed_update(bot, make_message_update("/pin_comp 6420751 clear", update_id=6))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("/exclude_comp 6420751 clear", update_id=7))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("/set_floor 6420751 22.00", update_id=8))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("/set_stock 6420751 3 19.00", update_id=9))  # type: ignore[arg-type]

    async with db_setup() as session:
        audit_row = await session.get(SystemSetting, AUDIT_REPRICER_OVERRIDES_KEY)
        assert audit_row is not None
        events = _json.loads(audit_row.value)
        event_types = [e["event_type"] for e in events]
        assert "pin_comp" in event_types
        assert "exclude_comp" in event_types
        assert "inline_exclude_comp" in event_types
        assert "inline_pin_comp" in event_types
        assert "set_floor" in event_types
        assert "set_stock" in event_types

        # Verify 100-entry ring buffer bound
        for idx in range(110):
            await record_repricer_audit(session, 6420751, "ring_test", {"seq": idx})
        audit_row_after = await session.get(SystemSetting, AUDIT_REPRICER_OVERRIDES_KEY)
        assert audit_row_after is not None
        capped = _json.loads(audit_row_after.value)
        assert len(capped) == 100
        assert capped[0]["detail"] == {"seq": 10}
        assert capped[-1]["detail"] == {"seq": 109}


async def test_phase4_verify_system_pilot_check_go_no_go_and_secret_redaction(
    tmp_path, configured_settings, monkeypatch
):
    from scripts import verify_system as vs
    from src.db.models import InventoryLot

    db_file = tmp_path / "pilot_check.db"
    db_url = f"sqlite+aiosqlite:///{db_file}"
    engine = create_async_engine(db_url, future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    maker = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)

    async with maker() as session:
        session.add_all(
            [
                MSAccount(
                    email="pilot@outlook.com",
                    encrypted_password=encrypt("Pw!1", configured_settings),
                    encrypted_totp_secret=encrypt('{"type":"manual"}', configured_settings),
                    proxy_url="direct://pilot@outlook.com",
                    balance_usd=250.0,
                    funding_rate=0.80,
                    status=MSAccountStatus.active.value,
                ),
                XboxGame(
                    product_id="9NPILOT00001",
                    title="Pilot Stocked Game",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=29.99,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NPILOT00002",
                    title="Pilot Unpinned Game",
                    us_list_price_usd=39.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
            ]
        )
        await session.flush()
        lot = InventoryLot(
            xbox_product_id="9NPILOT00001",
            digiseller_product_id=900001,
            supplier_channel="manual_stock",
            quantity_total=5,
            quantity_remaining=3,
            unit_cost_usd=25.00,
        )
        session.add(lot)
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=900001,
                    xbox_product_id="9NPILOT00001",
                    current_price_usd=34.00,
                    is_active=True,
                    fulfillment_mode="stocked",
                    cost_basis_usd=25.00,
                    inventory_lot_id=lot.id,
                    pinned_competitor_ids="[70001,70002]",
                    excluded_competitor_ids="[70099]",
                ),
                DigisellerListing(
                    digiseller_product_id=900002,
                    xbox_product_id="9NPILOT00002",
                    current_price_usd=26.00,
                    is_active=True,
                    fulfillment_mode="on_demand",
                    pinned_competitor_ids=None,
                ),
                SystemSetting(key="AUTO_SYNC_IGNORED:999001", value="true"),
                SystemSetting(key="AUTO_SYNC_IGNORED:999002", value="true"),
                SystemSetting(key="PANIC_STOP", value="false"),
                SystemSetting(key="SCHEMA_VERSION", value="2"),
            ]
        )
        await session.commit()
    await engine.dispose()

    def ok_health_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok", "dry_run": True})
        return httpx.Response(404)

    secret_llm_key = "gsk_super_secret_pilot_key_999"

    # 1. Fails NO-GO when DATABASE_URL is sqlite
    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_health_handler)) as http:
        no_go_sqlite = await vs.run_pilot_check(
            database_url=db_url,
            http_client=http,
            portal_base_url="https://portal.pilot.test",
            llm_api_key=secret_llm_key,
        )
    assert no_go_sqlite.go is False
    assert "NO-GO" in vs.format_pilot_check_report(no_go_sqlite)
    assert secret_llm_key not in vs.format_pilot_check_report(no_go_sqlite)

    # 2. Simulate PostgreSQL dialect pass -> GO verdict + full table & 0-pinned warning!
    monkeypatch.setattr(
        vs,
        "check_database_dialect",
        lambda **_kw: vs.CheckResult(
            name="Database dialect (Supabase PostgreSQL)",
            passed=True,
            detail="postgresql (***@aws-0.pooler.supabase.com:6543/postgres)",
        ),
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_health_handler)) as http:
        go_report = await vs.run_pilot_check(
            database_url=db_url,
            http_client=http,
            portal_base_url="https://portal.pilot.test",
            llm_api_key=secret_llm_key,
        )
    assert go_report.go is True
    assert go_report.schema_version == "2"
    assert go_report.ms_active_count == 1
    assert go_report.ms_total_balance_usd == Decimal("250.00")
    assert go_report.ignored_partners_count == 2
    assert go_report.llm_configured is True

    formatted = vs.format_pilot_check_report(go_report)
    assert "GO — READY FOR PILOT CUTOVER" in formatted
    assert "#900001" in formatted and "stocked(3)" in formatted
    assert "#900002" in formatted and "on_demand" in formatted
    assert "has 0 pinned competitors" in formatted
    assert "2 ignored partner listing(s)" in formatted
    assert "PRESENT [redacted]" in formatted
    assert secret_llm_key not in formatted

    # 3. Fails NO-GO when PANIC_STOP='true' or SCHEMA_VERSION != '2' or /health != 200
    engine2 = create_async_engine(db_url, future=True)
    maker2 = async_sessionmaker(bind=engine2, class_=AsyncSession, expire_on_commit=False)
    async with maker2() as session:
        (await session.get(SystemSetting, "PANIC_STOP")).value = "true"  # type: ignore[union-attr]
        (await session.get(SystemSetting, "SCHEMA_VERSION")).value = "1"  # type: ignore[union-attr]
        await session.commit()
    await engine2.dispose()

    def bad_health_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="down")

    async with httpx.AsyncClient(transport=httpx.MockTransport(bad_health_handler)) as http:
        no_go_flags = await vs.run_pilot_check(
            database_url=db_url,
            http_client=http,
            portal_base_url="https://portal.pilot.test",
            llm_api_key="",
        )
    assert no_go_flags.go is False
    failed_names = {c.name for c in no_go_flags.checks if not c.passed}
    assert "1. Database PostgreSQL & Schema v2" in failed_names
    assert "4. Safety Flags & Portal /health" in failed_names

    # 4. CLI main(["--pilot-check"]) returns exit code 1 when NO-GO
    monkeypatch.setattr(vs, "run_pilot_check", AsyncMock(return_value=no_go_flags))
    assert await asyncio.to_thread(vs.main, ["--pilot-check"]) == 1
    monkeypatch.setattr(vs, "run_pilot_check", AsyncMock(return_value=go_report))
    assert await asyncio.to_thread(vs.main, ["--pilot-check"]) == 0


async def test_scheduled_repricer_live_edited_dashboard_no_spam(
    db_setup, configured_settings, monkeypatch
):
    """
    Scheduled Auto-Repricer persists SystemSetting('REPRICER_LIVE_MSG_ID') on first send,
    edits that single dashboard message in-place on subsequent changes (zero push spam),
    ignores 'message is not modified', and recovers with a fresh send if the message
    was deleted ('message to edit not found').
    """
    from types import SimpleNamespace
    from src.modules.market_scanner.repricer import (
        REPRICER_LIVE_MSG_ID_KEY,
        RepricerService,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="live_dash@outlook.com",
                encrypted_password="enc",
                encrypted_totp_secret="totp",
                proxy_url="http://127.0.0.1:8881",
                balance_usd=200.0,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
        session.add(
            XboxGame(
                product_id="9NLIVEDASH01",
                title="Live Dash Game",
                edition="Standard",
                us_list_price_usd=20.00,
                us_sale_price_usd=20.00,
                is_on_sale=False,
            )
        )
        session.add(
            DigisellerListing(
                digiseller_product_id=771001,
                xbox_product_id="9NLIVEDASH01",
                current_price_usd=29.00,
                is_active=True,
                fulfillment_mode="on_demand",
            )
        )
        await session.commit()

    class _FakeAnalyzer:
        def __init__(self, prices: list[float]) -> None:
            self._prices = iter(prices)
            self.last_list2_failed = False

        async def find_key_competitors(self, title: str, *, edition: str | None = None):
            p = next(self._prices)
            return [
                CompetitorListing(
                    product_id=5001,
                    title=f"{title} Key",
                    price_usd=Decimal(str(p)),
                    sales_count=50,
                    seller_name="CompA",
                    seller_id=999111,
                )
            ]

    class _LiveDashBot:
        def __init__(self) -> None:
            self.sent: list[dict[str, Any]] = []
            self.edited: list[dict[str, Any]] = []
            self._next_mid = 900
            self.edit_exc: Exception | None = None

        async def send_message(self, chat_id: int, text: str, **kwargs):
            self._next_mid += 1
            self.sent.append({"chat_id": chat_id, "text": text, **kwargs})
            return SimpleNamespace(message_id=self._next_mid)

        async def edit_message_text(
            self,
            *,
            chat_id: int,
            message_id: int,
            text: str,
            disable_web_page_preview: bool = False,
            **kwargs,
        ):
            if self.edit_exc is not None:
                raise self.edit_exc
            self.edited.append(
                {
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "text": text,
                    "disable_web_page_preview": disable_web_page_preview,
                    **kwargs,
                }
            )
            return SimpleNamespace(message_id=message_id)

    bot = _LiveDashBot()
    digi = MagicMock()
    digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    analyzer = _FakeAnalyzer([26.00, 25.50, 25.00, 24.50])
    repricer = RepricerService()

    # Run 1: sends initial dashboard message -> saves REPRICER_LIVE_MSG_ID = 901
    async with db_setup() as session:
        res1 = await repricer.run_reprice_cycle(
            session, analyzer, digi, bot=bot, now=datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        )
        await session.commit()
    assert res1.updated_count == 1
    assert len(bot.sent) == 1
    assert len(bot.edited) == 0
    async with db_setup() as session:
        row = await session.get(SystemSetting, REPRICER_LIVE_MSG_ID_KEY)
        assert row is not None and row.value == "901"

    # Run 2: edits message 901 IN-PLACE (zero new push notifications!)
    async with db_setup() as session:
        res2 = await repricer.run_reprice_cycle(
            session, analyzer, digi, bot=bot, now=datetime(2026, 12, 7, 10, 5, tzinfo=timezone.utc)
        )
        await session.commit()
    assert res2.dashboard_edited is True
    assert len(bot.sent) == 1
    assert len(bot.edited) == 1
    assert bot.edited[0]["message_id"] == 901
    assert bot.edited[0]["disable_web_page_preview"] is True

    # Run 3: "message is not modified" -> silently ignored, NO fresh push!
    bot.edit_exc = RuntimeError("Telegram Bad Request: message is not modified")
    async with db_setup() as session:
        res3 = await repricer.run_reprice_cycle(
            session, analyzer, digi, bot=bot, now=datetime(2026, 12, 7, 10, 10, tzinfo=timezone.utc)
        )
        await session.commit()
    assert res3.dashboard_edited is True
    assert len(bot.sent) == 1

    # Run 4: "message to edit not found" -> sends fresh 902 and updates REPRICER_LIVE_MSG_ID
    bot.edit_exc = RuntimeError("Telegram Bad Request: message to edit not found")
    async with db_setup() as session:
        res4 = await repricer.run_reprice_cycle(
            session, analyzer, digi, bot=bot, now=datetime(2026, 12, 7, 10, 15, tzinfo=timezone.utc)
        )
        await session.commit()
    assert res4.dashboard_edited is False
    assert len(bot.sent) == 2
    async with db_setup() as session:
        row4 = await session.get(SystemSetting, REPRICER_LIVE_MSG_ID_KEY)
        assert row4 is not None and row4.value == "902"


async def test_reprice_off_and_on_preserve_sales_fulfillment_and_listings_badge(
    db_setup, configured_settings, monkeypatch
):
    """
    /reprice_off <pid> pauses ONLY the repricer for that listing (showing [REPRICER PAUSED]
    in /listings and logging AUDIT_REPRICER_OVERRIDES), while DigisellerListing.is_active stays
    True so BotScheduler sales poller STILL dispatches Telegram Order Fulfillment Cards!
    /reprice_on <pid> re-enables automated repricing.
    """
    import json as _json
    from sqlalchemy import select
    from src.db.models import Order
    from src.modules.market_scanner.repricer import (
        AUDIT_REPRICER_OVERRIDES_KEY,
        RepricerService,
        reprice_paused_key,
    )
    from src.modules.telegram_bot.scheduler import BotScheduler

    monkeypatch.setattr(settings, "DRY_RUN", False)
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="gta_fulfill@outlook.com",
                encrypted_password=encrypt("Pass123!", configured_settings),
                encrypted_totp_secret=encrypt("JBSWY3DPEHPK3PXP", configured_settings),
                proxy_url="http://127.0.0.1:8882",
                balance_usd=300.0,
                funding_rate=0.70,
                status=MSAccountStatus.active.value,
            )
        )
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
            DigisellerListing(
                digiseller_product_id=6420751,
                xbox_product_id="MANUAL642075",
                current_price_usd=109.99,
                is_active=True,
                fulfillment_mode="on_demand",
            )
        )
        await session.commit()

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    # 1. /reprice_off 6420751
    await dp.feed_update(bot, make_message_update("/reprice_off 6420751", update_id=501))  # type: ignore[arg-type]
    assert "6420751" in bot.sent_messages[-1]
    assert "paused" in bot.sent_messages[-1].lower() or "متوقف" in bot.sent_messages[-1]

    async with db_setup() as session:
        flag = await session.get(SystemSetting, reprice_paused_key(6420751))
        assert flag is not None and flag.value == "true"
        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6420751)
        )
        assert listing is not None and listing.is_active is True
        audit_row = await session.get(SystemSetting, AUDIT_REPRICER_OVERRIDES_KEY)
        assert audit_row is not None
        entries = _json.loads(audit_row.value or "[]")
        assert any(
            e.get("event_type") == "reprice_off"
            and e.get("listing_pid") == 6420751
            and e.get("detail", {}).get("paused") is True
            for e in entries
        )

    # 2. /listings shows [REPRICER PAUSED]
    await dp.feed_update(bot, make_message_update("/listings", update_id=502))  # type: ignore[arg-type]
    assert "[REPRICER PAUSED]" in bot.sent_messages[-1]

    # 3. RepricerService skips #6420751 completely (skipped_paused_count == 1, update_prices_bulk NOT called)
    from types import SimpleNamespace

    digi = MagicMock()
    digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    digi.list_seller_sales = AsyncMock(
        return_value={
            "rows": [
                {
                    "invoice_id": 900777,
                    "product_id": 6420751,
                    "unique_code": "UC-GTA6-777",
                    "amount_usd": 109.99,
                    "buyer_email": "buyer@example.com",
                }
            ]
        }
    )
    digi.reply_to_chat = AsyncMock(return_value={"retval": 0})

    analyzer = SimpleNamespace(
        last_list2_failed=False,
        find_key_competitors=AsyncMock(
            return_value=[
                CompetitorListing(
                    product_id=5555,
                    title="GTA VI Key",
                    price_usd=Decimal("95.00"),
                    sales_count=20,
                    seller_name="SniperX",
                    seller_id=8888,
                )
            ]
        ),
    )

    async with db_setup() as session:
        rep_res = await RepricerService().run_reprice_cycle(session, analyzer, digi, bot=None)
        await session.commit()
    assert rep_res.skipped_paused_count == 1
    assert rep_res.checked_count == 0
    digi.update_prices_bulk.assert_not_awaited()

    # 4. Sales poller STILL dispatches Telegram Order Fulfillment Card for #6420751!
    scheduler = BotScheduler(
        bot=bot,
        session_factory=db_setup,
        digiseller_client=digi,
        admin_id=ADMIN_ID,
    )
    poll_stats = await scheduler.run_chat_redirect_worker()
    assert poll_stats["dispatched"] == 1
    digi.reply_to_chat.assert_not_awaited()  # no suspicious .vercel.app chat spam!
    assert (
        "900777" in bot.sent_messages[-1]
        or "MANUAL642075" in bot.sent_messages[-1]
        or "GTA VI" in bot.sent_messages[-1]
        or "Grand Theft Auto VI" in bot.sent_messages[-1]
    )
    async with db_setup() as session:
        created_order = await session.scalar(
            select(Order).where(Order.unique_code == "UC-GTA6-777")
        )
        assert created_order is not None
        assert created_order.digiseller_product_id == 6420751

    # 5. /reprice_on 6420751 re-enables repricing
    await dp.feed_update(bot, make_message_update("/reprice_on 6420751", update_id=503))  # type: ignore[arg-type]
    async with db_setup() as session:
        flag2 = await session.get(SystemSetting, reprice_paused_key(6420751))
        assert flag2 is None or flag2.value == "false"


async def test_zero_sales_launch_boost_undercut_and_tightening_at_two_sales(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify 0-sales launch boost in compute_reprice_decision & RepricerService.run_reprice_cycle:
      - own_sales < 2 -> undercut by clamp(1.5% of comp_price, $0.15, $0.40), clamped >= hard_floor.
      - own_sales >= 2 -> reverts to standard tight -$0.02 undercut.
    """
    from sqlalchemy import select
    from src.modules.market_scanner.repricer import compute_tiered_floor_price, save_plati_comp_cache

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "REPRICER_LAUNCH_UNDERCUT_MIN_USD", 0.15)
    monkeypatch.setattr(settings, "REPRICER_LAUNCH_UNDERCUT_MAX_USD", 0.40)

    # 1. Pure decision tests across low / mid / high prices + floor clamping
    d_low = compute_reprice_decision(
        current_price_usd=Decimal("9.50"),
        xbox_us_price_usd=Decimal("5.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("8.00"),
        min_profit_usd=Decimal("1.00"),
        total_fee_pct=Decimal("0.05"),
        own_sales_count=0,  # 1.5% of $8.00 = $0.12 -> clamped to min $0.15 => $7.85
    )
    assert d_low.target_price_usd == Decimal("7.85")
    assert d_low.action == "undercut"

    d_mid = compute_reprice_decision(
        current_price_usd=Decimal("28.00"),
        xbox_us_price_usd=Decimal("16.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("25.00"),
        min_profit_usd=Decimal("1.50"),
        total_fee_pct=Decimal("0.05"),
        own_sales_count=1,  # 1.5% of $25.00 = $0.375 -> $0.38 => $24.62
    )
    assert d_mid.target_price_usd == Decimal("24.62")

    d_high = compute_reprice_decision(
        current_price_usd=Decimal("64.00"),
        xbox_us_price_usd=Decimal("45.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("60.00"),
        min_profit_usd=Decimal("3.00"),
        total_fee_pct=Decimal("0.05"),
        own_sales_count=0,  # 1.5% of $60.00 = $0.90 -> clamped to max $0.40 => $59.60
    )
    assert d_high.target_price_usd == Decimal("59.60")

    # Clamped >= hard_floor when launch undercut would cross floor while comp is above floor
    d_floor = compute_reprice_decision(
        current_price_usd=Decimal("12.00"),
        xbox_us_price_usd=Decimal("8.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("10.05"),
        min_profit_usd=Decimal("1.00"),
        total_fee_pct=Decimal("0.05"),
        custom_floor_price_usd=Decimal("10.00"),
        own_sales_count=0,  # raw candidate = $9.90 < $10.00 floor -> clamped smoothly to $10.00
    )
    assert d_floor.target_price_usd == Decimal("10.00")
    assert d_floor.stop_loss_hit is False

    # Reverts to -$0.02 once sales_count >= 2
    d_mature = compute_reprice_decision(
        current_price_usd=Decimal("28.00"),
        xbox_us_price_usd=Decimal("16.00"),
        funding_rate=Decimal("0.85"),
        lowest_active_competitor_usd=Decimal("25.00"),
        min_profit_usd=Decimal("1.50"),
        total_fee_pct=Decimal("0.05"),
        own_sales_count=2,
    )
    assert d_mature.target_price_usd == Decimal("24.98")

    # Tiered floor sanity check: <$20 -> breakeven + $1.00; $20-$50 -> +$1.50; >=$50 -> +$3.00
    f_imp = compute_tiered_floor_price(Decimal("10.00"), Decimal("0.85"), Decimal("0.05"), tier_reference_price_usd=Decimal("12.00"))
    f_mid = compute_tiered_floor_price(Decimal("25.00"), Decimal("0.85"), Decimal("0.05"), tier_reference_price_usd=Decimal("28.00"))
    f_aaa = compute_tiered_floor_price(Decimal("55.00"), Decimal("0.85"), Decimal("0.05"), tier_reference_price_usd=Decimal("60.00"))
    assert f_imp == Decimal("10.00")  # breakeven $8.95 -> min profit $1.00 => $10.00 (>= $9.95)
    assert f_mid >= Decimal("23.95")
    assert f_aaa >= Decimal("52.37")

    # 2. Full RepricerService integration cycle inspecting own listing sales from list2
    await _seed_listing(
        db_setup,
        configured_settings,
        xbox_pid="9NLAUNCH0001",
        title="Launch Boost Game",
        xbox_sale_price=15.00,
        digi_pid=6519001,
        current_price=26.00,
    )
    async with db_setup() as session:
        listing_row = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6519001)
        )
        assert listing_row is not None
        listing_row.pinned_competitor_ids = "[881001]"
        await save_plati_comp_cache(
            session,
            "9NLAUNCH0001",
            {"id_cb": 55, "id_cs": [], "competitor_pids": [881001]},
        )
        await session.commit()

    own_sales_state = {"val": 0}

    def l2_handler(request: httpx.Request) -> httpx.Response:
        if "/api/products/list2" in str(request.url):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 881001,
                        "id_seller": 777,
                        "name": "Launch Boost Game Xbox Key",
                        "info": "25-digit Xbox key",
                        "price_usd": 24.00,
                        "in_stock": 1,
                        "cnt_sell": 50,
                    },
                    {
                        "id": 6519001,
                        "id_seller": 1460977,
                        "name": "Own Listing",
                        "price_usd": 26.00,
                        "in_stock": 1,
                        "cnt_sell": own_sales_state["val"],
                    },
                ],
            )
        if "/asp/block_goods_category_2.asp" in str(request.url):
            return httpx.Response(200, text="")
        return httpx.Response(200, json=[])

    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value={"retval": 0})
    bot = RecordingBot()

    async with httpx.AsyncClient(transport=httpx.MockTransport(l2_handler)) as http:
        analyzer = PlatiAnalyzer(http, min_delay_s=0.0)
        async with db_setup() as session:
            res_0 = await RepricerService().run_reprice_cycle(session, analyzer, mock_digi, bot)
            await session.commit()
        assert res_0.outcomes[0].decision.target_price_usd == Decimal("23.64")  # 24.00 - 0.36 (1.5%)

        own_sales_state["val"] = 2
        async with db_setup() as session:
            res_2 = await RepricerService().run_reprice_cycle(session, analyzer, mock_digi, bot)
            await session.commit()
        assert res_2.outcomes[0].decision.target_price_usd == Decimal("23.98")  # 24.00 - 0.02

