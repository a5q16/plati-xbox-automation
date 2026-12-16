"""
tests/test_telegram_deals_scheduler.py
======================================
Unit tests for Module C Part 2:
  - Deal card formatting & inline keyboard delivery (`deal_cards.py`)
  - Approval callback (`approve:{opp_id}`): PANIC_STOP guard, RU/EN copy + Pillow cover,
    DigisellerClient publishing calls, DigisellerListing creation, MarketOpportunity='published',
    plus DRY_RUN=True full preview summary
  - Custom price edit (`edit_price:{opp_id}`): FSM recalculation via `pricing.py`,
    clear warning when net profit < MIN_NET_PROFIT_USD ($3.50), confirmation publish
  - Ignore 7d (`ignore7d:{opp_id}`) and Reject (`reject:{opp_id}`) DB transitions
  - `/scan` command in `handlers.py` triggering ScannerService & sending Deal Cards
  - `BotScheduler` APScheduler lifecycle hooks in `bot.py`
  - Job 1 (30m): Market Scan & Expiry Guard pausing expiring listings + sending urgent alerts
  - Job 2 (1h): 24h quota reset + Low-Balance Guard pausing uncovered active listings + alert
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram import Dispatcher
from aiogram.methods import AnswerCallbackQuery, SendMessage, SendPhoto
from aiogram.types import CallbackQuery, Chat, InlineKeyboardMarkup, Message, Update, User
from cryptography.fernet import Fernet
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.config import settings
from src.core.schemas import ListingPauseAlert
from src.db.models import (
    Base,
    DigisellerListing,
    MSAccount,
    MSAccountStatus,
    MarketOpportunity,
    OpportunityStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.scanner_service import ScanResult, ScannerService
from src.modules.telegram_bot.bot import create_bot_and_dispatcher
from src.modules.telegram_bot.deal_cards import format_deal_card, send_deal_card
from src.modules.telegram_bot.scheduler import BotScheduler

ADMIN_ID = 987654321
NON_ADMIN_ID = 111222333
TEST_BOT_TOKEN = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"


class RecordingBot:
    """Test Bot double capturing ``send_message``, ``send_photo``, ``SendMessage``, and ``SendPhoto``."""

    def __init__(self, bot_id: int = 123456) -> None:
        self.id = bot_id
        self.sent_messages: list[str] = []
        self.sent_payloads: list[tuple[int, str, InlineKeyboardMarkup | None]] = []
        self.sent_photos: list[dict[str, Any]] = []
        self.answered_callbacks: list[str | None] = []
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

    async def send_photo(
        self,
        chat_id: int,
        photo: Any,
        caption: str | None = None,
        **_: Any,
    ) -> MagicMock:
        self.sent_photos.append({"chat_id": chat_id, "photo": photo, "caption": caption})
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
        elif isinstance(method, SendPhoto):
            self.sent_photos.append(
                {
                    "chat_id": int(method.chat_id),
                    "photo": method.photo,
                    "caption": method.caption,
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


def make_callback_update(
    data: str,
    *,
    user_id: int = ADMIN_ID,
    update_id: int = 2,
    message_id: int = 20,
    with_message: bool = True,
) -> Update:
    msg = (
        Message(
            message_id=message_id,
            date=1700000000,
            chat=Chat(id=user_id, type="private"),
            from_user=User(id=123456, is_bot=True, first_name="Bot"),
            text="Deal card",
        )
        if with_message
        else None
    )
    return Update(
        update_id=update_id,
        callback_query=CallbackQuery(
            id=f"cb_{update_id}",
            from_user=User(id=user_id, is_bot=False, first_name="Admin"),
            chat_instance="ci_1",
            data=data,
            message=msg,
        ),
    )


@pytest.fixture
async def db_setup(tmp_path):
    """Isolated async SQLite DB + transactional session factory."""
    db_path = tmp_path / "telegram_deals_scheduler.db"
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
def configured_settings(monkeypatch):
    key_bytes = Fernet.generate_key()
    monkeypatch.setattr(settings, "ENCRYPTION_KEY", key_bytes.decode("ascii"))
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_ID", ADMIN_ID)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", TEST_BOT_TOKEN)
    monkeypatch.setattr(settings, "DRY_RUN", True)
    monkeypatch.setattr(settings, "MIN_NET_PROFIT_USD", 3.50)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "SALE_EXPIRY_SHUTOFF_HOURS", 3)
    monkeypatch.setattr(settings, "MAX_ACCOUNT_BALANCE_USD", 850.0)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_24H", 3)
    monkeypatch.setattr(settings, "MAX_GIFTS_PER_ACCOUNT_14D", 8)
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    monkeypatch.setattr(settings, "LLM_API_KEY", "")
    return key_bytes


def build_mock_digiseller(product_id: int = 888001) -> MagicMock:
    client = MagicMock(spec=DigisellerClient)
    client.create_uniquefixed_product = AsyncMock(return_value=product_id)
    client.configure_delivery_form = AsyncMock(return_value=None)
    client.set_code_count = AsyncMock(return_value=None)
    client.upload_preview_image = AsyncMock(return_value=None)
    client.set_product_active = AsyncMock(return_value=None)
    return client


async def seed_game_and_opportunity(
    session_factory,
    *,
    product_id: str = "9NBLGGH537BL",
    title: str = "Elden Ring",
    edition: str | None = "Deluxe",
    list_price: float = 79.99,
    sale_price: float | None = 20.00,
    is_on_sale: bool = True,
    sale_end_at: datetime | None = None,
    competitor_price: float = 28.00,
    competitor_product_id: str | None = "5957900",
    competitor_sales: int = 42,
    suggested_sell: float = 27.90,
    expected_profit: float = 9.51,
    funding_rate: float = 0.85,
) -> int:
    async with session_factory() as session:
        game = XboxGame(
            product_id=product_id,
            title=title,
            edition=edition,
            us_list_price_usd=list_price,
            us_sale_price_usd=sale_price,
            is_on_sale=is_on_sale,
            sale_end_at=sale_end_at,
            cover_image_url=None,  # offline Pillow dark fallback
        )
        session.add(game)
        await session.flush()

        opp = MarketOpportunity(
            xbox_product_id=product_id,
            lowest_plati_key_price_usd=competitor_price,
            competitor_product_id=competitor_product_id,
            competitor_sales_count=competitor_sales,
            suggested_sell_price_usd=suggested_sell,
            expected_net_profit_usd=expected_profit,
            effective_funding_rate=funding_rate,
            status=OpportunityStatus.pending_approval.value,
        )
        session.add(opp)
        await session.flush()
        return opp.id


# ------------------------------------------------------------------ #
#  1. Deal Card Formatting & Sending                                   #
# ------------------------------------------------------------------ #


async def test_format_and_send_deal_card_contents_and_buttons(
    db_setup, configured_settings
):
    now = datetime(2026, 11, 29, 20, 0, 0, tzinfo=timezone.utc)
    sale_end = now + timedelta(days=1, hours=4, minutes=30)
    opp_id = await seed_game_and_opportunity(db_setup, sale_end_at=sale_end)

    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        game = await session.get(XboxGame, "9NBLGGH537BL")
        assert opp is not None and game is not None

    text = format_deal_card(opp, game, now=now)
    assert "Elden Ring" in text
    assert "Deluxe" in text
    assert "9NBLGGH537BL" in text
    assert "$20.00" in text
    assert "2026-11-30 00:30 UTC" not in text  # +1d 4h 30m -> 2026-12-01 00:30 UTC
    assert "2026-12-01 00:30 UTC" in text
    assert "1d 4h 30m left" in text
    assert "0.85" in text
    assert "$17.00" in text  # 20.00 * 0.85
    assert "$28.00" in text
    assert "42" in text
    assert "$27.90" in text
    assert "$9.51" in text
    assert "5% WMT/Digiseller fees" in text
    assert "https://www.xbox.com/en-US/games/store/-/9NBLGGH537BL" in text
    assert "https://plati.market/itm/5957900" in text
    assert "https://plati.market/search/Elden%20Ring" in text

    bot = RecordingBot()
    await send_deal_card(bot, opp, game, now=now)
    assert len(bot.sent_payloads) == 1
    chat_id, sent_text, markup = bot.sent_payloads[0]
    assert chat_id == ADMIN_ID
    assert sent_text == text
    assert markup is not None

    flat_buttons = [btn for row in markup.inline_keyboard for btn in row]
    assert [(b.text, b.callback_data) for b in flat_buttons] == [
        ("👁️ معاينة وتعديل قبل النشر", f"preview:{opp_id}"),
        ("✏️ تعديل السعر", f"edit_price:{opp_id}"),
        ("⏳ تجاهل 7 أيام", f"ignore7d:{opp_id}"),
        ("❌ رفض", f"reject:{opp_id}"),
    ]

    # When competitor_product_id is None, omit Lowest Plati Competitor link cleanly
    opp_no_comp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NNOCOMP0001",
        title="No Comp Game",
        competitor_product_id=None,
    )
    async with db_setup() as session:
        opp_nc = await session.get(MarketOpportunity, opp_no_comp_id)
        game_nc = await session.get(XboxGame, "9NNOCOMP0001")
        assert opp_nc is not None and game_nc is not None

    nc_text = format_deal_card(opp_nc, game_nc, now=now)
    assert "https://www.xbox.com/en-US/games/store/-/9NNOCOMP0001" in nc_text
    assert "https://plati.market/itm/" not in nc_text
    assert "https://plati.market/search/No%20Comp%20Game" in nc_text


# ------------------------------------------------------------------ #
#  2. 2-Step Draft Preview -> Edit -> Confirm Publish Flow             #
# ------------------------------------------------------------------ #


async def test_preview_then_confirm_publishes_listing_and_updates_db(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(db_setup)
    mock_digi = build_mock_digiseller(product_id=777123)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    # Step 1: Tapping preview:{opp_id} must NOT publish blindly on the first tap
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_callback_update(f"preview:{opp_id}", update_id=1),
    )
    mock_digi.create_uniquefixed_product.assert_not_awaited()
    assert len(bot.sent_photos) == 1
    assert "Draft Preview" in bot.sent_messages[-1]
    _, preview_text, preview_markup = bot.sent_payloads[-1]
    assert "EN Title:" in preview_text
    assert "RU Title:" in preview_text
    assert preview_markup is not None
    preview_buttons = [btn for row in preview_markup.inline_keyboard for btn in row]
    assert [(b.text, b.callback_data) for b in preview_buttons] == [
        ("🚀 تأكيد النشر الآن", f"confirm_pub:{opp_id}"),
        ("💰 تعديل السعر", f"draft_edit_price:{opp_id}"),
        ("📝 تعديل العنوان", f"draft_edit_title:{opp_id}"),
        ("📄 تعديل الوصف", f"draft_edit_desc:{opp_id}"),
        ("❌ إلغاء", f"draft_cancel:{opp_id}"),
    ]

    async with db_setup() as session:
        opp_mid = await session.get(MarketOpportunity, opp_id)
        assert opp_mid is not None
        assert opp_mid.status == OpportunityStatus.pending_approval.value

    # Step 2: Confirm publish now -> creates Digiseller product and replies with direct Plati URL
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_callback_update(f"confirm_pub:{opp_id}", update_id=2),
    )

    mock_digi.create_uniquefixed_product.assert_awaited_once()
    create_kwargs = mock_digi.create_uniquefixed_product.await_args.kwargs
    create_args = mock_digi.create_uniquefixed_product.await_args.args
    assert Decimal(str(create_kwargs.get("price_usd", create_args[1] if len(create_args) > 1 else 0))) == Decimal("27.90")
    assert "Elden Ring" in create_kwargs["name"]
    assert "Elden Ring" in create_kwargs["name_ru"]
    assert "25-digit" in create_kwargs["description"].lower()
    assert "25-значн" in create_kwargs["description_ru"].lower()

    mock_digi.configure_delivery_form.assert_awaited_once()
    assert mock_digi.configure_delivery_form.await_args.args[0] == 777123
    mock_digi.set_code_count.assert_awaited_once_with(777123, -1)
    mock_digi.upload_preview_image.assert_awaited_once()
    upload_kwargs = mock_digi.upload_preview_image.await_args.kwargs
    assert upload_kwargs["image_bytes"].startswith(b"\x89PNG")

    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        assert opp is not None
        assert opp.status == OpportunityStatus.published.value

        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.xbox_product_id == "9NBLGGH537BL")
        )
        assert listing is not None
        assert listing.digiseller_product_id == 777123
        assert listing.current_price_usd == pytest.approx(27.90)
        assert listing.is_active is True

    final_msg = bot.sent_messages[-1]
    assert "777123" in final_msg and "published" in final_msg
    assert "https://plati.market/itm/777123" in final_msg


async def test_legacy_approve_callback_routes_through_preview_without_blind_publish(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(db_setup, product_id="9NLEGACY0001", title="Legacy Deal")
    mock_digi = build_mock_digiseller(product_id=777999)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"approve:{opp_id}", update_id=1))  # type: ignore[arg-type]
    mock_digi.create_uniquefixed_product.assert_not_awaited()
    assert "Draft Preview" in bot.sent_messages[-1]

    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp_id}", update_id=2))  # type: ignore[arg-type]
    mock_digi.create_uniquefixed_product.assert_awaited_once()
    assert "https://plati.market/itm/777999" in bot.sent_messages[-1]


async def test_draft_preview_edit_title_desc_price_and_cancel(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NDRAFTEDIT1",
        title="Cyberpunk 2077",
        sale_price=20.00,
        funding_rate=0.85,
    )
    mock_digi = build_mock_digiseller(product_id=654321)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    # 1. Open draft preview
    await dp.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=1))  # type: ignore[arg-type]
    assert "Draft Preview" in bot.sent_messages[-1]

    # 2. Edit title
    await dp.feed_update(bot, make_callback_update(f"draft_edit_title:{opp_id}", update_id=2))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("Cyberpunk 2077 US Gift Key", update_id=3))  # type: ignore[arg-type]
    assert "EN Title: Cyberpunk 2077 US Gift Key" in bot.sent_messages[-1]
    assert "RU Title: Cyberpunk 2077 US Gift Key" in bot.sent_messages[-1]

    # 3. Edit description with EN / RU sections
    await dp.feed_update(bot, make_callback_update(f"draft_edit_desc:{opp_id}", update_id=4))  # type: ignore[arg-type]
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update(
            "EN: Instant US Xbox key delivery.\nRU: Моментальная доставка ключа Xbox US.",
            update_id=5,
        ),
    )
    assert "Instant US Xbox key delivery." in bot.sent_messages[-1]
    assert "Моментальная доставка ключа Xbox US." in bot.sent_messages[-1]

    # 4. Edit price to low margin $20.50 -> warning shown on Draft Preview
    await dp.feed_update(bot, make_callback_update(f"draft_edit_price:{opp_id}", update_id=6))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("20.50", update_id=7))  # type: ignore[arg-type]
    low_preview = bot.sent_messages[-1]
    assert "$20.50" in low_preview
    assert "$2.48" in low_preview
    assert "WARNING" in low_preview

    # 5. Update price to healthy $31.00 -> warning gone, custom title/desc preserved
    await dp.feed_update(bot, make_callback_update(f"draft_edit_price:{opp_id}", update_id=8))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("31.00", update_id=9))  # type: ignore[arg-type]
    healthy_preview = bot.sent_messages[-1]
    assert "$31.00" in healthy_preview
    assert "WARNING" not in healthy_preview
    assert "Cyberpunk 2077 US Gift Key" in healthy_preview

    # 6. Confirm publish -> passes edited title, EN/RU desc, and $31.00 to DigisellerClient
    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp_id}", update_id=10))  # type: ignore[arg-type]
    mock_digi.create_uniquefixed_product.assert_awaited_once()
    kwargs = mock_digi.create_uniquefixed_product.await_args.kwargs
    assert kwargs["name"] == "Cyberpunk 2077 US Gift Key"
    assert kwargs["name_ru"] == "Cyberpunk 2077 US Gift Key"
    assert kwargs["description"] == "Instant US Xbox key delivery."
    assert kwargs["description_ru"] == "Моментальная доставка ключа Xbox US."
    assert Decimal(str(kwargs["price_usd"])) == Decimal("31.00")
    assert "https://plati.market/itm/654321" in bot.sent_messages[-1]

    # 7. Separate opportunity: draft_cancel leaves status untouched
    opp_cancel_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NCANCEL0001",
        title="Cancel Draft Game",
    )
    await dp.feed_update(bot, make_callback_update(f"preview:{opp_cancel_id}", update_id=11))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_callback_update(f"draft_cancel:{opp_cancel_id}", update_id=12))  # type: ignore[arg-type]
    assert "Draft cancelled" in bot.sent_messages[-1]
    assert mock_digi.create_uniquefixed_product.await_count == 1  # unchanged

    async with db_setup() as session:
        opp_c = await session.get(MarketOpportunity, opp_cancel_id)
        assert opp_c is not None
        assert opp_c.status == OpportunityStatus.pending_approval.value


async def test_approve_callback_dry_run_shows_full_preview_summary(
    db_setup, configured_settings
):
    # DRY_RUN=True from configured_settings
    opp1_id = await seed_game_and_opportunity(db_setup, product_id="9NBLGGH53701", title="Halo Infinite")
    opp2_id = await seed_game_and_opportunity(db_setup, product_id="9NBLGGH53702", title="Forza Horizon 5")
    mock_digi = build_mock_digiseller(product_id=0)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"preview:{opp1_id}", update_id=1))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp1_id}", update_id=2))  # type: ignore[arg-type]
    dry_summary_msg = bot.sent_messages[-1]

    await dp.feed_update(bot, make_callback_update(f"preview:{opp2_id}", update_id=3))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp2_id}", update_id=4))  # type: ignore[arg-type]

    assert "DRY_RUN PREVIEW" in dry_summary_msg
    assert "EN Title:" in dry_summary_msg
    assert "RU Title:" in dry_summary_msg
    assert "EN Description Preview:" in dry_summary_msg
    assert "RU Description Preview:" in dry_summary_msg
    assert "bytes PNG" in dry_summary_msg
    assert "https://plati.market/itm/" in dry_summary_msg

    # Verify both dry-run listings persisted without digiseller_product_id=0 UNIQUE collision
    async with db_setup() as session:
        listings = (
            await session.scalars(select(DigisellerListing).order_by(DigisellerListing.id.asc()))
        ).all()
        assert len(listings) == 2
        assert len({row.digiseller_product_id for row in listings}) == 2


async def test_approve_callback_blocked_when_panic_stop_active(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(db_setup)
    async with db_setup() as session:
        session.add(SystemSetting(key="PANIC_STOP", value="true"))

    mock_digi = build_mock_digiseller()
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=1))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp_id}", update_id=2))  # type: ignore[arg-type]

    mock_digi.create_uniquefixed_product.assert_not_awaited()
    assert any("PANIC_STOP" in msg for msg in bot.sent_messages)

    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        assert opp is not None
        assert opp.status == OpportunityStatus.pending_approval.value
        assert (await session.scalars(select(DigisellerListing))).all() == []


async def test_confirm_pub_blocked_if_panic_stop_enabled_after_preview(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(db_setup, product_id="9NPANICAFTER1")
    mock_digi = build_mock_digiseller()

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=1))  # type: ignore[arg-type]
    assert "Draft Preview" in bot.sent_messages[-1]

    async with db_setup() as session:
        session.add(SystemSetting(key="PANIC_STOP", value="true"))

    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp_id}", update_id=2))  # type: ignore[arg-type]
    mock_digi.create_uniquefixed_product.assert_not_awaited()
    assert "PANIC_STOP" in bot.sent_messages[-1]


# ------------------------------------------------------------------ #
#  3. Custom Price Edit FSM Flow (Recalculation + <$3.50 Warning)      #
# ------------------------------------------------------------------ #


async def test_edit_price_recalculates_profit_warns_below_minimum_and_publishes_on_confirm(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    # Xbox cost = $20.00, funding_rate = 0.85 -> real cost = $17.00
    # Custom price $20.50 -> net profit = 20.50 - 17.00 - (20.50 * 0.05 = 1.025) = 2.475 -> $2.48 (< $3.50!)
    opp_id = await seed_game_and_opportunity(db_setup, sale_price=20.00, funding_rate=0.85)
    mock_digi = build_mock_digiseller(product_id=999555)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    # Step 1: Click edit_price:{opp_id}
    await dp.feed_update(bot, make_callback_update(f"edit_price:{opp_id}", update_id=1))  # type: ignore[arg-type]
    assert "custom USD sell price" in bot.sent_messages[-1]

    # Step 2: Admin sends custom price $20.50 -> expects $2.48 profit and < $3.50 WARNING
    await dp.feed_update(bot, make_message_update("20.50", update_id=2))  # type: ignore[arg-type]
    recalc_msg = bot.sent_messages[-1]
    assert "$20.50" in recalc_msg
    assert "$2.48" in recalc_msg
    assert "WARNING" in recalc_msg
    assert "$3.50" in recalc_msg

    # Not yet published before confirmation
    mock_digi.create_uniquefixed_product.assert_not_awaited()

    # Step 3: Admin confirms via inline callback button
    _, _, confirm_markup = bot.sent_payloads[-1]
    assert confirm_markup is not None
    confirm_cb = confirm_markup.inline_keyboard[0][0].callback_data
    assert confirm_cb == f"confirm_price:{opp_id}:20.50"

    await dp.feed_update(bot, make_callback_update(confirm_cb, update_id=3))  # type: ignore[arg-type]

    mock_digi.create_uniquefixed_product.assert_awaited_once()
    assert Decimal(str(mock_digi.create_uniquefixed_product.await_args.kwargs["price_usd"])) == Decimal("20.50")

    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.xbox_product_id == "9NBLGGH537BL")
        )
        assert opp is not None and opp.status == OpportunityStatus.published.value
        assert opp.suggested_sell_price_usd == pytest.approx(20.50)
        assert opp.expected_net_profit_usd == pytest.approx(2.48)
        assert listing is not None and listing.current_price_usd == pytest.approx(20.50)


# ------------------------------------------------------------------ #
#  4. Ignore 7d & Reject Callbacks                                     #
# ------------------------------------------------------------------ #


async def test_ignore_7d_and_reject_callbacks_update_db_status(
    db_setup, configured_settings
):
    opp1_id = await seed_game_and_opportunity(db_setup, product_id="9NIGNORE0001", title="Ignore Game")
    opp2_id = await seed_game_and_opportunity(db_setup, product_id="9NREJECT0001", title="Reject Game")

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    before = datetime.now(tz=timezone.utc)
    await dp.feed_update(bot, make_callback_update(f"ignore7d:{opp1_id}", update_id=1))  # type: ignore[arg-type]
    after = datetime.now(tz=timezone.utc)

    await dp.feed_update(bot, make_callback_update(f"reject:{opp2_id}", update_id=2))  # type: ignore[arg-type]

    async with db_setup() as session:
        opp1 = await session.get(MarketOpportunity, opp1_id)
        opp2 = await session.get(MarketOpportunity, opp2_id)
        assert opp1 is not None
        assert opp1.status == OpportunityStatus.ignored_until.value
        assert opp1.ignored_until is not None
        ignored_dt = (
            opp1.ignored_until.replace(tzinfo=timezone.utc)
            if opp1.ignored_until.tzinfo is None
            else opp1.ignored_until
        )
        assert before + timedelta(days=7) - timedelta(seconds=5) <= ignored_dt <= after + timedelta(days=7) + timedelta(seconds=5)

        assert opp2 is not None
        assert opp2.status == OpportunityStatus.rejected.value


# ------------------------------------------------------------------ #
#  5. /scan Command Integration                                        #
# ------------------------------------------------------------------ #


async def test_scan_command_triggers_scanner_and_sends_deal_cards(
    db_setup, configured_settings
):
    opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NSCAN000001",
        title="Alan Wake 2",
        edition="Standard",
    )

    async def fake_run_scan_cycle(session: AsyncSession, **_: Any) -> ScanResult:
        opp = await session.get(MarketOpportunity, opp_id)
        assert opp is not None
        return ScanResult(
            games_scanned=10,
            games_upserted=8,
            opportunities=[opp],
        )

    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock(side_effect=fake_run_scan_cycle)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        scanner_service=mock_scanner,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_message_update("/scan", update_id=1))  # type: ignore[arg-type]

    mock_scanner.run_scan_cycle.assert_awaited_once()
    # Immediate feedback + one deal card + one scan summary message
    assert len(bot.sent_payloads) == 3
    assert "جاري فحص أسرع 3 عروض جديدة في السوق (5–10 ثوانٍ)" in bot.sent_payloads[0][1]
    _, card_text, card_markup = bot.sent_payloads[1]
    assert "Alan Wake 2" in card_text
    assert "9NSCAN000001" in card_text
    assert card_markup is not None
    assert card_markup.inline_keyboard[0][0].callback_data == f"preview:{opp_id}"
    assert "Deal cards sent (pending_approval): 1" in bot.sent_messages[-1]
    assert "Elapsed:" in bot.sent_messages[-1]


# ------------------------------------------------------------------ #
#  6. BotScheduler Jobs & Lifecycle Hooks                              #
# ------------------------------------------------------------------ #


async def test_scheduler_lifecycle_hooks_register_and_toggle_apscheduler(
    db_setup, configured_settings
):
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=True,
    )

    scheduler: BotScheduler = dp["scheduler"]
    assert isinstance(scheduler, BotScheduler)
    assert scheduler.running is False
    job_ids = {job.id for job in scheduler.scheduler.get_jobs()}
    assert BotScheduler.JOB_SCAN_ID in job_ids
    assert BotScheduler.JOB_HOURLY_ID in job_ids

    await dp.emit_startup(bot=bot, dispatcher=dp, **dp.workflow_data)
    assert scheduler.running is True

    await dp.emit_shutdown(bot=bot, dispatcher=dp, **dp.workflow_data)
    assert scheduler.running is False


async def test_expiry_guard_job_pauses_expiring_listing_and_sends_urgent_alert(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    now = datetime(2026, 11, 29, 20, 0, 0, tzinfo=timezone.utc)
    sale_end = now + timedelta(hours=1)

    async with db_setup() as session:
        session.add(
            XboxGame(
                product_id="9NEXPIRING01",
                title="Expiring Action Game",
                edition="Standard",
                us_list_price_usd=59.99,
                us_sale_price_usd=19.99,
                is_on_sale=True,
                sale_end_at=sale_end,
            )
        )
        await session.flush()
        listing = DigisellerListing(
            digiseller_product_id=55001,
            xbox_product_id="9NEXPIRING01",
            current_price_usd=26.90,
            is_active=True,
        )
        session.add(listing)
        await session.flush()
        listing_id = listing.id

    alert = ListingPauseAlert(
        listing_id=listing_id,
        digiseller_product_id=55001,
        xbox_product_id="9NEXPIRING01",
        title="Expiring Action Game",
        reason="sale_expiring_soon",
        detail="Sale ends in 60m (within 3h shutoff window)",
        current_listing_price_usd=Decimal("26.90"),
        current_xbox_cost_usd=Decimal("19.99"),
        current_net_profit_usd=Decimal("8.56"),
        sale_end_at=sale_end,
    )

    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock(
        return_value=ScanResult(games_scanned=1, games_upserted=1, listings_to_pause=[alert])
    )
    mock_digi = build_mock_digiseller()
    bot = RecordingBot()
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)

    sched = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=mock_digi,
        scanner_service=mock_scanner,
        admin_id=ADMIN_ID,
    )
    result = await sched.run_market_scan_and_expiry_guard(now=now)
    assert len(result.listings_to_pause) == 1

    mock_digi.set_product_active.assert_awaited_once_with(55001, False)

    async with db_setup() as session:
        updated_listing = await session.get(DigisellerListing, listing_id)
        assert updated_listing is not None
        assert updated_listing.is_active is False

    assert len(bot.sent_messages) == 1
    urgent_msg = bot.sent_messages[0]
    assert "URGENT LISTING PAUSED" in urgent_msg
    assert "55001" in urgent_msg
    assert "Expiring Action Game" in urgent_msg
    assert "sale_expiring_soon" in urgent_msg


async def test_low_balance_guard_and_quota_reset_hourly_job(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    now = datetime(2026, 11, 29, 22, 0, 0, tzinfo=timezone.utc)

    async with db_setup() as session:
        # Account 1: last gift 25h ago -> gifts_sent_24h=3 MUST reset to 0, balance $25 covers $20 game!
        acc_reset = MSAccount(
            email="reset@live.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="socks5://u:p@10.0.0.1:1080",
            balance_usd=25.00,
            funding_rate=0.85,
            gifts_sent_24h=3,
            gifts_sent_14d=4,
            last_gift_at=now - timedelta(hours=25),
            status=MSAccountStatus.active.value,
        )
        # Account 2: last gift 5h ago -> gifts_sent_24h=2 stays 2, balance $30 covers $20 but NOT $55!
        acc_recent = MSAccount(
            email="recent@live.com",
            encrypted_password="enc",
            encrypted_totp_secret="enc",
            proxy_url="socks5://u:p@10.0.0.2:1080",
            balance_usd=30.00,
            funding_rate=0.85,
            gifts_sent_24h=2,
            gifts_sent_14d=2,
            last_gift_at=now - timedelta(hours=5),
            status=MSAccountStatus.active.value,
        )
        session.add_all([acc_reset, acc_recent])

        session.add_all(
            [
                XboxGame(
                    product_id="9NCHEAP00001",
                    title="Affordable Indie",
                    us_list_price_usd=29.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NEXPENSIVE1",
                    title="Expensive AAA",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=55.00,
                    is_on_sale=True,
                ),
            ]
        )
        await session.flush()

        listing_cheap = DigisellerListing(
            digiseller_product_id=66001,
            xbox_product_id="9NCHEAP00001",
            current_price_usd=25.00,
            is_active=True,
        )
        listing_expensive = DigisellerListing(
            digiseller_product_id=66002,
            xbox_product_id="9NEXPENSIVE1",
            current_price_usd=59.00,
            is_active=True,
        )
        session.add_all([listing_cheap, listing_expensive])

    mock_digi = build_mock_digiseller()
    bot = RecordingBot()
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", False)

    sched = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=mock_digi,
        admin_id=ADMIN_ID,
    )
    summary = await sched.run_quota_reset_and_low_balance_guard(now=now)

    assert summary["reset_count"] == 1
    assert summary["checked_listings"] == 2
    assert summary["paused_product_ids"] == [66002]
    assert summary["failed_product_ids"] == []

    # Only Expensive AAA (66002) should be paused; Affordable Indie (66001) remains active
    mock_digi.set_product_active.assert_awaited_once_with(66002, False)

    async with db_setup() as session:
        acc1 = await session.scalar(select(MSAccount).where(MSAccount.email == "reset@live.com"))
        acc2 = await session.scalar(select(MSAccount).where(MSAccount.email == "recent@live.com"))
        assert acc1 is not None and acc1.gifts_sent_24h == 0
        assert acc2 is not None and acc2.gifts_sent_24h == 2

        l_cheap = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 66001)
        )
        l_exp = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 66002)
        )
        assert l_cheap is not None and l_cheap.is_active is True
        assert l_exp is not None and l_exp.is_active is False

    assert len(bot.sent_messages) == 1
    alert_text = bot.sent_messages[0]
    assert "LOW-BALANCE GUARD" in alert_text
    assert "66002" in alert_text
    assert "Expensive AAA" in alert_text
    assert "$55.00" in alert_text


async def test_non_admin_blocked_on_scan_and_deal_card_callbacks(
    db_setup, configured_settings
):
    opp_id = await seed_game_and_opportunity(db_setup, product_id="9NSEC0000001")
    mock_digi = build_mock_digiseller()
    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock()

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        scanner_service=mock_scanner,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_message_update("/scan", user_id=NON_ADMIN_ID, update_id=1))  # type: ignore[arg-type]
    for idx, cb in enumerate(
        (
            f"preview:{opp_id}",
            f"approve:{opp_id}",
            f"confirm_pub:{opp_id}",
            f"draft_edit_price:{opp_id}",
            f"draft_edit_title:{opp_id}",
            f"draft_edit_desc:{opp_id}",
            f"draft_cancel:{opp_id}",
            f"edit_price:{opp_id}",
            f"ignore7d:{opp_id}",
            f"reject:{opp_id}",
        ),
        start=2,
    ):
        await dp.feed_update(
            bot,  # type: ignore[arg-type]
            make_callback_update(cb, user_id=NON_ADMIN_ID, update_id=idx),
        )

    assert bot.sent_messages == []
    mock_scanner.run_scan_cycle.assert_not_awaited()
    mock_digi.create_uniquefixed_product.assert_not_awaited()

    async with db_setup() as session:
        opp = await session.get(MarketOpportunity, opp_id)
        assert opp is not None and opp.status == OpportunityStatus.pending_approval.value


async def test_edit_price_profitable_custom_price_no_warning(
    db_setup, configured_settings, monkeypatch
):
    monkeypatch.setattr(settings, "DRY_RUN", False)
    # Xbox cost = $20.00, funding_rate = 0.85 -> real cost = $17.00
    # Custom price = $30.00 -> net profit = 30.00 - 17.00 - 1.50 = $11.50 (>= $3.50)
    opp_id = await seed_game_and_opportunity(db_setup, sale_price=20.00, funding_rate=0.85)
    mock_digi = build_mock_digiseller(product_id=123456)

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    await dp.feed_update(bot, make_callback_update(f"edit_price:{opp_id}", update_id=1))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("30.00", update_id=2))  # type: ignore[arg-type]
    recalc_msg = bot.sent_messages[-1]
    assert "$30.00" in recalc_msg
    assert "$11.50" in recalc_msg
    assert "WARNING" not in recalc_msg

    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_callback_update(f"confirm_price:{opp_id}:30.00", update_id=3),
    )
    mock_digi.create_uniquefixed_product.assert_awaited_once()


async def test_job1_respects_panic_stop_and_deduplicates_unchanged_deal_cards(
    db_setup, configured_settings
):
    opp_id = await seed_game_and_opportunity(db_setup, product_id="9NJOB1000001", title="Job1 Game")

    async def fake_scan(session: AsyncSession, **_: Any) -> ScanResult:
        opp = await session.get(MarketOpportunity, opp_id)
        assert opp is not None
        return ScanResult(games_scanned=1, games_upserted=1, opportunities=[opp])

    mock_scanner = MagicMock(spec=ScannerService)
    mock_scanner.run_scan_cycle = AsyncMock(side_effect=fake_scan)
    bot = RecordingBot()

    sched = BotScheduler(
        bot,
        session_factory=db_setup,
        scanner_service=mock_scanner,
        admin_id=ADMIN_ID,
    )

    # First run: sends 1 Deal Card
    await sched.run_market_scan_and_expiry_guard()
    assert len(bot.sent_messages) == 1
    assert "Job1 Game" in bot.sent_messages[0]

    # Second run with identical unchanged price/profit: avoids duplicate spam
    await sched.run_market_scan_and_expiry_guard()
    assert len(bot.sent_messages) == 1

    # Enable PANIC_STOP -> Job 1 skips scanning completely
    async with db_setup() as session:
        session.add(SystemSetting(key="PANIC_STOP", value="true"))
    mock_scanner.run_scan_cycle.reset_mock()

    res = await sched.run_market_scan_and_expiry_guard()
    assert res.panic_stopped is True
    mock_scanner.run_scan_cycle.assert_not_awaited()


async def test_preview_and_publish_always_use_settings_portal_url_and_warn_on_example_com(
    db_setup, configured_settings, monkeypatch
):
    from unittest.mock import patch
    from src.modules.digiseller_client.listing_generator import generate_listing_copy
    from src.modules.telegram_bot.deal_cards import publish_opportunity_listing

    opp_id = await seed_game_and_opportunity(
        db_setup, product_id="9NPORTAL0001", title="Portal URL Test Game"
    )
    bot = RecordingBot()
    mock_digi = build_mock_digiseller(product_id=0)

    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )

    # 1. Real custom PORTAL_BASE_URL must flow verbatim to generate_listing_copy & never portal.example.com
    monkeypatch.setattr(settings, "PORTAL_BASE_URL", "https://keys.realplati.shop")
    seen_urls: list[str] = []

    async def spy_copy(game_data, portal_url):
        seen_urls.append(portal_url)
        return await generate_listing_copy(game_data, portal_url)

    with patch("src.modules.telegram_bot.deal_cards.generate_listing_copy", side_effect=spy_copy):
        await dp.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=90))  # type: ignore[arg-type]

    assert seen_urls == ["https://keys.realplati.shop"]
    preview_text = bot.sent_messages[-1]
    assert "https://keys.realplati.shop" in preview_text
    assert "portal.example.com" not in preview_text
    assert "example.com" not in preview_text

    # 2. If PORTAL_BASE_URL contains example.com, emit an explicit admin warning in preview and DRY_RUN publish
    monkeypatch.setattr(settings, "PORTAL_BASE_URL", "https://portal.example.com")
    seen_urls.clear()
    with patch("src.modules.telegram_bot.deal_cards.generate_listing_copy", side_effect=spy_copy):
        await dp.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=91))  # type: ignore[arg-type]

    assert seen_urls == ["https://portal.example.com"]
    assert "WARNING" in bot.sent_messages[-1]
    assert "example.com" in bot.sent_messages[-1]

    ok, summary = await publish_opportunity_listing(
        opp_id,
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    assert ok is True
    assert "WARNING" in summary
    assert "example.com" in summary


async def test_publish_retry_reuses_created_pid_and_nonfatal_activation_option(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify:
      1. Partial publish failure after create_uniquefixed_product stores PUBLISH_CREATED_PID:{opp_id}.
      2. Retry reuses that product_id without creating a duplicate listing.
      3. create_activation_help_option errors are non-fatal (publish succeeds + admin warned).
    """
    from src.modules.telegram_bot.deal_cards import (
        PUBLISH_CREATED_PID_PREFIX,
        publish_opportunity_listing,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(
        db_setup, product_id="9NRETRY00001", title="Retry Guard Game"
    )

    mock_digi = build_mock_digiseller(product_id=777555)
    mock_digi.upload_preview_image = AsyncMock(side_effect=RuntimeError("CDN temporary glitch"))
    mock_digi.create_activation_help_option = AsyncMock(
        side_effect=RuntimeError("Option API temporarily unavailable")
    )

    # First attempt creates product 777555, fails on preview upload
    ok1, msg1 = await publish_opportunity_listing(
        opp_id,
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    assert ok1 is False
    assert "Failed to publish" in msg1
    mock_digi.create_uniquefixed_product.assert_awaited_once()

    async with db_setup() as session:
        saved_pid = await session.get(SystemSetting, f"{PUBLISH_CREATED_PID_PREFIX}{opp_id}")
        assert saved_pid is not None and saved_pid.value == "777555"

    # Second attempt succeeds on upload_preview_image, fails non-fatally on option endpoint
    mock_digi.upload_preview_image = AsyncMock(return_value=None)
    ok2, msg2 = await publish_opportunity_listing(
        opp_id,
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    assert ok2 is True
    # Must NOT have called create_uniquefixed_product a second time!
    mock_digi.create_uniquefixed_product.assert_awaited_once()
    mock_digi.create_activation_help_option.assert_awaited_once_with(
        777555, extra_price_usd=Decimal("2.00")
    )
    assert "777555" in msg2
    assert "non-fatal" in msg2.lower()

    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{PUBLISH_CREATED_PID_PREFIX}{opp_id}") is None
        listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == 777555
            )
        )
        assert listing is not None


async def test_draft_preview_and_edits_survive_serverless_cold_start_restart(
    db_setup, configured_settings, monkeypatch
):
    """
    Simulate Vercel Serverless cold start (new Dispatcher + fresh empty MemoryStorage)
    between preview -> draft_edit_title -> text input -> confirm_pub, AND test /cancel cleanup.
    """
    from src.modules.telegram_bot.deal_cards import (
        ADMIN_DRAFT_EDIT_PREFIX,
        PUBLISH_DRAFT_PREFIX,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    opp_id = await seed_game_and_opportunity(
        db_setup, product_id="9NSRVR000001", title="Serverless Draft Game"
    )
    mock_digi = build_mock_digiseller(product_id=777888)
    mock_digi.create_activation_help_option = AsyncMock(return_value={"retval": 0})
    bot = RecordingBot()

    # Invocation 1: admin clicks Preview, then clicks Edit Title
    _, dp1 = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )
    await dp1.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=101))  # type: ignore[arg-type]
    await dp1.feed_update(bot, make_callback_update(f"draft_edit_title:{opp_id}", update_id=102))  # type: ignore[arg-type]

    # Invocation 2 (COLD START): brand new Dispatcher & wiped MemoryStorage()!
    _, dp2 = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )
    await dp2.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("Cold-Start Edited Title US Key", update_id=103),
    )
    assert "Cold-Start Edited Title US Key" in bot.sent_messages[-1]

    # Invocation 3 (ANOTHER COLD START): admin clicks confirm_pub:{opp_id}
    _, dp3 = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )
    await dp3.feed_update(bot, make_callback_update(f"confirm_pub:{opp_id}", update_id=104))  # type: ignore[arg-type]

    mock_digi.create_uniquefixed_product.assert_awaited_once()
    kwargs = mock_digi.create_uniquefixed_product.await_args.kwargs
    assert kwargs["name"] == "Cold-Start Edited Title US Key"
    assert kwargs["name_ru"] == "Cold-Start Edited Title US Key"

    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{PUBLISH_DRAFT_PREFIX}{opp_id}") is None
        assert await session.get(SystemSetting, f"{ADMIN_DRAFT_EDIT_PREFIX}{ADMIN_ID}") is None

    # Verify /cancel clears persisted ADMIN_DRAFT_EDIT across cold starts
    opp2_id = await seed_game_and_opportunity(
        db_setup, product_id="9NSRVR000002", title="Cancel Cold Start Game"
    )
    await dp1.feed_update(bot, make_callback_update(f"preview:{opp2_id}", update_id=105))  # type: ignore[arg-type]
    await dp1.feed_update(bot, make_callback_update(f"draft_edit_price:{opp2_id}", update_id=106))  # type: ignore[arg-type]
    _, dp4 = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        digiseller_client=mock_digi,
        enable_scheduler=False,
    )
    await dp4.feed_update(bot, make_message_update("/cancel", update_id=107))  # type: ignore[arg-type]
    assert "Operation cancelled" in bot.sent_messages[-1]
    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{ADMIN_DRAFT_EDIT_PREFIX}{ADMIN_ID}") is None


async def test_publish_recreates_deleted_cached_pid_and_retries_product0(
    db_setup, configured_settings, monkeypatch
):
    """
    If cached PUBLISH_CREATED_PID points to a deleted product on Digiseller, verify it is
    discarded and recreated cleanly, and transient 'product-0: Product not found' errors on
    follow-up calls retry once.
    """
    from src.core.exceptions import DigisellerAPIError
    from src.modules.telegram_bot import deal_cards
    from src.modules.telegram_bot.deal_cards import (
        PUBLISH_CREATED_PID_PREFIX,
        publish_opportunity_listing,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(deal_cards, "DIGISELLER_CREATE_INDEX_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(deal_cards, "DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS", 0.0)

    opp_id = await seed_game_and_opportunity(
        db_setup, product_id="9NDELPID0001", title="Recreated Game"
    )
    async with db_setup() as session:
        session.add(SystemSetting(key=f"{PUBLISH_CREATED_PID_PREFIX}{opp_id}", value="999111"))

    mock_digi = build_mock_digiseller(product_id=888222)
    mock_digi.get_product_data = AsyncMock(
        side_effect=DigisellerAPIError(-1, "product-0: Product not found")
    )
    form_calls = {"count": 0}

    async def flaky_delivery_form(*_args, **_kwargs):
        form_calls["count"] += 1
        if form_calls["count"] == 1:
            raise DigisellerAPIError(-1, "product-0: Product not found")
        return {"retval": 0}

    mock_digi.configure_delivery_form = AsyncMock(side_effect=flaky_delivery_form)
    mock_digi.create_activation_help_option = AsyncMock(return_value={"retval": 0})

    ok, msg = await publish_opportunity_listing(
        opp_id,
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    assert ok is True
    assert "888222" in msg
    mock_digi.create_uniquefixed_product.assert_awaited_once()
    assert form_calls["count"] == 2

    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{PUBLISH_CREATED_PID_PREFIX}{opp_id}") is None
        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 888222)
        )
        assert listing is not None


async def test_publish_nonfatal_delivery_form_failure_still_completes(
    db_setup, configured_settings, monkeypatch
):
    """If configure_delivery_form keeps failing after retry, publish still succeeds."""
    from src.core.exceptions import DigisellerAPIError
    from src.modules.telegram_bot import deal_cards
    from src.modules.telegram_bot.deal_cards import (
        PUBLISH_CREATED_PID_PREFIX,
        publish_opportunity_listing,
    )

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(deal_cards, "DIGISELLER_CREATE_INDEX_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(deal_cards, "DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS", 0.0)

    opp_id = await seed_game_and_opportunity(
        db_setup, product_id="9NNONFATAL01", title="NonFatal Form Game"
    )
    mock_digi = build_mock_digiseller(product_id=888333)
    mock_digi.configure_delivery_form = AsyncMock(
        side_effect=DigisellerAPIError(-1, "product-0: Product not found")
    )
    mock_digi.create_activation_help_option = AsyncMock(return_value={"retval": 0})

    ok, msg = await publish_opportunity_listing(
        opp_id,
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    assert ok is True
    assert "888333" in msg
    assert "⚠️" in msg or "form" in msg.lower() or "non-fatal" in msg.lower()

    async with db_setup() as session:
        assert await session.get(SystemSetting, f"{PUBLISH_CREATED_PID_PREFIX}{opp_id}") is None
        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 888333)
        )
        assert listing is not None


async def test_fc27_category_resolution_three_tiers_and_draft_preview(
    db_setup, configured_settings, monkeypatch
):
    """
    Regression tests for game-aware Plati category resolution across all 3 tiers + Telegram Draft Preview:
      - Tier 1 rejects mismatched GTA competitor (20884) and accepts verified FC 27 competitor (21794).
      - Tier 2 matches normalized game tokens via get_platform_categories() / get_platform_subcategories().
      - Tier 3 falls back safely to generic Miscellaneous (20887), never GTA (20884).
      - Draft Preview displays resolved Category Name + ID and Publish passes 21794 + clean non-duplicated title.
    """
    from src.modules.market_scanner.repricer import PLATI_COMP_CACHE_PREFIX
    from src.modules.telegram_bot.deal_cards import resolve_category_for_opportunity

    monkeypatch.setattr(settings, "DRY_RUN", True)

    plati_tree = [
        {
            "id": 10,
            "name": [{"locale": "en-US", "value": "Activation keys"}],
            "can_add": False,
            "children": [
                {
                    "id": 7682,
                    "name": [{"locale": "en-US", "value": "Games"}],
                    "can_add": False,
                    "children": [
                        {
                            "id": 20884,
                            "name": [{"locale": "en-US", "value": "Grand Theft Auto (GTA)"}],
                            "can_add": False,
                            "children": [
                                {
                                    "id": 20884,
                                    "name": [{"locale": "en-US", "value": "Keys"}],
                                    "can_add": True,
                                }
                            ],
                        },
                        {
                            "id": 21793,
                            "name": [{"locale": "en-US", "value": "EA Sports FC (FIFA)"}],
                            "can_add": False,
                            "children": [
                                {
                                    "id": 21794,
                                    "name": [{"locale": "en-US", "value": "Game Keys"}],
                                    "can_add": True,
                                }
                            ],
                        },
                        {
                            "id": 20887,
                            "name": [{"locale": "en-US", "value": "Miscellaneous"}],
                            "can_add": True,
                        },
                    ],
                }
            ],
        }
    ]

    # Seed FC 27 Ultimate with primary competitor pointing to bogus GTA 20884 and cached #2 competitor in 21794
    fc_pid = "9NWB32QGRKK5"
    opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id=fc_pid,
        title="EA SPORTS FC™ 27 Ultimate Edition XBOX One & XBOX Series X|S",
        edition="Ultimate",
        competitor_product_id="9990001",
    )
    async with db_setup() as session:
        session.add(
            SystemSetting(
                key=f"{PLATI_COMP_CACHE_PREFIX}{fc_pid}",
                value='{"competitor_pids": [6163145], "excluded_pids": []}',
            )
        )

    mock_digi = build_mock_digiseller(product_id=888444)
    mock_digi.get_platform_categories = AsyncMock(return_value=plati_tree)

    async def fake_comp_data(comp_id: int) -> dict[str, Any] | None:
        if comp_id == 9990001:
            return {"product": {"id": comp_id, "name": "GTA V Cash Card", "section_id": 20884}}
        if comp_id == 6163145:
            return {
                "product": {
                    "id": comp_id,
                    "name": "EA SPORTS FC 27 Ultimate Edition Xbox Key",
                    "section_id": 21794,
                }
            }
        return None

    mock_digi.get_product_data = AsyncMock(side_effect=fake_comp_data)
    mock_digi.create_activation_help_option = AsyncMock(
        return_value={"retval": 0, "option_id": 7535091}
    )

    # Preview -> Draft Preview displays Category Name + ID (21794, NOT 20884)
    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    await dp.feed_update(bot, make_callback_update(f"preview:{opp_id}", update_id=501))

    preview_msg = next(m for m in bot.sent_messages if "Draft Preview" in m)
    assert "21794" in preview_msg
    assert "EA Sports FC (FIFA)" in preview_msg
    assert "20884" not in preview_msg
    assert "Grand Theft Auto" not in preview_msg

    # Confirm Publish (still DRY_RUN=True here -> check stored listing & generated title)
    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp_id}", update_id=502))
    confirm_msg = bot.sent_messages[-1]
    assert "21794" in confirm_msg
    assert "EA Sports FC (FIFA)" in confirm_msg
    assert "20884" not in confirm_msg

    # Verify non-duplicated EN/RU titles passed to Digiseller
    call_kw = mock_digi.create_uniquefixed_product.await_args.kwargs
    assert call_kw["category_id"] == 21794
    assert len(call_kw["name"]) <= 100
    assert len(call_kw["name_ru"]) <= 100
    assert call_kw["name"].lower().count("xbox") == 1
    assert call_kw["name_ru"].lower().count("xbox") == 1
    assert "key" in call_kw["name"].lower()
    assert "ключ" in call_kw["name_ru"].lower()

    async with db_setup() as session:
        listing = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.xbox_product_id == fc_pid)
        )
        assert listing is not None
        assert listing.category_id == 21794

    # Tier 2 direct check: parent EA Sports FC branch has can_add=False, resolved via get_platform_subcategories()
    tier2_tree = [
        {
            "id": 10,
            "name": [{"locale": "en-US", "value": "Activation keys"}],
            "can_add": False,
            "children": [
                {
                    "id": 7682,
                    "name": [{"locale": "en-US", "value": "Games"}],
                    "can_add": False,
                    "children": [
                        {
                            "id": 21793,
                            "name": [{"locale": "en-US", "value": "EA Sports FC (FIFA)"}],
                            "can_add": False,
                            "children": [],
                        },
                        {
                            "id": 20887,
                            "name": [{"locale": "en-US", "value": "Miscellaneous"}],
                            "can_add": True,
                        },
                    ],
                }
            ],
        }
    ]
    tier2_client = build_mock_digiseller()
    tier2_client.get_platform_categories = AsyncMock(return_value=tier2_tree)
    tier2_client.get_platform_subcategories = AsyncMock(
        return_value=[{"id": 21794, "name": [{"locale": "en-US", "value": "Game Keys"}], "can_add": True}]
    )
    tier2_client.get_product_data = AsyncMock(return_value=None)

    cat_id, _, cat_name, cat_source = await resolve_category_for_opportunity(
        game_title="EA SPORTS FC™ 27 Ultimate Edition XBOX One & XBOX Series X|S",
        competitor_ids=[9990001],
        digiseller_client=tier2_client,
    )
    assert cat_id == 21794
    assert "EA Sports FC (FIFA)" in cat_name
    assert cat_source == "dictionary"

    # Tier 3 direct check: unknown title falls back safely to generic 20887 (never GTA 20884)
    cat3_id, _, cat3_name, cat3_source = await resolve_category_for_opportunity(
        game_title="Obscure Unlisted Indie Adventure",
        competitor_ids=[],
        digiseller_client=tier2_client,
    )
    assert cat3_id == 20887
    assert "Miscellaneous" in cat3_name
    assert cat3_source == "generic_fallback"


async def test_publish_activation_help_error_logs_and_displays_exact_code_message(
    db_setup, configured_settings, monkeypatch
):
    """
    When create_activation_help_option fails during live publish, verify full error details
    are logged AND the exact error code + message appear explicitly in Telegram confirmation.
    """
    from loguru import logger
    from src.core.exceptions import DigisellerAPIError
    from src.modules.telegram_bot import deal_cards
    from src.modules.telegram_bot.deal_cards import publish_opportunity_listing

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(deal_cards, "DIGISELLER_CREATE_INDEX_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(deal_cards, "DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS", 0.0)

    opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NOPTERROR01",
        title="EA SPORTS FC™ 27 Standard Edition",
        competitor_product_id="6163145",
    )

    mock_digi = build_mock_digiseller(product_id=888555)
    mock_digi.get_platform_categories = AsyncMock(
        return_value=[
            {
                "id": 21794,
                "name": [{"locale": "en-US", "value": "Activation keys > Games > EA Sports FC (FIFA) > Game Keys"}],
                "can_add": True,
            },
            {
                "id": 20887,
                "name": [{"locale": "en-US", "value": "Activation keys > Games > Miscellaneous"}],
                "can_add": True,
            },
        ]
    )
    mock_digi.get_product_data = AsyncMock(
        return_value={"product": {"id": 6163145, "name": "EA SPORTS FC 27", "section_id": 21794}}
    )
    mock_digi.create_activation_help_option = AsyncMock(
        side_effect=DigisellerAPIError(
            400,
            "create_activation_help_option: HTTP 400 - Validation error [variant-9: Invalid checkbox modifier]",
        )
    )

    captured_logs: list[str] = []
    sink_id = logger.add(lambda msg: captured_logs.append(str(msg)), level="ERROR")
    try:
        ok, reply_text = await publish_opportunity_listing(
            opp_id,
            session_factory=db_setup,
            digiseller_client=mock_digi,
        )
    finally:
        logger.remove(sink_id)

    assert ok is True
    assert "non-fatal" in reply_text.lower()
    assert "400" in reply_text
    assert "variant-9" in reply_text
    assert "Invalid checkbox modifier" in reply_text
    assert any(
        "create_activation_help_option failure" in line and "400" in line and "variant-9" in line
        for line in captured_logs
    )


async def test_publish_opportunity_wires_auto_verify_without_leaking_portal_in_descriptions(
    db_setup, configured_settings, monkeypatch
):
    from src.modules.telegram_bot import deal_cards
    from src.modules.telegram_bot.deal_cards import publish_opportunity_listing

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "PORTAL_BASE_URL", "https://my-shop.vercel.app")
    monkeypatch.setattr(deal_cards, "DIGISELLER_CREATE_INDEX_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(deal_cards, "DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS", 0.0)
    opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NAUTOVERIFY",
        title="Halo Infinite",
    )
    mock_digi = build_mock_digiseller(product_id=777456)
    ok, reply_text = await publish_opportunity_listing(
        opp_id,
        session_factory=db_setup,
        digiseller_client=mock_digi,
    )
    assert ok is True
    assert "Unique Code Verification: Automatic (https://my-shop.vercel.app/redeem)" in reply_text
    kw = mock_digi.create_uniquefixed_product.await_args.kwargs
    assert kw["auto_verify"] is True
    assert kw["verify_url"] == "https://my-shop.vercel.app/redeem"
    assert ".vercel.app" not in kw["description"]
    assert ".vercel.app" not in kw["description_ru"]


async def test_consensus_category_majority_vote_and_zero_touch_publish_and_quick_pub(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify:
      1. resolve_consensus_plati_category picks Majority-Vote category across top 3–5 verified
         Xbox key competitors (tie-broken by highest total sales) & rejects wrong/root categories.
      2. publish_opportunity_listing + quick_pub:{opp_id}:
         - auto-pins top verified competitors + auto-excludes flagged anomalies on DigisellerListing
         - persists tiered LISTING_FLOOR:{new_pid}
         - runs post-publish get_product_data placement check & calls update_product_category on mismatch
         - prints Placement line & blocks unsafe below-breakeven quick publish.
      3. /fix_categories command + fix_categories_apply callback registered in ADMIN_COMMANDS & router.
    """
    from src.db.models import DigisellerListing, SystemSetting
    from src.modules.market_scanner.repricer import (
        listing_floor_key,
        parse_competitor_id_list,
        save_plati_comp_cache,
    )
    from src.modules.telegram_bot import deal_cards as dc_mod
    from src.modules.telegram_bot.bot import ADMIN_COMMANDS
    from src.modules.telegram_bot.deal_cards import (
        build_deal_cards_router,
        resolve_consensus_plati_category,
    )
    from src.modules.telegram_bot.handlers import build_admin_router

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(dc_mod, "DIGISELLER_CREATE_INDEX_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(dc_mod, "DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS", 0.0)

    # 1. Consensus voting test (2 competitors in 22693 vs 1 in 20887; 1 rejected root/wrong franchise)
    tree = [
        {"id": 10, "name": [{"locale": "en-US", "value": "Activation keys"}], "can_add": False},
        {"id": 20887, "name": [{"locale": "en-US", "value": "Activation keys > Games > Miscellaneous"}], "can_add": True},
        {"id": 20884, "name": [{"locale": "en-US", "value": "Activation keys > Games > GTA"}], "can_add": True},
        {"id": 22693, "name": [{"locale": "en-US", "value": "Activation keys > Games > Dying Light"}], "can_add": True},
    ]
    pdata = {
        101: {"product": {"id": 101, "name": "Dying Light 2 Xbox Key", "section_id": 20887, "statistics": {"sales": 5}}},
        102: {"product": {"id": 102, "name": "Dying Light 2 Xbox Key", "section_id": 22693, "statistics": {"sales": 20}}},
        103: {"product": {"id": 103, "name": "Dying Light 2 Xbox Key", "section_id": 22693, "statistics": {"sales": 80}}},
        104: {"product": {"id": 104, "name": "Dying Light 2 Wrong Cat", "section_id": 20884, "statistics": {"sales": 500}}},
        105: {"product": {"id": 105, "name": "Dying Light 2 Root Cat", "section_id": 10, "statistics": {"sales": 999}}},
    }
    mock_cat_client = MagicMock(spec=DigisellerClient)
    mock_cat_client.get_platform_categories = AsyncMock(return_value=tree)
    mock_cat_client.get_product_data = AsyncMock(side_effect=lambda pid: pdata.get(int(pid)))

    cid, _, cname, csrc = await resolve_consensus_plati_category(
        game_title="Dying Light 2 Stay Human",
        competitor_ids=[101, 102, 103, 104, 105],
        digiseller_client=mock_cat_client,
    )
    assert cid == 22693
    assert "Dying Light" in cname
    assert csrc == "competitor_consensus"

    # 2. 1-tap quick_pub with auto-pin, auto-exclude, tiered <$20 floor, post-publish repair
    opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NDL2QUICK01",
        title="Dying Light 2 Stay Human",
        edition="Standard",
        list_price=39.99,
        sale_price=10.00,
        is_on_sale=True,
        competitor_price=14.00,
        competitor_product_id="102",
        suggested_sell=13.50,
        expected_profit=4.33,
    )
    async with db_setup() as session:
        await save_plati_comp_cache(
            session,
            "9NDL2QUICK01",
            {"id_cb": 55, "competitor_pids": [102, 103, 101], "excluded_pids": [999111]},
        )
        await session.commit()

    new_pid = 6520100
    pdata[new_pid] = {"product": {"id": new_pid, "name": "New", "section_id": 20884}}  # wrong placement!

    mock_pub = build_mock_digiseller(product_id=new_pid)
    mock_pub.get_platform_categories = AsyncMock(return_value=tree)
    mock_pub.get_product_data = AsyncMock(side_effect=lambda pid: pdata.get(int(pid)))
    mock_pub.update_product_category = AsyncMock(return_value={"retval": 0})

    bot = RecordingBot()
    dp = Dispatcher()
    dp.include_router(build_deal_cards_router())
    dp.workflow_data.update(session_factory=db_setup, digiseller_client=mock_pub)

    await dp.feed_update(bot, make_callback_update(f"quick_pub:{opp_id}", update_id=901))  # type: ignore[arg-type]
    assert len(bot.sent_messages) >= 1
    pub_msg = bot.sent_messages[-1]
    assert "📂 Placement:" in pub_msg and "(#22693)" in pub_msg
    # Post-publish mismatch 20884 vs 22693 triggered update_product_category repair
    mock_pub.update_product_category.assert_awaited_once_with(new_pid, 22693, subcategory_id=None)

    async with db_setup() as session:
        row = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == new_pid)
        )
        assert row is not None
        assert row.category_id == 22693
        assert parse_competitor_id_list(row.pinned_competitor_ids) == [102, 103, 101]
        assert parse_competitor_id_list(row.excluded_competitor_ids) == [999111]
        fl = await session.get(SystemSetting, listing_floor_key(new_pid))
        assert fl is not None and Decimal(fl.value) >= Decimal("9.95")

    # Unsafe quick_pub (< breakeven) is blocked cleanly without creating product
    bad_opp_id = await seed_game_and_opportunity(
        db_setup,
        product_id="9NBADQUICK02",
        title="Loss Game",
        edition="Standard",
        list_price=30.00,
        sale_price=20.00,
        is_on_sale=True,
        competitor_price=10.00,
        competitor_product_id="101",
        suggested_sell=10.00,
        expected_profit=1.00,
    )
    mock_pub.create_uniquefixed_product.reset_mock()
    await dp.feed_update(bot, make_callback_update(f"quick_pub:{bad_opp_id}", update_id=902))  # type: ignore[arg-type]
    assert "Safety guard blocked Quick Publish" in bot.sent_messages[-1]
    assert mock_pub.create_uniquefixed_product.await_count == 0

    # 3. /fix_categories command in ADMIN_COMMANDS & router + inline button
    import httpx

    assert any(c.command == "fix_categories" for c in ADMIN_COMMANDS)
    admin_dp = Dispatcher()
    admin_dp.include_router(build_admin_router())
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"retval": 0, "content": {"items": []}}))
    ) as fake_http:
        admin_dp.workflow_data.update(
            session_factory=db_setup,
            digiseller_client=mock_pub,
            http_client=fake_http,
        )
        bot_admin = RecordingBot()
        await admin_dp.feed_update(bot_admin, make_message_update("/fix_categories", update_id=903))  # type: ignore[arg-type]
    assert len(bot_admin.sent_payloads) >= 1
    _, audit_msg, audit_markup = bot_admin.sent_payloads[-1]
    assert "Plati Category" in audit_msg
    assert audit_markup is not None
    assert audit_markup.inline_keyboard[0][0].callback_data == "fix_categories_apply"


async def test_publish_wires_xbox_cataloguer_filter_attributes(
    db_setup, configured_settings, monkeypatch
):
    """
    Verify Task 3:
      Both ``cb_confirm_publish`` and ``cb_quick_publish`` resolve Xbox Key cataloguer
      placement (``cataloguer_category_id`` + ``cataloguer_attributes``) and forward it into
      ``create_uniquefixed_product`` and post-publish ``update_product_category`` repair.
    """
    from src.db.models import DigisellerListing
    from src.modules.telegram_bot import deal_cards as dc_mod
    from src.modules.telegram_bot.deal_cards import build_deal_cards_router

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(dc_mod, "DIGISELLER_CREATE_INDEX_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(dc_mod, "DIGISELLER_PRODUCT0_RETRY_WAIT_SECONDS", 0.0)

    opp_confirm = await seed_game_and_opportunity(
        db_setup,
        product_id="9NHOGCONF01",
        title="Hogwarts Legacy: Digital Deluxe Edition",
        edition="Deluxe",
        list_price=79.99,
        sale_price=20.00,
        is_on_sale=True,
        competitor_price=29.99,
        suggested_sell=29.89,
        expected_profit=8.50,
    )
    opp_quick = await seed_game_and_opportunity(
        db_setup,
        product_id="9NHOGQUICK2",
        title="Hogwarts Legacy: Digital Deluxe Edition",
        edition="Deluxe",
        list_price=79.99,
        sale_price=20.00,
        is_on_sale=True,
        competitor_price=31.50,
        suggested_sell=31.00,
        expected_profit=9.20,
    )

    attrs = [
        {"attribute_id": 11414, "attribute_value_id": 107783},
        {"attribute_id": 72627, "attribute_value_id": 141782},
        {"attribute_id": 3934, "attribute_value_id": 132522},
    ]
    created_ids = iter([6581001, 6581002])
    mock_digi = build_mock_digiseller(product_id=6581001)
    mock_digi.create_uniquefixed_product = AsyncMock(side_effect=lambda *a, **kw: next(created_ids))
    mock_digi.resolve_xbox_cataloguer_placement = AsyncMock(return_value=(39950, attrs))
    # First post-publish check mismatches section_id so update_product_category repair also receives attrs
    mock_digi.get_product_data = AsyncMock(
        side_effect=lambda pid: {"product": {"id": int(pid), "section_id": 20884 if int(pid) == 6581001 else 20887}}
    )
    mock_digi.update_product_category = AsyncMock(return_value={"retval": 0})

    bot = RecordingBot()
    dp = Dispatcher()
    dp.include_router(build_deal_cards_router())
    dp.workflow_data.update(session_factory=db_setup, digiseller_client=mock_digi)

    await dp.feed_update(bot, make_callback_update(f"preview:{opp_confirm}", update_id=949))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_callback_update(f"confirm_pub:{opp_confirm}", update_id=950))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_callback_update(f"quick_pub:{opp_quick}", update_id=951))  # type: ignore[arg-type]

    assert mock_digi.create_uniquefixed_product.await_count == 2
    for call in mock_digi.create_uniquefixed_product.await_args_list:
        assert call.kwargs["subcategory_id"] == 39950
        assert call.kwargs["cataloguer_attributes"] == attrs

    mock_digi.update_product_category.assert_awaited_once_with(
        6581001,
        20887,
        subcategory_id=39950,
        cataloguer_attributes=attrs,
    )

    async with db_setup() as session:
        row = await session.scalar(
            select(DigisellerListing).where(DigisellerListing.digiseller_product_id == 6581002)
        )
        assert row is not None and row.subcategory_id == 39950


async def test_pause_batch_cap_6_quiet_mode_ops_activity_log_and_grouped_error_alert(
    db_setup, configured_settings, monkeypatch
):
    """
    Regression tests for Task 2 & Task 3:
      1. Settings(_env_file=None).TELEGRAM_QUIET_MODE defaults to True.
      2. A simultaneous 10-listing Xbox sale-expiry wave is capped at <= 6 Digiseller
         set_product_active(..., False) writes per tick with 1.2s pacing, committing
         is_active=False + LISTING_PAUSE_REASON:{pid} atomically per listing so Tick 2
         drains the remaining 4 listings cleanly.
      3. With TELEGRAM_QUIET_MODE=True, zero routine URGENT LISTING PAUSED push messages
         are sent to Telegram while OPS_ACTIVITY_LOG records bounded events (<= 100).
      4. If multiple listings hit an unexpected API error during pause, at most ONE
         concise grouped error summary is sent to Telegram (never 1 per listing).
    """
    from src.core.config import Settings
    from src.core.ops_log import OPS_ACTIVITY_LOG_MAX, load_ops_activity_log, record_ops_activity
    from src.modules.market_scanner.scanner_service import (
        listing_pause_reason_key,
        parse_listing_pause_reason,
    )
    from src.modules.telegram_bot import deal_cards as dc_mod
    from src.modules.telegram_bot.deal_cards import pause_listings_from_alerts

    monkeypatch.delenv("TELEGRAM_QUIET_MODE", raising=False)
    assert Settings(_env_file=None).TELEGRAM_QUIET_MODE is True

    monkeypatch.setattr(settings, "DRY_RUN", False)
    monkeypatch.setattr(settings, "TELEGRAM_QUIET_MODE", True)

    recorded_paces: list[float] = []

    async def fake_pace_sleep(delay: float) -> None:
        recorded_paces.append(round(delay, 2))

    monkeypatch.setattr(dc_mod.asyncio, "sleep", fake_pace_sleep)

    now_utc = datetime(2026, 12, 16, 17, 0, 0, tzinfo=timezone.utc)
    alerts: list[ListingPauseAlert] = []
    async with db_setup() as session:
        for i in range(1, 11):
            xid = f"9NWAVE0000{i:02d}"
            pid = 660000 + i
            session.add(
                XboxGame(
                    product_id=xid,
                    title=f"Wave Expiring Game {i}",
                    edition="Standard",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=19.99,
                    is_on_sale=True,
                    sale_end_at=now_utc + timedelta(hours=2),
                )
            )
            await session.flush()
            lst = DigisellerListing(
                digiseller_product_id=pid,
                xbox_product_id=xid,
                current_price_usd=29.99,
                is_active=True,
            )
            session.add(lst)
            await session.flush()
            alerts.append(
                ListingPauseAlert(
                    listing_id=lst.id,
                    digiseller_product_id=pid,
                    xbox_product_id=xid,
                    title=f"Wave Expiring Game {i}",
                    reason="sale_expiring_soon",
                    detail="Sale ends in 120m",
                    current_listing_price_usd=Decimal("29.99"),
                    current_xbox_cost_usd=Decimal("19.99"),
                    current_net_profit_usd=Decimal("11.49"),
                    sale_end_at=now_utc + timedelta(hours=2),
                )
            )

    mock_digi = build_mock_digiseller()
    bot = RecordingBot()

    # Tick 1: caps at 6 listings with 5 x 1.2s pacing sleeps, 0 routine Telegram spam!
    paused_1, failed_1 = await pause_listings_from_alerts(
        session_factory=db_setup,
        digiseller_client=mock_digi,
        bot=bot,
        alerts=alerts,
        admin_id=ADMIN_ID,
    )
    assert paused_1 == [660001, 660002, 660003, 660004, 660005, 660006]
    assert failed_1 == []
    assert mock_digi.set_product_active.await_count == 6
    assert recorded_paces == [1.2, 1.2, 1.2, 1.2, 1.2]
    assert bot.sent_messages == []

    async with db_setup() as session:
        for pid in paused_1:
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is False
            reason_row = await session.get(SystemSetting, listing_pause_reason_key(pid))
            parsed_reason = parse_listing_pause_reason(reason_row.value if reason_row else None)
            assert parsed_reason is not None and parsed_reason["reason"] == "sale_expiring_soon"
        for pid in (660007, 660008, 660009, 660010):
            row = await session.scalar(
                select(DigisellerListing).where(DigisellerListing.digiseller_product_id == pid)
            )
            assert row is not None and row.is_active is True

        ops_entries = await load_ops_activity_log(session)
        assert len(ops_entries) == 1
        assert ops_entries[0]["category"] == "pause"
        assert ops_entries[0]["level"] == "INFO"
        assert "remaining_queued=4" in ops_entries[0]["message"]

    # Tick 2: remaining 4 active listings drain cleanly
    remaining_alerts = alerts[6:]
    mock_digi.set_product_active.reset_mock()
    recorded_paces.clear()
    paused_2, failed_2 = await pause_listings_from_alerts(
        session_factory=db_setup,
        digiseller_client=mock_digi,
        bot=bot,
        alerts=remaining_alerts,
        admin_id=ADMIN_ID,
    )
    assert paused_2 == [660007, 660008, 660009, 660010]
    assert failed_2 == []
    assert recorded_paces == [1.2, 1.2, 1.2]
    assert bot.sent_messages == []

    # Unexpected API failure on 3 listings sends AT MOST 1 grouped error message (never 3!)
    failing_digi = build_mock_digiseller()
    failing_digi.set_product_active = AsyncMock(side_effect=RuntimeError("HTTP 502 Bad Gateway"))
    paused_err, failed_err = await pause_listings_from_alerts(
        session_factory=db_setup,
        digiseller_client=failing_digi,
        bot=bot,
        alerts=alerts[:3],
        admin_id=ADMIN_ID,
    )
    assert paused_err == []
    assert len(failed_err) == 3
    assert len(bot.sent_messages) == 1
    assert "Failed to pause 3 listing(s)" in bot.sent_messages[0]

    # Verify OPS_ACTIVITY_LOG ring buffer strictly caps at 100 entries
    async with db_setup() as session:
        for idx in range(110):
            await record_ops_activity(
                session,
                category="repricer",
                level="INFO",
                message=f"evt-{idx}",
            )
        ring = await load_ops_activity_log(session)
        assert len(ring) == OPS_ACTIVITY_LOG_MAX == 100
        assert ring[-1]["message"] == "evt-109"


