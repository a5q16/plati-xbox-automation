"""
tests/test_phase2_migration_and_stock.py
========================================
Phase 2 unit & integration tests covering:
  1. New ORM models (`InventoryLot`, `CompetitorPriceHistory`) & additive
     `DigisellerListing` columns/defaults/FKs.
  2. Idempotent Phase 2 migration (`scripts/migrate_phase2.py` + SQL DDL)
     on a pre-Phase-2 SQLite DB with existing `MSAccount`, `XboxGame`,
     `DigisellerListing`, and `Order` rows (`--dry-run`, zero data loss,
     repeated no-op execution, `SCHEMA_VERSION='2'`).
  3. Expiry Guard protection (`check_expiry_and_profit_guard`), `RepricerService`,
     and `BotScheduler` low-balance guard for `fulfillment_mode == "stocked"`.
  4. `/set_stock` command & `[STOCKED qty@cost]` vs `[ON-DEMAND]` badge in `/listings`.
  5. Groq OpenAI-compatible `Settings` defaults, `.env.example` secret hygiene,
     and `scripts/verify_system.py` `--probe-llm` check.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram.methods import AnswerCallbackQuery, SendMessage
from aiogram.types import Chat, InlineKeyboardMarkup, Message, Update, User
from cryptography.fernet import Fernet
from sqlalchemy import inspect, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from scripts.migrate_phase2 import (
    EXPECTED_DIGISELLER_COLUMNS,
    load_postgres_ddl_statements,
    run_phase2_migration,
)
from scripts.verify_system import probe_llm_endpoint
from src.core.config import Settings, settings
from src.core.crypto import encrypt
from src.core.schemas import CompetitorListing
from src.db.models import (
    Base,
    CompetitorPriceHistory,
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MSAccountStatus,
    Order,
    OrderStatus,
    SystemSetting,
    XboxGame,
)
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import RepricerService
from src.modules.market_scanner.scanner_service import check_expiry_and_profit_guard
from src.modules.telegram_bot.bot import ADMIN_COMMANDS, create_bot_and_dispatcher
from src.modules.telegram_bot.scheduler import BotScheduler

ADMIN_ID = 987654321
NON_ADMIN_ID = 111222333
TEST_BOT_TOKEN = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"


class RecordingBot:
    """Minimal Bot double capturing sent Telegram messages."""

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


def make_message_update(
    text_val: str,
    *,
    user_id: int = ADMIN_ID,
    update_id: int = 1,
) -> Update:
    return Update(
        update_id=update_id,
        message=Message(
            message_id=10 + update_id,
            date=1700000000,
            chat=Chat(id=user_id, type="private"),
            from_user=User(id=user_id, is_bot=False, first_name="Admin"),
            text=text_val,
        ),
    )


@pytest.fixture
async def db_setup(tmp_path: Path):
    db_path = tmp_path / "phase2_test.db"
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
    monkeypatch.setattr(settings, "DIGISELLER_SELLER_ID", 1460977)
    monkeypatch.setattr(settings, "DIGISELLER_API_KEY", "TEST_API_KEY")
    monkeypatch.setattr(settings, "DRY_RUN", True)
    monkeypatch.setattr(settings, "MIN_NET_PROFIT_USD", 3.50)
    monkeypatch.setattr(settings, "TOTAL_FEE_PCT", 0.05)
    monkeypatch.setattr(settings, "DEFAULT_FUNDING_RATE", 0.85)
    monkeypatch.setattr(settings, "SALE_EXPIRY_SHUTOFF_HOURS", 3)
    return key_bytes


# ------------------------------------------------------------------ #
#  1. ORM Schema & Model Tests                                         #
# ------------------------------------------------------------------ #


async def test_phase2_models_inventory_lot_history_and_listing_defaults(db_setup):
    now_utc = datetime.now(tz=timezone.utc)
    async with db_setup() as session:
        session.add(
            XboxGame(
                product_id="9NPHASE2TEST",
                title="Phase 2 Test Game",
                edition="Standard",
                us_list_price_usd=59.99,
                us_sale_price_usd=29.99,
                is_on_sale=True,
            )
        )
        await session.flush()

        # Default on-demand listing
        on_demand = DigisellerListing(
            digiseller_product_id=100101,
            xbox_product_id="9NPHASE2TEST",
            current_price_usd=39.99,
            is_active=True,
        )
        session.add(on_demand)
        await session.flush()

        assert on_demand.fulfillment_mode == "on_demand"
        assert on_demand.cost_basis_usd is None
        assert on_demand.inventory_lot_id is None
        assert on_demand.pinned_competitor_ids is None
        assert on_demand.excluded_competitor_ids is None
        assert on_demand.pinned_plati_id_cb is None
        assert on_demand.pinned_plati_id_c is None

        # Stocked InventoryLot
        lot = InventoryLot(
            xbox_product_id="9NPHASE2TEST",
            digiseller_product_id=100101,
            supplier_channel="wholesale_key_pool",
            quantity_total=10,
            quantity_remaining=10,
            unit_cost_usd=24.50,
            funding_rate_used=0.82,
            purchased_at=now_utc,
            notes="Wholesale test lot",
        )
        session.add(lot)
        await session.flush()

        on_demand.fulfillment_mode = "stocked"
        on_demand.cost_basis_usd = 24.50
        on_demand.inventory_lot_id = lot.id
        on_demand.pinned_competitor_ids = "[555111, 555222]"
        on_demand.excluded_competitor_ids = "[999888]"
        on_demand.pinned_plati_id_cb = 12345
        on_demand.pinned_plati_id_c = 67890

        # CompetitorPriceHistory (nullable xbox_product_id for Plati-First observation)
        hist1 = CompetitorPriceHistory(
            xbox_product_id=None,
            plati_product_id=555111,
            seller_id=42,
            seller_name="TopKeys",
            title="Phase 2 Test Game Xbox 25-Digit Key",
            edition="Standard",
            delivery_type="key_25digit",
            price_usd=34.99,
            sales_count=0,
            sales_hidden=True,
            recent_reviews_7d=4,
            in_stock=True,
            category_facet_id=67890,
            observed_at=now_utc,
        )
        session.add(hist1)
        await session.flush()
        assert hist1.id is not None
        assert hist1.xbox_product_id is None
        assert hist1.sales_hidden is True


# ------------------------------------------------------------------ #
#  2. Idempotent Phase 2 Migration Tests                               #
# ------------------------------------------------------------------ #


async def test_phase2_migration_preserves_existing_rows_and_is_idempotent(
    tmp_path: Path, configured_settings
):
    db_file = tmp_path / "legacy_phase1.db"
    db_url = f"sqlite+aiosqlite:///{db_file}"

    # Create a genuine Phase-1-only schema WITHOUT inventory_lots,
    # competitor_price_history, or the 7 new digiseller_listings columns.
    engine = create_async_engine(db_url, future=True)
    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
                CREATE TABLE ms_accounts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    email VARCHAR(254) NOT NULL UNIQUE,
                    encrypted_password TEXT NOT NULL,
                    encrypted_totp_secret TEXT NOT NULL,
                    proxy_url VARCHAR(512) NOT NULL UNIQUE,
                    balance_usd REAL NOT NULL DEFAULT 0.0,
                    funding_rate REAL NOT NULL DEFAULT 0.85,
                    gifts_sent_24h INTEGER NOT NULL DEFAULT 0,
                    gifts_sent_14d INTEGER NOT NULL DEFAULT 0,
                    last_gift_at DATETIME,
                    cooldown_until DATETIME,
                    status VARCHAR(16) NOT NULL DEFAULT 'active',
                    notes TEXT
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                CREATE TABLE xbox_games (
                    product_id VARCHAR(12) PRIMARY KEY,
                    title VARCHAR(512) NOT NULL,
                    edition VARCHAR(256),
                    us_list_price_usd REAL NOT NULL,
                    us_sale_price_usd REAL,
                    is_on_sale BOOLEAN NOT NULL DEFAULT 0,
                    sale_end_at DATETIME,
                    cover_image_url VARCHAR(1024),
                    last_checked_at DATETIME
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                CREATE TABLE digiseller_listings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    digiseller_product_id INTEGER NOT NULL UNIQUE,
                    xbox_product_id VARCHAR(12) NOT NULL REFERENCES xbox_games(product_id),
                    current_price_usd REAL NOT NULL,
                    is_active BOOLEAN NOT NULL DEFAULT 1,
                    category_id INTEGER,
                    subcategory_id INTEGER,
                    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                CREATE TABLE orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    invoice_id VARCHAR(64) NOT NULL UNIQUE,
                    unique_code VARCHAR(128) NOT NULL UNIQUE,
                    digiseller_product_id INTEGER NOT NULL,
                    xbox_product_id VARCHAR(12) NOT NULL REFERENCES xbox_games(product_id),
                    sell_price_usd REAL NOT NULL,
                    assigned_ms_account_id INTEGER REFERENCES ms_accounts(id),
                    delivered_xbox_key VARCHAR(128),
                    bonus_steam_key_id INTEGER,
                    status VARCHAR(24) NOT NULL DEFAULT 'new',
                    review_verified BOOLEAN NOT NULL DEFAULT 0,
                    error_log TEXT,
                    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
        )
        await conn.execute(
            text(
                """
                CREATE TABLE system_settings (
                    key VARCHAR(128) PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
        )

        enc_pw = encrypt("LegacyPass!1", configured_settings)
        enc_totp = encrypt('{"type":"manual"}', configured_settings)
        await conn.execute(
            text(
                "INSERT INTO ms_accounts (email, encrypted_password, encrypted_totp_secret, proxy_url, balance_usd, funding_rate, status) "
                "VALUES (:email, :pw, :totp, :proxy, 120.0, 0.80, 'active')"
            ),
            {
                "email": "legacy@outlook.com",
                "pw": enc_pw,
                "totp": enc_totp,
                "proxy": "direct://legacy@outlook.com",
            },
        )
        await conn.execute(
            text(
                "INSERT INTO xbox_games (product_id, title, edition, us_list_price_usd, us_sale_price_usd, is_on_sale) "
                "VALUES ('9NLEGACY9999', 'Legacy Game', 'Standard', 59.99, 29.99, 1)"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO digiseller_listings (digiseller_product_id, xbox_product_id, current_price_usd, is_active) "
                "VALUES (888001, '9NLEGACY9999', 36.50, 1)"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO orders (invoice_id, unique_code, digiseller_product_id, xbox_product_id, sell_price_usd, status, delivered_xbox_key) "
                "VALUES ('INV-LEG-1', 'UC-LEG-001', 888001, '9NLEGACY9999', 36.50, 'delivered', 'AAAAA-BBBBB-CCCCC-DDDDD-EEEEE')"
            )
        )
    await engine.dispose()

    # 1. Dry-run must NOT mutate the database
    dry_report = await run_phase2_migration(database_url=db_url, dry_run=True)
    assert dry_report.dialect == "sqlite"
    assert dry_report.dry_run is True
    assert dry_report.before_counts == {
        "ms_accounts": 1,
        "digiseller_listings": 1,
        "orders": 1,
        "xbox_games": 1,
    }
    assert len(dry_report.statements_planned) > 0
    assert dry_report.statements_executed == 0
    assert "inventory_lots" not in dry_report.verified_tables
    assert "fulfillment_mode" not in dry_report.verified_digiseller_columns

    # 2. First apply runs DDL, preserves all rows, and sets SCHEMA_VERSION='2'
    apply_report = await run_phase2_migration(database_url=db_url, dry_run=False)
    assert apply_report.dry_run is False
    assert apply_report.before_counts == apply_report.after_counts == {
        "ms_accounts": 1,
        "digiseller_listings": 1,
        "orders": 1,
        "xbox_games": 1,
    }
    assert apply_report.schema_version == "2"
    assert apply_report.statements_executed > 0
    assert "inventory_lots" in apply_report.verified_tables
    assert "competitor_price_history" in apply_report.verified_tables
    for col in EXPECTED_DIGISELLER_COLUMNS:
        assert col in apply_report.verified_digiseller_columns

    # Verify preserved legacy rows via ORM now
    verify_engine = create_async_engine(db_url, future=True)
    verify_maker = async_sessionmaker(
        bind=verify_engine, class_=AsyncSession, expire_on_commit=False
    )
    async with verify_maker() as session:
        listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == 888001
            )
        )
        assert listing is not None
        assert listing.fulfillment_mode == "on_demand"
        assert listing.cost_basis_usd is None
        assert listing.inventory_lot_id is None
        assert listing.current_price_usd == pytest.approx(36.50)

        order = await session.scalar(
            select(Order).where(Order.unique_code == "UC-LEG-001")
        )
        assert order is not None
        assert order.delivered_xbox_key == "AAAAA-BBBBB-CCCCC-DDDDD-EEEEE"
        assert order.status == OrderStatus.delivered.value

        schema_row = await session.get(SystemSetting, "SCHEMA_VERSION")
        assert schema_row is not None and schema_row.value == "2"

        # Also check indexes exist
        async with verify_engine.connect() as conn:
            def _get_indexes(sync_conn):
                insp = inspect(sync_conn)
                return {
                    idx["name"]
                    for idx in insp.get_indexes("competitor_price_history")
                }

            hist_indexes = await conn.run_sync(_get_indexes)
            assert "ix_comp_hist_plati_observed" in hist_indexes
            assert "ix_comp_hist_xbox_observed" in hist_indexes
    await verify_engine.dispose()

    # 3. Second execution (idempotent double-migration) must be a clean no-op
    second_report = await run_phase2_migration(database_url=db_url, dry_run=False)
    assert second_report.already_up_to_date is True
    assert second_report.statements_executed == 0
    assert second_report.before_counts == second_report.after_counts
    assert second_report.schema_version == "2"

    # 4. PostgreSQL SQL file loads cleanly with IF NOT EXISTS DDL
    pg_stmts = load_postgres_ddl_statements()
    joined_pg = "\n".join(pg_stmts)
    assert "CREATE TABLE IF NOT EXISTS inventory_lots" in joined_pg
    assert "CREATE TABLE IF NOT EXISTS competitor_price_history" in joined_pg
    for col in EXPECTED_DIGISELLER_COLUMNS:
        assert f"ADD COLUMN IF NOT EXISTS {col}" in joined_pg


# ------------------------------------------------------------------ #
#  3. Stocked Expiry Guard, Repricer & Low-Balance Protection          #
# ------------------------------------------------------------------ #


async def test_stocked_listing_skips_sale_expiry_and_uses_cost_basis(
    db_setup, configured_settings
):
    fernet_key = configured_settings
    now_utc = datetime.now(tz=timezone.utc)
    expired_at = now_utc - timedelta(hours=2)

    async with db_setup() as session:
        session.add(
            MSAccount(
                email="guard@outlook.com",
                encrypted_password=encrypt("Pw!1", fernet_key),
                encrypted_totp_secret=encrypt('{"type":"manual"}', fernet_key),
                proxy_url="direct://guard@outlook.com",
                balance_usd=0.0,  # $0 balance to also verify Low-Balance Guard skips stocked
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NONDEMAND01",
                    title="On-Demand Expiring Game",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=24.99,
                    is_on_sale=True,
                    sale_end_at=expired_at,
                ),
                XboxGame(
                    product_id="9NSTOCKED001",
                    title="Stocked Profitable Game",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=24.99,
                    is_on_sale=True,
                    sale_end_at=expired_at,
                ),
                XboxGame(
                    product_id="9NSTOCKED002",
                    title="Stocked Lot-Fallback Low-Margin Game",
                    us_list_price_usd=69.99,
                    us_sale_price_usd=24.99,
                    is_on_sale=True,
                    sale_end_at=expired_at,
                ),
            ]
        )
        await session.flush()

        lot_ok = InventoryLot(
            xbox_product_id="9NSTOCKED001",
            digiseller_product_id=710002,
            supplier_channel="xbox_us_gift",
            quantity_total=5,
            quantity_remaining=5,
            unit_cost_usd=27.65,
            purchased_at=now_utc,
        )
        lot_fallback = InventoryLot(
            xbox_product_id="9NSTOCKED002",
            digiseller_product_id=710003,
            supplier_channel="manual_stock",
            quantity_total=3,
            quantity_remaining=3,
            unit_cost_usd=27.65,
            purchased_at=now_utc,
        )
        session.add_all([lot_ok, lot_fallback])
        await session.flush()

        # 1. On-demand listing with expired Xbox sale -> MUST alert sale_expired
        session.add(
            DigisellerListing(
                digiseller_product_id=710001,
                xbox_product_id="9NONDEMAND01",
                current_price_usd=35.00,
                is_active=True,
                fulfillment_mode="on_demand",
            )
        )
        # 2. Stocked listing with cost_basis=27.65 and price=$35.00 (profit $5.60 >= $3.50)
        #    -> MUST NEVER emit sale_expired or sale_expiring_soon!
        session.add(
            DigisellerListing(
                digiseller_product_id=710002,
                xbox_product_id="9NSTOCKED001",
                current_price_usd=35.00,
                is_active=True,
                fulfillment_mode="stocked",
                cost_basis_usd=27.65,
                inventory_lot_id=lot_ok.id,
            )
        )
        # 3. Stocked listing with cost_basis=None falling back to lot.unit_cost_usd=27.65
        #    and price=$30.00 (profit = 30.00 - 27.65 - 1.50 = $0.85 < $3.50)
        #    -> emits ONLY profit_below_minimum (never sale_expired) when check_profit_floor=True
        session.add(
            DigisellerListing(
                digiseller_product_id=710003,
                xbox_product_id="9NSTOCKED002",
                current_price_usd=30.00,
                is_active=True,
                fulfillment_mode="stocked",
                cost_basis_usd=None,
                inventory_lot_id=lot_fallback.id,
            )
        )

    # Fast expiry guard (check_profit_floor=False): only on_demand #710001 triggers
    async with db_setup() as session:
        fast_alerts = await check_expiry_and_profit_guard(
            session, now=now_utc, check_profit_floor=False
        )
    assert [a.digiseller_product_id for a in fast_alerts] == [710001]
    assert fast_alerts[0].reason == "sale_expired"

    # Full expiry + margin guard (check_profit_floor=True):
    # - #710001 -> sale_expired
    # - #710002 (stocked, $35.00 vs $27.65) -> SAFE (no alert!)
    # - #710003 (stocked fallback $27.65, $30.00) -> profit_below_minimum (never sale_expired!)
    async with db_setup() as session:
        full_alerts = await check_expiry_and_profit_guard(
            session, now=now_utc, check_profit_floor=True
        )
    by_pid = {a.digiseller_product_id: a for a in full_alerts}
    assert set(by_pid.keys()) == {710001, 710003}
    assert by_pid[710001].reason == "sale_expired"
    assert by_pid[710003].reason == "profit_below_minimum"
    assert by_pid[710003].current_xbox_cost_usd == Decimal("27.65")
    assert by_pid[710003].current_net_profit_usd == Decimal("0.85")

    # RepricerService uses stocked cost_basis_usd ($27.65 -> floor $32.79) instead of live $69.99
    mock_analyzer = MagicMock(spec=PlatiAnalyzer)
    mock_analyzer.find_key_competitors = AsyncMock(
        return_value=[
            CompetitorListing(
                product_id=990001,
                title="Stocked Profitable Game Xbox Key",
                price_usd=Decimal("38.00"),
                sales_count=20,
                seller_id=555555,
            )
        ]
    )
    mock_digi = MagicMock(spec=DigisellerClient)
    mock_digi.update_prices_bulk = AsyncMock(return_value=None)
    mock_digi.set_product_active = AsyncMock(return_value=None)
    bot = RecordingBot()

    async with db_setup() as session:
        rep_res = await RepricerService().run_reprice_cycle(
            session,
            mock_analyzer,
            mock_digi,
            bot,
            digiseller_product_ids=[710002],
        )
    assert len(rep_res.outcomes) == 1
    dec = rep_res.outcomes[0].decision
    assert dec.floor_price_usd == Decimal("32.79")
    assert dec.target_price_usd == Decimal("37.98")
    assert dec.stop_loss_hit is False

    # Low-Balance Guard skips stocked listings even when MSAccount balance is $0.00
    sched = BotScheduler(
        bot,
        session_factory=db_setup,
        digiseller_client=mock_digi,
        admin_id=ADMIN_ID,
    )
    lb_summary = await sched.run_quota_reset_and_low_balance_guard(now=now_utc)
    # Only on_demand #710001 is paused for low balance; stocked #710002 & #710003 are NOT paused
    assert lb_summary["paused_product_ids"] == [710001]


# ------------------------------------------------------------------ #
#  4. /set_stock Command & /listings Badge Tests                       #
# ------------------------------------------------------------------ #


async def test_set_stock_command_and_listings_badges(
    db_setup, configured_settings
):
    assert any(cmd.command == "set_stock" for cmd in ADMIN_COMMANDS)

    fernet_key = configured_settings
    async with db_setup() as session:
        session.add(
            MSAccount(
                email="stockcmd@outlook.com",
                encrypted_password=encrypt("Pw!1", fernet_key),
                encrypted_totp_secret=encrypt('{"type":"manual"}', fernet_key),
                proxy_url="direct://stockcmd@outlook.com",
                balance_usd=200.0,
                funding_rate=0.85,
                status=MSAccountStatus.active.value,
            )
        )
        session.add_all(
            [
                XboxGame(
                    product_id="9NSTOCKCMD01",
                    title="Stocked Command Game",
                    us_list_price_usd=59.99,
                    us_sale_price_usd=29.99,
                    is_on_sale=True,
                ),
                XboxGame(
                    product_id="9NONDEMCMD02",
                    title="OnDemand Command Game",
                    us_list_price_usd=49.99,
                    us_sale_price_usd=20.00,
                    is_on_sale=True,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                DigisellerListing(
                    digiseller_product_id=6420751,
                    xbox_product_id="9NSTOCKCMD01",
                    current_price_usd=36.00,
                    is_active=True,
                ),
                DigisellerListing(
                    digiseller_product_id=6420752,
                    xbox_product_id="9NONDEMCMD02",
                    current_price_usd=26.00,
                    is_active=True,
                ),
            ]
        )

    bot = RecordingBot()
    _, dp = create_bot_and_dispatcher(
        bot=bot,  # type: ignore[arg-type]
        session_factory=db_setup,
        enable_scheduler=False,
    )

    # Non-admin blocked
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/set_stock 6420751 5 27.65", user_id=NON_ADMIN_ID, update_id=1),
    )
    assert bot.sent_messages == []

    # Invalid args / untracked listing handled cleanly
    await dp.feed_update(bot, make_message_update("/set_stock 6420751", update_id=2))  # type: ignore[arg-type]
    assert "Usage" in bot.sent_messages[-1]

    await dp.feed_update(bot, make_message_update("/set_stock 9999999 5 27.65", update_id=3))  # type: ignore[arg-type]
    assert "not tracked" in bot.sent_messages[-1]

    # Set stocked lot: qty=5, unit_cost=27.65
    # Breakeven = ceil(27.65 / 0.95) = $29.11
    # Target ($3.50 profit) = ceil((27.65 + 3.50) / 0.95) = $32.79
    await dp.feed_update(bot, make_message_update("/set_stock 6420751 5 27.65", update_id=4))  # type: ignore[arg-type]
    stock_reply = bot.sent_messages[-1]
    assert "[STOCKED 5@27.65]" in stock_reply
    assert "$29.11" in stock_reply
    assert "$32.79" in stock_reply

    async with db_setup() as session:
        listing = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == 6420751
            )
        )
        assert listing is not None
        assert listing.fulfillment_mode == "stocked"
        assert listing.cost_basis_usd == pytest.approx(27.65)
        assert listing.inventory_lot_id is not None

        lot = await session.get(InventoryLot, listing.inventory_lot_id)
        assert lot is not None
        assert lot.quantity_total == 5
        assert lot.quantity_remaining == 5
        assert lot.unit_cost_usd == pytest.approx(27.65)
        assert lot.xbox_product_id == "9NSTOCKCMD01"
        assert lot.digiseller_product_id == 6420751

    # /listings shows [STOCKED 5@27.65] for #6420751 and [ON-DEMAND] for #6420752
    await dp.feed_update(bot, make_message_update("/listings", update_id=5))  # type: ignore[arg-type]
    listings_msg = bot.sent_messages[-1]
    assert "#6420751 | Stocked Command Game (9NSTOCKCMD01) [STOCKED 5@27.65]" in listings_msg
    assert "#6420752 | OnDemand Command Game (9NONDEMCMD02) [ON-DEMAND]" in listings_msg
    assert "Floor: $32.79" in listings_msg

    # Switch back via 'on_demand'
    await dp.feed_update(
        bot,  # type: ignore[arg-type]
        make_message_update("/set_stock 6420751 0 27.65 on_demand", update_id=6),
    )
    assert "[ON-DEMAND]" in bot.sent_messages[-1]
    async with db_setup() as session:
        listing_after = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == 6420751
            )
        )
        assert listing_after is not None
        assert listing_after.fulfillment_mode == "on_demand"
        assert listing_after.cost_basis_usd is None
        assert listing_after.inventory_lot_id is None

    # Also test qty == 0 switches back to on_demand
    await dp.feed_update(bot, make_message_update("/set_stock 6420751 3 25.00", update_id=7))  # type: ignore[arg-type]
    await dp.feed_update(bot, make_message_update("/set_stock 6420751 0", update_id=8))  # type: ignore[arg-type]
    async with db_setup() as session:
        listing_zero = await session.scalar(
            select(DigisellerListing).where(
                DigisellerListing.digiseller_product_id == 6420751
            )
        )
        assert listing_zero is not None
        assert listing_zero.fulfillment_mode == "on_demand"
        assert listing_zero.cost_basis_usd is None
        assert listing_zero.inventory_lot_id is None


# ------------------------------------------------------------------ #
#  5. Groq Config & verify_system --probe-llm Tests                    #
# ------------------------------------------------------------------ #


async def test_llm_config_defaults_env_example_and_probe_llm():
    s = Settings(_env_file=None)
    assert s.LLM_API_BASE_URL == "https://api.groq.com/openai/v1"
    assert s.LLM_API_KEY == ""
    assert s.LLM_MODEL == "openai/gpt-oss-120b"

    env_example = (Path(__file__).resolve().parents[1] / ".env.example").read_text(
        encoding="utf-8"
    )
    assert "LLM_API_BASE_URL=https://api.groq.com/openai/v1" in env_example
    assert "LLM_API_KEY=" in env_example
    assert "LLM_MODEL=openai/gpt-oss-120b" in env_example
    assert "gsk_" not in env_example

    fake_secret = "gsk_super_secret_probe_token_12345"

    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert str(request.url) == "https://api.groq.com/openai/v1/chat/completions"
        assert request.headers.get("Authorization") == f"Bearer {fake_secret}"
        body = json.loads(request.content.decode("utf-8"))
        assert body["model"] == "openai/gpt-oss-120b"
        assert body["response_format"] == {"type": "json_object"}
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": '{"delivery_type":"key_25digit","is_key":true}'
                        }
                    }
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_handler)) as http:
        res_ok = await probe_llm_endpoint(
            http_client=http,
            llm_base_url="https://api.groq.com/openai/v1",
            llm_api_key=fake_secret,
            llm_model="openai/gpt-oss-120b",
        )
    assert res_ok.passed is True
    assert "HTTP 200" in res_ok.detail
    assert "valid_json=True" in res_ok.detail
    assert "latency=" in res_ok.detail
    assert fake_secret not in res_ok.detail

    # Failure redacts API key if echoed back by upstream
    def err_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            text=f"Unauthorized token {fake_secret}",
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(err_handler)) as http:
        res_err = await probe_llm_endpoint(
            http_client=http,
            llm_base_url="https://api.groq.com/openai/v1",
            llm_api_key=fake_secret,
            llm_model="openai/gpt-oss-120b",
        )
    assert res_err.passed is False
    assert "HTTP 401" in res_err.detail
    assert fake_secret not in res_err.detail
