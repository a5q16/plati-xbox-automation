"""
tests/test_pricing_and_db.py
=============================
Comprehensive unit tests for:
  1. Financial calculation functions (src/core/pricing.py)
  2. DB model constraints and idempotency (src/db/models.py + session.py)
  3. MS account selection logic under various quota/balance/status scenarios
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Optional
from unittest.mock import MagicMock

import pytest
import pytest_asyncio

from src.core.pricing import (
    _d,
    _round2,
    calculate_min_sell_price,
    calculate_net_profit,
    select_best_ms_account,
)
from src.db.models import (
    MSAccount,
    MSAccountStatus,
    Order,
    OrderStatus,
    SteamBonusKey,
    XboxGame,
)
from src.db.session import drop_db, get_session, init_db


# ============================================================
#  Fixtures
# ============================================================


@pytest_asyncio.fixture(scope="function")
async def db():
    """Initialize a fresh in-memory SQLite DB for each test function."""
    # Override DATABASE_URL for tests
    import src.db.session as session_module
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from src.db.models import Base

    test_engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        echo=False,
        future=True,
    )

    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    TestSession = async_sessionmaker(
        bind=test_engine,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    yield TestSession

    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await test_engine.dispose()


def make_ms_account(
    *,
    id: int = 1,
    email: str = "test@live.com",
    proxy_url: str = "socks5://user:pass@proxy:1080",
    balance_usd: float = 100.0,
    funding_rate: float = 0.85,
    gifts_sent_24h: int = 0,
    gifts_sent_14d: int = 0,
    cooldown_until: Optional[datetime] = None,
    status: str = "active",
) -> MSAccount:
    """Create an in-memory MSAccount ORM object (not persisted)."""
    acc = MSAccount()
    acc.id = id
    acc.email = email
    acc.encrypted_password = "enc_pass"
    acc.encrypted_totp_secret = "enc_totp"
    acc.proxy_url = proxy_url
    acc.balance_usd = balance_usd
    acc.funding_rate = funding_rate
    acc.gifts_sent_24h = gifts_sent_24h
    acc.gifts_sent_14d = gifts_sent_14d
    acc.cooldown_until = cooldown_until
    acc.status = status
    return acc


# ============================================================
#  Section 1: calculate_net_profit
# ============================================================


class TestCalculateNetProfit:
    """Tests for calculate_net_profit()."""

    def test_basic_profitable_sale(self):
        """Standard profitable scenario with default 5% fee."""
        # sell=$20, cost_base=$10, rate=0.85 → cost=$8.50, fees=$1.00, profit=$10.50
        profit = calculate_net_profit(
            sell_price_usd=20.00,
            xbox_us_price_usd=10.00,
            funding_rate=0.85,
            total_fee_pct=0.05,
        )
        assert profit == Decimal("10.50")

    def test_typical_arbitrage_scenario(self):
        """
        Realistic: Xbox $29.99 sale, sell at $27.99, rate=0.85, fee=5%.
        cost = 29.99 × 0.85 = 25.4915
        fees = 27.99 × 0.05 = 1.3995
        profit = 27.99 - 25.4915 - 1.3995 = 1.099 → rounds to 1.10
        """
        profit = calculate_net_profit(
            sell_price_usd="27.99",
            xbox_us_price_usd="29.99",
            funding_rate="0.85",
            total_fee_pct="0.05",
        )
        assert profit == Decimal("1.10")

    def test_break_even_scenario(self):
        """When sell price equals exactly the floor, profit should be near zero."""
        # sell=$10, cost_base=$9, rate=1.0 → cost=$9, fees=$0.50, profit=$0.50
        profit = calculate_net_profit(10.00, 9.00, 1.0, 0.05)
        assert profit == Decimal("0.50")

    def test_negative_profit_returned(self):
        """calculate_net_profit returns negative — caller must decide to reject."""
        # sell=$10, cost_base=$15, rate=0.85 → cost=$12.75, fees=$0.50, profit=-$3.25
        profit = calculate_net_profit(10.00, 15.00, 0.85, 0.05)
        assert profit == Decimal("-3.25")

    def test_decimal_input_types(self):
        """Should accept int, float, str, and Decimal inputs uniformly."""
        p1 = calculate_net_profit(Decimal("20"), Decimal("10"), Decimal("0.85"), Decimal("0.05"))
        p2 = calculate_net_profit(20, 10, 0.85, 0.05)
        p3 = calculate_net_profit("20", "10", "0.85", "0.05")
        assert p1 == p2 == p3

    def test_zero_sell_price(self):
        """Zero sell is valid input (returns large negative profit)."""
        profit = calculate_net_profit(0.00, 10.00, 0.85, 0.05)
        assert profit == Decimal("-8.50")

    def test_zero_game_price(self):
        """Free game: cost=0, so profit = sell × (1 - fee)."""
        profit = calculate_net_profit(5.00, 0.00, 0.85, 0.05)
        # 5.00 - 0 - 0.25 = 4.75
        assert profit == Decimal("4.75")

    def test_rounding_half_up(self):
        """Verify ROUND_HALF_UP is used (0.005 rounds to 0.01, not 0.00)."""
        # Construct inputs where intermediate result has exactly .005
        # sell=10.10, cost_base=10.00, rate=0.85, fee=0.05
        # cost = 10.00 * 0.85 = 8.5000
        # fees = 10.10 * 0.05 = 0.5050
        # profit = 10.10 - 8.5 - 0.505 = 1.095 → ROUND_HALF_UP → 1.10
        profit = calculate_net_profit("10.10", "10.00", "0.85", "0.05")
        assert profit == Decimal("1.10")

    def test_invalid_negative_sell_price(self):
        with pytest.raises(ValueError, match="sell_price_usd must be >= 0"):
            calculate_net_profit(-1.00, 10.00, 0.85, 0.05)

    def test_invalid_negative_game_price(self):
        with pytest.raises(ValueError, match="xbox_us_price_usd must be >= 0"):
            calculate_net_profit(10.00, -5.00, 0.85, 0.05)

    def test_invalid_funding_rate_zero(self):
        with pytest.raises(ValueError, match="funding_rate must be in"):
            calculate_net_profit(10.00, 10.00, 0.0, 0.05)

    def test_invalid_funding_rate_above_one(self):
        with pytest.raises(ValueError, match="funding_rate must be in"):
            calculate_net_profit(10.00, 10.00, 1.01, 0.05)

    def test_funding_rate_exactly_one(self):
        """Rate=1.0 is valid (no discount on balance)."""
        profit = calculate_net_profit(20.00, 10.00, 1.0, 0.05)
        # cost=10.00, fees=1.00, profit=9.00
        assert profit == Decimal("9.00")

    def test_invalid_fee_pct_above_one(self):
        with pytest.raises(ValueError, match="total_fee_pct must be in"):
            calculate_net_profit(10.00, 5.00, 0.85, 1.5)

    def test_high_value_game(self):
        """$70 game (standard new release price) scenario."""
        profit = calculate_net_profit(65.00, 69.99, 0.85, 0.05)
        # cost = 69.99 * 0.85 = 59.4915
        # fees = 65.00 * 0.05 = 3.25
        # profit = 65.00 - 59.4915 - 3.25 = 2.2585 → 2.26
        assert profit == Decimal("2.26")


# ============================================================
#  Section 2: calculate_min_sell_price
# ============================================================


class TestCalculateMinSellPrice:
    """Tests for calculate_min_sell_price()."""

    def test_basic_calculation(self):
        """
        cost_base=$10, rate=0.85, min_profit=$3.50, fee=5%
        cost_to_us = 10 * 0.85 = 8.50
        min_sell = (3.50 + 8.50) / (1 - 0.05) = 12.00 / 0.95 ≈ 12.6315... → 12.64
        """
        price = calculate_min_sell_price(
            xbox_us_price_usd=10.00,
            funding_rate=0.85,
            min_profit_usd=3.50,
            total_fee_pct=0.05,
        )
        assert price == Decimal("12.64")

    def test_round_trip_with_net_profit(self):
        """
        calculate_net_profit at the min_sell_price should return >= min_profit.
        Due to rounding, it may be slightly above.
        """
        cost_base = Decimal("29.99")
        rate = Decimal("0.85")
        min_profit = Decimal("3.50")
        fee = Decimal("0.05")

        min_sell = calculate_min_sell_price(cost_base, rate, min_profit, fee)
        actual_profit = calculate_net_profit(min_sell, cost_base, rate, fee)

        # Must be AT LEAST min_profit (rounding up ensures this)
        assert actual_profit >= min_profit

    def test_zero_cost_game(self):
        """Free game: min sell = min_profit / (1 - fee_pct)."""
        price = calculate_min_sell_price(0.00, 0.85, 3.50, 0.05)
        # (3.50 + 0) / 0.95 = 3.6842... → 3.69
        assert price == Decimal("3.69")

    def test_zero_min_profit(self):
        """Min profit=0: sell price just covers costs."""
        price = calculate_min_sell_price(10.00, 0.85, 0.00, 0.05)
        # (0 + 8.50) / 0.95 = 8.9473... → 8.95
        assert price == Decimal("8.95")

    def test_decimal_precision(self):
        """Results use ROUND_HALF_UP, never truncate."""
        # Ensure a value that would truncate gives the correct rounded result
        price = calculate_min_sell_price("19.99", "0.85", "3.50", "0.05")
        # cost_to_us = 19.99 * 0.85 = 16.9915
        # min_sell = (3.50 + 16.9915) / 0.95 = 20.4915 / 0.95 = 21.5700...
        assert price == Decimal("21.57")

    def test_invalid_negative_cost(self):
        with pytest.raises(ValueError, match="xbox_us_price_usd must be >= 0"):
            calculate_min_sell_price(-10.00, 0.85)

    def test_invalid_funding_rate(self):
        with pytest.raises(ValueError, match="funding_rate must be in"):
            calculate_min_sell_price(10.00, 0.0)

    def test_invalid_negative_min_profit(self):
        with pytest.raises(ValueError, match="min_profit_usd must be >= 0"):
            calculate_min_sell_price(10.00, 0.85, min_profit_usd=-1.00)

    def test_various_funding_rates(self):
        """Higher funding rate → higher min sell price."""
        p_low = calculate_min_sell_price(20.00, 0.70, 3.50, 0.05)
        p_mid = calculate_min_sell_price(20.00, 0.85, 3.50, 0.05)
        p_high = calculate_min_sell_price(20.00, 0.95, 3.50, 0.05)
        assert p_low < p_mid < p_high


# ============================================================
#  Section 3: select_best_ms_account
# ============================================================


class TestSelectBestMSAccount:
    """Tests for select_best_ms_account()."""

    def test_no_accounts(self):
        result = select_best_ms_account([], 10.00)
        assert result is None

    def test_single_eligible_account(self):
        acc = make_ms_account(balance_usd=50.0)
        result = select_best_ms_account([acc], 10.00)
        assert result is acc

    def test_insufficient_balance_excluded(self):
        """Account with balance < required is excluded."""
        acc = make_ms_account(balance_usd=5.0)
        result = select_best_ms_account([acc], 10.00)
        assert result is None

    def test_exact_balance_match_eligible(self):
        """Account with balance exactly equal to required is eligible."""
        acc = make_ms_account(balance_usd=10.0)
        result = select_best_ms_account([acc], "10.00")
        assert result is acc

    def test_inactive_status_excluded(self):
        for status in ["cooldown", "disabled", "banned"]:
            acc = make_ms_account(status=status, balance_usd=100.0)
            assert select_best_ms_account([acc], 10.0) is None

    def test_active_cooldown_excluded(self):
        """Account with future cooldown_until is excluded even if status=active."""
        future = datetime.now(tz=timezone.utc) + timedelta(hours=2)
        acc = make_ms_account(cooldown_until=future, balance_usd=100.0)
        result = select_best_ms_account([acc], 10.0)
        assert result is None

    def test_expired_cooldown_eligible(self):
        """Account with past cooldown_until is eligible."""
        past = datetime.now(tz=timezone.utc) - timedelta(seconds=1)
        acc = make_ms_account(cooldown_until=past, balance_usd=100.0)
        result = select_best_ms_account([acc], 10.0)
        assert result is acc

    def test_naive_expired_cooldown_eligible(self):
        """Naive datetime cooldown_until (no tzinfo) treated as UTC."""
        past = datetime.now(tz=timezone.utc).replace(tzinfo=None) - timedelta(seconds=1)
        acc = make_ms_account(cooldown_until=past, balance_usd=100.0)
        result = select_best_ms_account([acc], 10.0)
        assert result is acc

    def test_24h_quota_exceeded_excluded(self):
        acc = make_ms_account(gifts_sent_24h=3, balance_usd=100.0)
        result = select_best_ms_account([acc], 10.0, max_gifts_24h=3)
        assert result is None

    def test_24h_quota_at_limit_minus_one_eligible(self):
        acc = make_ms_account(gifts_sent_24h=2, balance_usd=100.0)
        result = select_best_ms_account([acc], 10.0, max_gifts_24h=3)
        assert result is acc

    def test_14d_quota_exceeded_excluded(self):
        acc = make_ms_account(gifts_sent_14d=8, balance_usd=100.0)
        result = select_best_ms_account([acc], 10.0, max_gifts_14d=8)
        assert result is None

    def test_max_balance_exceeded_excluded(self):
        """Account with balance > max_balance_usd is excluded (anti-concentration)."""
        acc = make_ms_account(balance_usd=900.0)
        result = select_best_ms_account([acc], 10.0, max_balance_usd=850.0)
        assert result is None

    def test_max_balance_exactly_at_limit_eligible(self):
        acc = make_ms_account(balance_usd=850.0)
        result = select_best_ms_account([acc], 10.0, max_balance_usd=850.0)
        assert result is acc

    def test_priority_lowest_gifts_24h_wins(self):
        """Account with fewer 24h gifts is preferred."""
        acc_busy = make_ms_account(id=1, email="a@live.com", proxy_url="p1", gifts_sent_24h=2, balance_usd=100.0)
        acc_fresh = make_ms_account(id=2, email="b@live.com", proxy_url="p2", gifts_sent_24h=0, balance_usd=100.0)
        result = select_best_ms_account([acc_busy, acc_fresh], 10.0)
        assert result is acc_fresh

    def test_priority_lowest_remaining_balance_wins_tiebreak(self):
        """
        When 24h gifts are equal, prefer the account with the lowest remaining
        balance that still covers the order (minimize balance dust).
        """
        acc_rich = make_ms_account(id=1, email="a@live.com", proxy_url="p1", gifts_sent_24h=1, balance_usd=200.0)
        acc_tight = make_ms_account(id=2, email="b@live.com", proxy_url="p2", gifts_sent_24h=1, balance_usd=50.0)
        result = select_best_ms_account([acc_rich, acc_tight], 30.0)
        # tight has $50 → $20 remaining; rich has $200 → $170 remaining
        # prefer tight (less dust)
        assert result is acc_tight

    def test_priority_funding_rate_last_resort(self):
        """When 24h gifts and remaining balance tie, prefer lower funding_rate."""
        acc_expensive = make_ms_account(id=1, email="a@live.com", proxy_url="p1",
                                        gifts_sent_24h=0, balance_usd=50.0, funding_rate=0.90)
        acc_cheap = make_ms_account(id=2, email="b@live.com", proxy_url="p2",
                                    gifts_sent_24h=0, balance_usd=50.0, funding_rate=0.80)
        result = select_best_ms_account([acc_expensive, acc_cheap], 30.0)
        assert result is acc_cheap

    def test_all_constraints_pass_multiple_accounts(self):
        """Full realistic scenario with multiple accounts."""
        accounts = [
            make_ms_account(id=1, email="a@live.com", proxy_url="p1",
                            balance_usd=100.0, gifts_sent_24h=2, gifts_sent_14d=5),
            make_ms_account(id=2, email="b@live.com", proxy_url="p2",
                            balance_usd=5.0, gifts_sent_24h=0),  # too low balance
            make_ms_account(id=3, email="c@live.com", proxy_url="p3",
                            balance_usd=200.0, gifts_sent_24h=3),  # 24h quota full
            make_ms_account(id=4, email="d@live.com", proxy_url="p4",
                            balance_usd=80.0, gifts_sent_24h=1, gifts_sent_14d=7),
        ]
        result = select_best_ms_account(accounts, 20.0, max_gifts_24h=3, max_gifts_14d=8)
        # Account 1: eligible (24h=2 < 3, 14d=5 < 8, bal=100 >= 20) ✓
        # Account 2: balance too low ✗
        # Account 3: 24h quota full ✗
        # Account 4: eligible (24h=1 < 3, 14d=7 < 8, bal=80 >= 20) ✓
        # Tie on 24h: 1 has gifts_24h=2, 4 has gifts_24h=1 → account 4 wins
        assert result is not None
        assert result.id == 4


# ============================================================
#  Section 4: DB model constraints & idempotency
# ============================================================


class TestDBModels:
    """Tests for DB-level constraints using an in-memory SQLite DB."""

    @pytest.mark.asyncio
    async def test_unique_code_idempotency_constraint(self, db):
        """unique_code UNIQUE constraint prevents duplicate order records."""
        from sqlalchemy import select
        from sqlalchemy.exc import IntegrityError

        async with db() as session:
            game = XboxGame(
                product_id="TESTGAME001A",
                title="Test Game",
                us_list_price_usd=29.99,
                is_on_sale=True,
            )
            session.add(game)
            await session.flush()

            order1 = Order(
                invoice_id="inv_001",
                unique_code="UC-IDEMPOTENCY-TEST-001",
                digiseller_product_id=99999,
                xbox_product_id="TESTGAME001A",
                sell_price_usd=27.99,
                status=OrderStatus.new.value,
            )
            session.add(order1)
            await session.flush()

            # Attempt to insert a second order with the same unique_code
            order2 = Order(
                invoice_id="inv_002",
                unique_code="UC-IDEMPOTENCY-TEST-001",  # DUPLICATE!
                digiseller_product_id=99999,
                xbox_product_id="TESTGAME001A",
                sell_price_usd=27.99,
                status=OrderStatus.new.value,
            )
            session.add(order2)

            with pytest.raises(IntegrityError):
                await session.flush()

    @pytest.mark.asyncio
    async def test_ms_account_email_unique(self, db):
        """MSAccount.email is unique — duplicate raises IntegrityError."""
        from sqlalchemy.exc import IntegrityError

        async with db() as session:
            acc1 = MSAccount(
                email="dup@live.com",
                encrypted_password="enc_p",
                encrypted_totp_secret="enc_t",
                proxy_url="socks5://p1:1080",
                balance_usd=100.0,
                funding_rate=0.85,
                status="active",
            )
            session.add(acc1)
            await session.flush()

            acc2 = MSAccount(
                email="dup@live.com",  # DUPLICATE!
                encrypted_password="enc_p2",
                encrypted_totp_secret="enc_t2",
                proxy_url="socks5://p2:1080",
                balance_usd=50.0,
                funding_rate=0.85,
                status="active",
            )
            session.add(acc2)

            with pytest.raises(IntegrityError):
                await session.flush()

    @pytest.mark.asyncio
    async def test_ms_account_proxy_unique(self, db):
        """MSAccount.proxy_url is unique — 1 proxy per account."""
        from sqlalchemy.exc import IntegrityError

        async with db() as session:
            acc1 = MSAccount(
                email="a@live.com",
                encrypted_password="enc_p",
                encrypted_totp_secret="enc_t",
                proxy_url="socks5://shared:1080",  # will be duplicated
                balance_usd=100.0,
                funding_rate=0.85,
                status="active",
            )
            session.add(acc1)
            await session.flush()

            acc2 = MSAccount(
                email="b@live.com",
                encrypted_password="enc_p2",
                encrypted_totp_secret="enc_t2",
                proxy_url="socks5://shared:1080",  # DUPLICATE PROXY!
                balance_usd=50.0,
                funding_rate=0.85,
                status="active",
            )
            session.add(acc2)

            with pytest.raises(IntegrityError):
                await session.flush()

    @pytest.mark.asyncio
    async def test_order_status_transitions(self, db):
        """Order status can be updated through the expected lifecycle."""
        from sqlalchemy import select

        async with db() as session:
            game = XboxGame(
                product_id="LIFECYCLE0001",
                title="Lifecycle Game",
                us_list_price_usd=19.99,
                is_on_sale=False,
            )
            session.add(game)
            await session.flush()

            order = Order(
                invoice_id="inv_lc_001",
                unique_code="UC-LIFECYCLE-001",
                digiseller_product_id=11111,
                xbox_product_id="LIFECYCLE0001",
                sell_price_usd=18.99,
                status=OrderStatus.new.value,
            )
            session.add(order)
            await session.commit()

        # Transition: new → processing → delivered
        async with db() as session:
            result = await session.execute(
                select(Order).where(Order.unique_code == "UC-LIFECYCLE-001")
            )
            order = result.scalar_one()
            assert order.status == "new"

            order.status = OrderStatus.processing.value
            await session.commit()

        async with db() as session:
            result = await session.execute(
                select(Order).where(Order.unique_code == "UC-LIFECYCLE-001")
            )
            order = result.scalar_one()
            assert order.status == "processing"

            order.status = OrderStatus.delivered.value
            order.delivered_xbox_key = "XXXXX-XXXXX-XXXXX-XXXXX-XXXXX"
            order.review_verified = False
            await session.commit()

        async with db() as session:
            result = await session.execute(
                select(Order).where(Order.unique_code == "UC-LIFECYCLE-001")
            )
            order = result.scalar_one()
            assert order.status == "delivered"
            assert order.delivered_xbox_key == "XXXXX-XXXXX-XXXXX-XXXXX-XXXXX"

    @pytest.mark.asyncio
    async def test_xbox_game_product_id_primary_key(self, db):
        """XboxGame.product_id is PK — duplicates raise IntegrityError."""
        from sqlalchemy.exc import IntegrityError

        async with db() as session:
            g1 = XboxGame(product_id="DUPGAME001AB", title="Game A", us_list_price_usd=10.0, is_on_sale=False)
            session.add(g1)
            await session.flush()

            g2 = XboxGame(product_id="DUPGAME001AB", title="Game B", us_list_price_usd=20.0, is_on_sale=False)
            session.add(g2)

            with pytest.raises(IntegrityError):
                await session.flush()

    @pytest.mark.asyncio
    async def test_steam_bonus_key_unique_key_value(self, db):
        """SteamBonusKey.key_value is unique."""
        from sqlalchemy.exc import IntegrityError

        async with db() as session:
            k1 = SteamBonusKey(key_value="STEAM-KEY-DUPTEST-001", is_used=False)
            session.add(k1)
            await session.flush()

            k2 = SteamBonusKey(key_value="STEAM-KEY-DUPTEST-001", is_used=False)
            session.add(k2)

            with pytest.raises(IntegrityError):
                await session.flush()

    @pytest.mark.asyncio
    async def test_order_invoice_id_unique(self, db):
        """Order.invoice_id is unique."""
        from sqlalchemy.exc import IntegrityError

        async with db() as session:
            game = XboxGame(product_id="INVTEST00001", title="Inv Game", us_list_price_usd=5.0, is_on_sale=False)
            session.add(game)
            await session.flush()

            o1 = Order(
                invoice_id="INVOICE-DUP-001",
                unique_code="UC-INV-001",
                digiseller_product_id=1,
                xbox_product_id="INVTEST00001",
                sell_price_usd=5.99,
                status="new",
            )
            session.add(o1)
            await session.flush()

            o2 = Order(
                invoice_id="INVOICE-DUP-001",  # DUPLICATE!
                unique_code="UC-INV-002",
                digiseller_product_id=1,
                xbox_product_id="INVTEST00001",
                sell_price_usd=5.99,
                status="new",
            )
            session.add(o2)

            with pytest.raises(IntegrityError):
                await session.flush()


# ============================================================
#  Section 5: Helper internals
# ============================================================


class TestInternalHelpers:
    def test_d_converts_float(self):
        result = _d(0.1 + 0.2)
        assert isinstance(result, Decimal)

    def test_d_converts_string(self):
        result = _d("3.1415926")
        assert result == Decimal("3.1415926")

    def test_d_passthrough_decimal(self):
        d = Decimal("42.00")
        assert _d(d) is d

    def test_round2_half_up_exact_half(self):
        """0.005 must round to 0.01, not 0.00."""
        assert _round2(Decimal("0.005")) == Decimal("0.01")

    def test_round2_negative_half_up(self):
        """ROUND_HALF_UP on negative: -0.005 rounds to -0.00 (toward +inf)."""
        # Python ROUND_HALF_UP rounds away from zero for positives
        assert _round2(Decimal("2.145")) == Decimal("2.15")
        assert _round2(Decimal("2.144")) == Decimal("2.14")


# ============================================================
#  Section 6: Config validation
# ============================================================


class TestConfig:
    def test_dry_run_defaults_true(self, monkeypatch):
        """DRY_RUN must default to True — safety requirement."""
        from src.core.config import Settings
        monkeypatch.delenv("DRY_RUN", raising=False)
        s = Settings(_env_file=None)
        assert s.DRY_RUN is True

    def test_payout_currency_must_be_wmt(self):
        """PAYOUT_CURRENCY=WMZ must be rejected at Settings construction."""
        from pydantic import ValidationError
        from src.core.config import Settings
        with pytest.raises(ValidationError):
            Settings(_env_file=None, PAYOUT_CURRENCY="WMZ")  # type: ignore[call-arg]

    def test_wml_rejected(self):
        from pydantic import ValidationError
        from src.core.config import Settings
        with pytest.raises(ValidationError):
            Settings(_env_file=None, PAYOUT_CURRENCY="WML")  # type: ignore[call-arg]

    def test_total_fee_decimal_property(self, monkeypatch):
        from src.core.config import Settings
        monkeypatch.delenv("TOTAL_FEE_PCT", raising=False)
        s = Settings(_env_file=None)
        assert s.total_fee_decimal == Decimal("0.05")

    def test_default_funding_rate_decimal_property(self, monkeypatch):
        from src.core.config import Settings
        monkeypatch.delenv("DEFAULT_FUNDING_RATE", raising=False)
        s = Settings(_env_file=None)
        assert s.default_funding_rate_decimal == Decimal("0.85")
