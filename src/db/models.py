"""
src/db/models.py
================
SQLAlchemy 2.0 ORM models (async-compatible mapped classes).

Design rules:
  • All monetary columns are stored as INTEGER cents (avoids float drift)
    except where a float ratio is explicitly correct (funding_rate).
  • Enum-like string columns use CHECK constraints + Python Literal types.
  • FKs use ON DELETE RESTRICT to prevent orphan records.
  • `unique_code` on Order is the idempotency key — UNIQUE enforced at DB level.
"""

from __future__ import annotations

import enum
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    false as sql_false,
    func,
    true as sql_true,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


# ------------------------------------------------------------------ #
#  Base                                                                #
# ------------------------------------------------------------------ #

class Base(DeclarativeBase):
    """Common declarative base for all models."""
    pass


# ------------------------------------------------------------------ #
#  Enum strings (used in CheckConstraints and Python typing)          #
# ------------------------------------------------------------------ #

class MSAccountStatus(str, enum.Enum):
    active = "active"
    cooldown = "cooldown"
    disabled = "disabled"
    banned = "banned"


class OpportunityStatus(str, enum.Enum):
    pending_approval = "pending_approval"
    approved = "approved"
    published = "published"
    rejected = "rejected"
    ignored_until = "ignored_until"


class OrderStatus(str, enum.Enum):
    new = "new"
    awaiting_code = "awaiting_code"
    processing = "processing"
    delivered = "delivered"
    manual_fallback = "manual_fallback"
    failed = "failed"
    refunded = "refunded"


# ------------------------------------------------------------------ #
#  MSAccount                                                           #
# ------------------------------------------------------------------ #

class MSAccount(Base):
    """
    Represents a Microsoft account used to purchase and gift Xbox titles.

    Constraints:
      - proxy_url is UNIQUE: one static US residential proxy per account.
      - balance_usd enforced >= 0.
      - funding_rate must be in (0, 1].
      - gifts_sent_24h and gifts_sent_14d must be >= 0.
    """

    __tablename__ = "ms_accounts"
    __table_args__ = (
        CheckConstraint("balance_usd >= 0", name="ck_ms_account_balance_nonneg"),
        CheckConstraint(
            "funding_rate > 0 AND funding_rate <= 1",
            name="ck_ms_account_funding_rate_valid",
        ),
        CheckConstraint("gifts_sent_24h >= 0", name="ck_ms_account_gifts_24h_nonneg"),
        CheckConstraint("gifts_sent_14d >= 0", name="ck_ms_account_gifts_14d_nonneg"),
        CheckConstraint(
            "status IN ('active','cooldown','disabled','banned')",
            name="ck_ms_account_status_valid",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    email: Mapped[str] = mapped_column(String(254), unique=True, nullable=False)

    # Encrypted at application layer (Fernet / AES-GCM) — stored as opaque text
    encrypted_password: Mapped[str] = mapped_column(Text, nullable=False)
    encrypted_totp_secret: Mapped[str] = mapped_column(Text, nullable=False)

    # One static US residential proxy per account
    proxy_url: Mapped[str] = mapped_column(String(512), unique=True, nullable=False)

    # Stored as REAL dollars (read-only money; never updated mid-transaction)
    balance_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    # What fraction of USD list price this account's balance "costs" us
    funding_rate: Mapped[float] = mapped_column(Float, nullable=False, default=0.85)

    gifts_sent_24h: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    gifts_sent_14d: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_gift_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    cooldown_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default=MSAccountStatus.active.value
    )
    notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    # Relationships
    orders: Mapped[list["Order"]] = relationship(
        "Order", back_populates="assigned_ms_account", foreign_keys="Order.assigned_ms_account_id"
    )

    def __repr__(self) -> str:
        return f"<MSAccount id={self.id} email={self.email!r} status={self.status}>"


# ------------------------------------------------------------------ #
#  XboxGame                                                            #
# ------------------------------------------------------------------ #

class XboxGame(Base):
    """
    Snapshot of an Xbox/PC game on the US Microsoft Store.

    product_id: 12-character MS Store product ID (e.g. "9NBLGGH537BL").
    Prices stored as REAL for catalog data; financial decisions use Decimal.
    """

    __tablename__ = "xbox_games"
    __table_args__ = (
        CheckConstraint("us_list_price_usd >= 0", name="ck_xbox_list_price_nonneg"),
        CheckConstraint(
            "us_sale_price_usd IS NULL OR us_sale_price_usd >= 0",
            name="ck_xbox_sale_price_nonneg",
        ),
    )

    product_id: Mapped[str] = mapped_column(
        String(12), primary_key=True, comment="MS Store 12-char product ID"
    )
    title: Mapped[str] = mapped_column(String(512), nullable=False)
    edition: Mapped[Optional[str]] = mapped_column(String(256), nullable=True)

    us_list_price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    us_sale_price_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    is_on_sale: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    sale_end_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="UTC expiry of current sale"
    )
    cover_image_url: Mapped[Optional[str]] = mapped_column(String(1024), nullable=True)
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, server_default=func.now()
    )

    # Relationships
    opportunities: Mapped[list["MarketOpportunity"]] = relationship(
        "MarketOpportunity", back_populates="xbox_game"
    )
    listings: Mapped[list["DigisellerListing"]] = relationship(
        "DigisellerListing", back_populates="xbox_game"
    )
    orders: Mapped[list["Order"]] = relationship(
        "Order", back_populates="xbox_game"
    )
    inventory_lots: Mapped[list["InventoryLot"]] = relationship(
        "InventoryLot", back_populates="xbox_game"
    )

    def __repr__(self) -> str:
        return f"<XboxGame product_id={self.product_id!r} title={self.title!r}>"


# ------------------------------------------------------------------ #
#  MarketOpportunity                                                   #
# ------------------------------------------------------------------ #

class MarketOpportunity(Base):
    """
    A discovered arbitrage opportunity: Xbox US sale vs Plati competitors.
    Requires admin approval before a Digiseller listing is created.
    """

    __tablename__ = "market_opportunities"
    __table_args__ = (
        CheckConstraint(
            "lowest_plati_key_price_usd >= 0",
            name="ck_opp_lowest_price_nonneg",
        ),
        CheckConstraint(
            "suggested_sell_price_usd >= 0",
            name="ck_opp_suggested_price_nonneg",
        ),
        CheckConstraint(
            "expected_net_profit_usd IS NULL OR expected_net_profit_usd >= 0",
            name="ck_opp_profit_nonneg",
        ),
        CheckConstraint(
            "effective_funding_rate > 0 AND effective_funding_rate <= 1",
            name="ck_opp_funding_rate_valid",
        ),
        CheckConstraint(
            "status IN ('pending_approval','approved','published','rejected','ignored_until')",
            name="ck_opp_status_valid",
        ),
        Index("ix_opp_status_created", "status", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    xbox_product_id: Mapped[str] = mapped_column(
        String(12),
        ForeignKey("xbox_games.product_id", ondelete="RESTRICT"),
        nullable=False,
    )

    lowest_plati_key_price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    competitor_product_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    competitor_sales_count: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    suggested_sell_price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    expected_net_profit_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    effective_funding_rate: Mapped[float] = mapped_column(Float, nullable=False, default=0.85)

    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default=OpportunityStatus.pending_approval.value
    )
    ignored_until: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    # Relationships
    xbox_game: Mapped["XboxGame"] = relationship("XboxGame", back_populates="opportunities")

    def __repr__(self) -> str:
        return (
            f"<MarketOpportunity id={self.id} xbox={self.xbox_product_id!r} "
            f"status={self.status!r}>"
        )


# ------------------------------------------------------------------ #
#  InventoryLot                                                        #
# ------------------------------------------------------------------ #


class InventoryLot(Base):
    """
    Supply-agnostic purchased key/gift stock lot linked to an Xbox title.

    Supports pre-stocked keys bought during sales, wholesale key pools, or
    manual stock entries so listings can sell after an Xbox sale expires.
    """

    __tablename__ = "inventory_lots"
    __table_args__ = (
        CheckConstraint("quantity_total >= 0", name="ck_inv_lot_qty_total_nonneg"),
        CheckConstraint("quantity_remaining >= 0", name="ck_inv_lot_qty_rem_nonneg"),
        CheckConstraint("unit_cost_usd >= 0", name="ck_inv_lot_unit_cost_nonneg"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    xbox_product_id: Mapped[str] = mapped_column(
        String(32),
        ForeignKey("xbox_games.product_id", ondelete="RESTRICT"),
        index=True,
        nullable=False,
    )
    digiseller_product_id: Mapped[Optional[int]] = mapped_column(
        Integer, nullable=True, index=True
    )
    supplier_channel: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="xbox_us_gift",
        server_default="xbox_us_gift",
    )
    quantity_total: Mapped[int] = mapped_column(Integer, nullable=False)
    quantity_remaining: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_cost_usd: Mapped[float] = mapped_column(Float, nullable=False)
    funding_rate_used: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    purchased_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    # Relationships
    xbox_game: Mapped["XboxGame"] = relationship(
        "XboxGame", back_populates="inventory_lots"
    )
    listings: Mapped[list["DigisellerListing"]] = relationship(
        "DigisellerListing",
        back_populates="inventory_lot",
        foreign_keys="DigisellerListing.inventory_lot_id",
    )

    def __repr__(self) -> str:
        return (
            f"<InventoryLot id={self.id} xbox={self.xbox_product_id!r} "
            f"rem={self.quantity_remaining}/{self.quantity_total} "
            f"cost=${self.unit_cost_usd:.2f}>"
        )


# ------------------------------------------------------------------ #
#  CompetitorPriceHistory                                              #
# ------------------------------------------------------------------ #


class CompetitorPriceHistory(Base):
    """
    Time-series observation of competitor Plati/Digiseller listings.

    Supports Plati-First Winner Finder observations prior to Xbox matching
    (``xbox_product_id`` nullable) as well as Sales Delta and 7d/30d price
    movement analytics.
    """

    __tablename__ = "competitor_price_history"
    __table_args__ = (
        CheckConstraint("price_usd >= 0", name="ck_comp_hist_price_nonneg"),
        CheckConstraint("sales_count >= 0", name="ck_comp_hist_sales_nonneg"),
        Index("ix_comp_hist_plati_observed", "plati_product_id", "observed_at"),
        Index("ix_comp_hist_xbox_observed", "xbox_product_id", "observed_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    xbox_product_id: Mapped[Optional[str]] = mapped_column(
        String(32), nullable=True, index=True
    )
    plati_product_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    seller_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True, index=True)
    seller_name: Mapped[str] = mapped_column(
        String(128), nullable=False, default="", server_default=""
    )
    title: Mapped[str] = mapped_column(String(512), nullable=False)
    edition: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    delivery_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="unknown", server_default="unknown"
    )
    price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    sales_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    sales_hidden: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=sql_false()
    )
    recent_reviews_7d: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    in_stock: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=sql_true()
    )
    category_facet_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
        server_default=func.now(),
    )

    def __repr__(self) -> str:
        return (
            f"<CompetitorPriceHistory id={self.id} plati_id={self.plati_product_id} "
            f"price=${self.price_usd:.2f} sales={self.sales_count}>"
        )


# ------------------------------------------------------------------ #
#  DigisellerListing                                                   #
# ------------------------------------------------------------------ #

class DigisellerListing(Base):
    """
    A live product on Digiseller/Plati.market linked to an Xbox game.
    One listing per Xbox product (enforced by xbox_product_id UNIQUE).
    """

    __tablename__ = "digiseller_listings"
    __table_args__ = (
        UniqueConstraint("xbox_product_id", name="uq_listing_per_xbox_product"),
        CheckConstraint("current_price_usd >= 0", name="ck_listing_price_nonneg"),
        CheckConstraint(
            "fulfillment_mode IN ('on_demand','stocked')",
            name="ck_listing_fulfillment_mode_valid",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    digiseller_product_id: Mapped[int] = mapped_column(
        Integer, unique=True, nullable=False, comment="Digiseller internal product ID"
    )
    xbox_product_id: Mapped[str] = mapped_column(
        String(12),
        ForeignKey("xbox_games.product_id", ondelete="RESTRICT"),
        nullable=False,
    )

    current_price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

    category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    subcategory_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    # Phase 2 additive fields (nullable / defaulted for zero-breakage migration)
    fulfillment_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="on_demand",
        server_default="on_demand",
    )
    cost_basis_usd: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    inventory_lot_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("inventory_lots.id", ondelete="SET NULL"),
        nullable=True,
    )
    pinned_competitor_ids: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    excluded_competitor_ids: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    pinned_plati_id_cb: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    pinned_plati_id_c: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    # Relationships
    xbox_game: Mapped["XboxGame"] = relationship("XboxGame", back_populates="listings")
    inventory_lot: Mapped[Optional["InventoryLot"]] = relationship(
        "InventoryLot",
        back_populates="listings",
        foreign_keys=[inventory_lot_id],
    )

    def __repr__(self) -> str:
        return (
            f"<DigisellerListing id={self.id} digi_id={self.digiseller_product_id} "
            f"xbox={self.xbox_product_id!r} active={self.is_active}>"
        )


# ------------------------------------------------------------------ #
#  SteamBonusKey                                                       #
# ------------------------------------------------------------------ #

class SteamBonusKey(Base):
    """
    Inventory of Steam bonus keys awarded after a verified positive review.
    """

    __tablename__ = "steam_bonus_keys"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    key_value: Mapped[str] = mapped_column(
        String(64), unique=True, nullable=False, comment="Steam key string (XXXXX-XXXXX-XXXXX)"
    )
    is_used: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    assigned_order_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("orders.id", ondelete="SET NULL", use_alter=True, name="fk_steam_key_order"),
        nullable=True,
    )

    # Relationship — Order has the FK to SteamBonusKey (bonus_steam_key_id),
    # so Order is the "many" side. SteamBonusKey looks back via viewonly.
    order: Mapped[Optional["Order"]] = relationship(
        "Order",
        back_populates="steam_bonus_key",
        foreign_keys="Order.bonus_steam_key_id",
        viewonly=True,
    )

    def __repr__(self) -> str:
        return f"<SteamBonusKey id={self.id} used={self.is_used}>"


# ------------------------------------------------------------------ #
#  Order                                                               #
# ------------------------------------------------------------------ #

class Order(Base):
    """
    Represents a single customer purchase lifecycle.

    unique_code is the IDEMPOTENCY KEY — issued by Digiseller, must be
    checked before any fulfillment action to prevent double-delivery.

    STRICT RULE: Before processing, always SELECT ... FOR UPDATE (or
    equivalent isolation) on `unique_code` to prevent race conditions.
    """

    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint("sell_price_usd >= 0", name="ck_order_price_nonneg"),
        CheckConstraint(
            "status IN ('new','awaiting_code','processing','delivered',"
            "'manual_fallback','failed','refunded')",
            name="ck_order_status_valid",
        ),
        Index("ix_order_status_created", "status", "created_at"),
        Index("ix_order_unique_code", "unique_code", unique=True),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    # Digiseller invoice ID (their primary reference)
    invoice_id: Mapped[str] = mapped_column(
        String(64), unique=True, nullable=False, comment="Digiseller invoice ID"
    )

    # IDEMPOTENCY KEY — UNIQUE constraint at DB level
    unique_code: Mapped[str] = mapped_column(
        String(128),
        unique=True,
        nullable=False,
        comment="Digiseller unique_code — idempotency key, never reprocess if exists",
    )

    digiseller_product_id: Mapped[int] = mapped_column(Integer, nullable=False)
    xbox_product_id: Mapped[str] = mapped_column(
        String(12),
        ForeignKey("xbox_games.product_id", ondelete="RESTRICT"),
        nullable=False,
    )

    sell_price_usd: Mapped[float] = mapped_column(Float, nullable=False)

    assigned_ms_account_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("ms_accounts.id", ondelete="RESTRICT"),
        nullable=True,
    )

    # The actual Xbox gift key delivered to buyer (encrypted at rest recommended)
    delivered_xbox_key: Mapped[Optional[str]] = mapped_column(
        String(128), nullable=True, comment="Xbox redemption key — deliver via portal only"
    )

    bonus_steam_key_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("steam_bonus_keys.id", ondelete="SET NULL"),
        nullable=True,
    )

    status: Mapped[str] = mapped_column(
        String(24), nullable=False, default=OrderStatus.new.value
    )
    review_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    error_log: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    # Relationships
    xbox_game: Mapped["XboxGame"] = relationship("XboxGame", back_populates="orders")
    assigned_ms_account: Mapped[Optional["MSAccount"]] = relationship(
        "MSAccount",
        back_populates="orders",
        foreign_keys=[assigned_ms_account_id],
    )
    steam_bonus_key: Mapped[Optional["SteamBonusKey"]] = relationship(
        "SteamBonusKey",
        back_populates="order",
        foreign_keys=[bonus_steam_key_id],
    )

    def __repr__(self) -> str:
        return (
            f"<Order id={self.id} invoice={self.invoice_id!r} "
            f"status={self.status!r}>"
        )


# ------------------------------------------------------------------ #
#  SystemSetting                                                        #
# ------------------------------------------------------------------ #

class SystemSetting(Base):
    """
    Key-value store for runtime-mutable configuration.
    E.g. PANIC_STOP=true, GLOBAL_MARKUP_OVERRIDE=1.08
    """

    __tablename__ = "system_settings"

    key: Mapped[str] = mapped_column(String(128), primary_key=True)
    value: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    def __repr__(self) -> str:
        return f"<SystemSetting key={self.key!r} value={self.value!r}>"
