"""
src/core/schemas.py
===================
Pydantic v2 data contracts shared across platform modules (CONTRACTS.md §2).
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict


class MSAccountInfo(BaseModel):
    """Serializable view of an MSAccount row."""

    id: int
    email: str
    proxy_url: str
    balance_usd: Decimal
    funding_rate: Decimal
    gifts_sent_24h: int
    gifts_sent_14d: int
    cooldown_until: Optional[datetime] = None
    status: str  # 'active' | 'cooldown' | 'disabled' | 'banned'


class XboxGameInfo(BaseModel):
    """Canonical Xbox US Store product snapshot (CONTRACTS.md §2.2)."""

    product_id: str  # 12-char MS Store ID
    title: str
    edition: Optional[str] = None
    us_list_price_usd: Decimal
    us_sale_price_usd: Optional[Decimal] = None
    is_on_sale: bool = False
    sale_end_at: Optional[datetime] = None  # UTC
    cover_image_url: Optional[str] = None


class XboxGameData(XboxGameInfo):
    """
    Extended Xbox Store game snapshot returned by xbox_catalog.py.
    Subclasses XboxGameInfo so it satisfies both CONTRACTS.md and Module A.
    """

    is_giftable: bool = True


class DealScore(BaseModel):
    """Scored arbitrage evaluation for a single Xbox game (CONTRACTS.md §2.3)."""

    xbox_product_id: str
    us_sale_price_usd: Decimal
    lowest_competitor_price_usd: Decimal
    competitor_product_id: Optional[str] = None
    competitor_sales_count: Optional[int] = None
    suggested_sell_price_usd: Decimal
    expected_net_profit_usd: Decimal
    effective_funding_rate: Decimal
    is_viable: bool  # True iff expected_net_profit_usd >= MIN_NET_PROFIT_USD
    score: float  # Composite rank score (higher = better deal)


class DigisellerProduct(BaseModel):
    """Digiseller listing representation (CONTRACTS.md §2.4)."""

    product_id: int
    name: str
    price_usd: Decimal
    category_id: int
    subcategory_id: Optional[int] = None
    is_active: bool = True
    code_count: int = 0
    sales_count: int = 0


class CompetitorListing(BaseModel):
    """Filtered valid 25-digit Xbox digital key competitor from Plati/Digiseller."""

    product_id: int
    title: str
    price_usd: Decimal
    sales_count: int = 0
    positive_reviews: int = 0
    seller_name: str = ""
    seller_id: Optional[int] = None
    category_id: Optional[int] = None
    section_id: Optional[int] = None
    edition: Optional[str] = None


class ListingPauseAlert(BaseModel):
    """Urgent alert indicating an active DigisellerListing must be paused."""

    listing_id: int
    digiseller_product_id: int
    xbox_product_id: str
    title: str
    reason: str  # 'sale_expiring_soon' | 'sale_expired' | 'profit_below_minimum'
    detail: str
    current_listing_price_usd: Decimal
    current_xbox_cost_usd: Decimal
    current_net_profit_usd: Decimal
    sale_end_at: Optional[datetime] = None


class OrderFulfillmentRequest(BaseModel):
    """Immutable fulfillment request keyed by unique_code (CONTRACTS.md §2.5)."""

    model_config = ConfigDict(frozen=True)

    unique_code: str
    invoice_id: str
    digiseller_product_id: int


class FulfillmentOutcome(str, Enum):
    delivered = "delivered"
    manual_fallback = "manual_fallback"
    failed = "failed"
    duplicate = "duplicate"
    dry_run = "dry_run"


class FulfillmentResult(BaseModel):
    """Outcome of fulfillment portal dispatch (CONTRACTS.md §2.6)."""

    unique_code: str
    outcome: FulfillmentOutcome
    xbox_key: Optional[str] = None
    error_detail: Optional[str] = None


class GiftTaskRequest(BaseModel):
    """Payload dispatched to Playwright MS gifter worker (CONTRACTS.md §2.7)."""

    order_id: int
    unique_code: str
    ms_account_id: int
    xbox_product_id: str
    xbox_us_price_usd: Decimal


class GiftTaskResult(BaseModel):
    """Result returned by Playwright MS gifter worker (CONTRACTS.md §2.8)."""

    order_id: int
    success: bool
    gift_code: Optional[str] = None
    error_detail: Optional[str] = None
    ms_account_id: int
