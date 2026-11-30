# CONTRACTS.md — Plati Arbitrage Platform: Module Interface Contracts

> **Purpose:** This document is the authoritative interface specification for all
> platform modules. Any module implementor MUST conform to the schemas, function
> signatures, and rules defined here. Changes require updating this file first
> and reviewing impacts on all dependents before writing code.

---

## Table of Contents

1. [Shared Conventions](#1-shared-conventions)
2. [Core Schemas (Pydantic v2)](#2-core-schemas-pydantic-v2)
3. [Module A — `market_scanner`](#3-module-a--market_scanner)
4. [Module B — `digiseller_client`](#4-module-b--digiseller_client)
5. [Module C — `telegram_bot`](#5-module-c--telegram_bot)
6. [Module D — `fulfillment_portal`](#6-module-d--fulfillment_portal)
7. [Module E — `ms_gifter_worker`](#7-module-e--ms_gifter_worker)
8. [DB Interaction Rules](#8-db-interaction-rules)
9. [Error Taxonomy](#9-error-taxonomy)
10. [DRY_RUN Enforcement](#10-dry_run-enforcement)

---

## 1. Shared Conventions

### 1.1 Money

- All **monetary values in function signatures** use `Decimal` (Python `decimal.Decimal`).
- DB columns store `REAL` (float) for catalog prices; convert to `Decimal` before any arithmetic.
- Prices are **always USD** unless a field name explicitly says otherwise.
- Rounding: **`ROUND_HALF_UP` to 2 decimal places** (`Decimal("0.01")`).
- **NEVER** pass raw `float` into pricing functions — convert via `Decimal(str(value))`.

### 1.2 Payout Currency

Payout is **strictly WebMoney Transfer (WMT)**. Any code path that would route
funds to WMZ or WML is a critical bug. The `PAYOUT_CURRENCY` setting is validated
to `"WMT"` at startup and must never be overridden.

### 1.3 Idempotency

Every order action is keyed by `unique_code` (Digiseller's unique buyer token).
Before any fulfillment step, implementors **MUST**:

```python
# Pseudo-code — always do this inside a transaction
order = await session.execute(
    select(Order).where(Order.unique_code == unique_code).with_for_update()
)
if order is None:
    raise OrderNotFoundError(unique_code)
if order.status in {OrderStatus.delivered, OrderStatus.refunded}:
    return  # idempotent no-op
```

### 1.4 DRY_RUN

Any function that causes a **real-world external side effect** (MS Store purchase,
Digiseller API write/mutation, or admin Telegram message) **MUST** check
`settings.DRY_RUN` and short-circuit with a log warning if `True`.
Internal read-only discovery and local DB staging of `pending_approval`
opportunities in `market_scanner` are permitted during `DRY_RUN=True` (see §10).

```python
from src.core.config import settings
if settings.DRY_RUN:
    logger.warning("DRY_RUN active — skipping {action}")
    return DRY_RUN_SENTINEL
```

### 1.5 Logging

Use `loguru` exclusively. No `print()` in production code paths.

```python
from loguru import logger
logger.info("Fetched game {product_id}", product_id=pid)
```

### 1.6 Async

All I/O functions are `async def`. Use `httpx.AsyncClient` for HTTP.
Use `AsyncSession` from `src.db.session.get_session()` for DB access.

---

## 2. Core Schemas (Pydantic v2)

Located in: `src/core/schemas.py` (to be created by implementors as needed).

### 2.1 `MSAccountInfo`

```python
from pydantic import BaseModel
from decimal import Decimal
from datetime import datetime
from typing import Optional

class MSAccountInfo(BaseModel):
    id: int
    email: str
    proxy_url: str
    balance_usd: Decimal
    funding_rate: Decimal
    gifts_sent_24h: int
    gifts_sent_14d: int
    cooldown_until: Optional[datetime]
    status: str  # 'active' | 'cooldown' | 'disabled' | 'banned'
```

### 2.2 `XboxGameInfo` & `XboxGameData`

```python
class XboxGameInfo(BaseModel):
    product_id: str          # 12-char MS Store ID
    title: str
    edition: Optional[str] = None
    us_list_price_usd: Decimal
    us_sale_price_usd: Optional[Decimal] = None
    is_on_sale: bool = False
    sale_end_at: Optional[datetime] = None  # UTC
    cover_image_url: Optional[str] = None


class XboxGameData(XboxGameInfo):
    is_giftable: bool = True
```

### 2.3 `DealScore`

```python
class DealScore(BaseModel):
    xbox_product_id: str
    us_sale_price_usd: Decimal
    lowest_competitor_price_usd: Decimal
    competitor_product_id: Optional[str]
    competitor_sales_count: Optional[int]
    suggested_sell_price_usd: Decimal
    expected_net_profit_usd: Decimal
    effective_funding_rate: Decimal
    is_viable: bool          # True iff expected_net_profit >= MIN_NET_PROFIT_USD
    score: float             # Composite rank score (higher = better deal)
```

### 2.4 `DigisellerProduct`, `CompetitorListing`, & `ListingPauseAlert`

```python
class DigisellerProduct(BaseModel):
    product_id: int
    name: str
    price_usd: Decimal
    category_id: int
    subcategory_id: Optional[int] = None
    is_active: bool = True
    code_count: int = 0
    sales_count: int = 0


class CompetitorListing(BaseModel):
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
```

### 2.5 `OrderFulfillmentRequest`

```python
class OrderFulfillmentRequest(BaseModel):
    unique_code: str
    invoice_id: str
    digiseller_product_id: int

    class Config:
        frozen = True  # immutable once created
```

### 2.6 `FulfillmentResult`

```python
from enum import Enum

class FulfillmentOutcome(str, Enum):
    delivered = "delivered"
    manual_fallback = "manual_fallback"
    failed = "failed"
    duplicate = "duplicate"      # unique_code already processed
    dry_run = "dry_run"          # DRY_RUN was active

class FulfillmentResult(BaseModel):
    unique_code: str
    outcome: FulfillmentOutcome
    xbox_key: Optional[str] = None      # only set when outcome == delivered
    error_detail: Optional[str] = None
```

### 2.7 `GiftTaskRequest`

```python
class GiftTaskRequest(BaseModel):
    order_id: int
    unique_code: str
    ms_account_id: int
    xbox_product_id: str
    xbox_us_price_usd: Decimal
```

### 2.8 `GiftTaskResult`

```python
class GiftTaskResult(BaseModel):
    order_id: int
    success: bool
    gift_code: Optional[str] = None     # Xbox redemption key
    error_detail: Optional[str] = None
    ms_account_id: int
```

---

## 3. Module A — `market_scanner`

**Location:** `src/modules/market_scanner/`  
**Entry point:** `src/modules/market_scanner/scanner_service.py`

### 3.1 Responsibilities

1. Poll **Xbox US Store Browse + Emerald API** (`https://www.xbox.com/en-US/games/browse` + `https://emerald.xboxservices.com/xboxcomfd/browse?locale=en-US`) and **Xbox US DisplayCatalog v7.0** (`bigIds=...&market=US&languages=en-US`), filtering out virtual currency packs, F2P titles, PC-only items, trials, and non-giftable SKUs.
2. Search and hydrate competitor listings on Plati.market via **Plati Search API + Digiseller public API** (`GET https://plati.io/api/search.ashx` + `GET https://api.digiseller.ru/api/products/{id}/data?currency=USD&lang=en-US`), strictly keeping 25-digit Xbox digital keys matching the target game & edition.
3. Evaluate deals (`DealScore`) using `calculate_net_profit` (`src/core/pricing.py`) and active `MSAccount` funding rates.
4. Upsert `XboxGame` rows, flag active `DigisellerListing`s for expiry/margin pause (`listings_to_pause`), and stage `MarketOpportunity(status='pending_approval')` records in DB.
5. Respect `SystemSetting(key='PANIC_STOP')`.

### 3.2 Class & Function Signatures

```python
# src/modules/market_scanner/xbox_catalog.py

class XboxCatalogClient:
    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        max_items_per_list: int = 200,
        batch_size: int = 20,
        max_concurrency: int = 4,
        min_delay_s: float = 0.2,
        max_retries: int = 3,
        base_backoff_s: float = 0.5,
    ) -> None: ...

    async def fetch_reco_product_ids(self, list_name: str) -> list[str]:
        """GET https://www.xbox.com/en-US/games/browse + POST https://emerald.xboxservices.com/xboxcomfd/browse"""
        ...

    async def fetch_products_by_ids(self, product_ids: Sequence[str]) -> list[XboxGameData]:
        """GET https://displaycatalog.mp.microsoft.com/v7.0/products?bigIds={ids}&market=US&languages=en-US"""
        ...

    async def fetch_deals_and_top_games(self) -> list[XboxGameData]:
        """Fetch Deal & TopPaid lists, hydrate via DisplayCatalog, return giftable paid Xbox games."""
        ...


async def fetch_deals_and_top_games(
    httpx_client: Optional[httpx.AsyncClient] = None,
    *,
    max_items_per_list: int = 200,
    min_delay_s: float = 0.2,
) -> list[XboxGameData]: ...


async def fetch_xbox_sale_games(
    product_ids: list[str] | None = None,
    *,
    httpx_client: httpx.AsyncClient,
) -> list[XboxGameInfo]: ...


async def fetch_game_sale_end_date(
    product_id: str,
    *,
    httpx_client: httpx.AsyncClient,
) -> Optional[datetime]: ...
```

```python
# src/modules/market_scanner/plati_analyzer.py

class PlatiAnalyzer:
    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        *,
        search_rows: int = 30,
        max_detail_fetches: int = 15,
        top_n: int = 5,
        max_concurrency: int = 4,
        min_delay_s: float = 0.2,
        max_retries: int = 3,
        base_backoff_s: float = 0.5,
    ) -> None: ...

    async def find_key_competitors(
        self,
        game_title: str,
        *,
        edition: Optional[str] = None,
        category_id: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> list[CompetitorListing]:
        """
        Search Plati/Digiseller via:
            GET https://plati.io/api/search.ashx?query=...&currency=USD&pagesize=50&response=json
        Hydrate candidates via:
            GET https://api.digiseller.ru/api/products/{product_id}/data?currency=USD&lang=en-US

        Real /products/{id}/data schema:
          - USD price: product.prices.default.USD / product.prices.initial.USD / product.price
          - Category:  product.category_id, product.section_id, product.breadcrumbs
          - Stats:     product.statistics.sales, refunds, good_reviews, bad_reviews
          - Seller:    product.seller.id, product.seller.name

        Filters:
          - Keep only genuine 25-digit Xbox digital keys matching target game & edition
          - Reject account activation/login, rent, shared, home, offline, P1/P2/P3,
            Argentina/Turkey/Nigeria/foreign regions, VPN activation, own seller_id
        Returns top N sorted by price_usd ASC.
        """
        ...


async def search_competitors(
    game_title: str,
    *,
    edition: Optional[str] = None,
    category_id: Optional[int] = None,
    limit: int = 5,
    httpx_client: Optional[httpx.AsyncClient] = None,
) -> list[CompetitorListing]: ...
```

```python
# src/modules/market_scanner/scanner_service.py

@dataclass
class ScanResult:
    games_scanned: int = 0
    games_upserted: int = 0
    opportunities: list[MarketOpportunity] = field(default_factory=list)
    deal_scores: list[DealScore] = field(default_factory=list)
    listings_to_pause: list[ListingPauseAlert] = field(default_factory=list)
    panic_stopped: bool = False


def score_deal(
    game: XboxGameInfo,
    competitor_price_usd: Decimal,
    competitor_product_id: Optional[str],
    competitor_sales_count: Optional[int],
    funding_rate: Decimal,
    min_profit_usd: Decimal,
    total_fee_pct: Decimal,
) -> DealScore:
    """
    Pure function. Target price = lowest_competitor_price_usd - Decimal("0.10").
    Calculates expected_net_profit_usd via src.core.pricing.calculate_net_profit().
    """
    ...


class ScannerService:
    def __init__(
        self,
        xbox_catalog: XboxCatalogClient,
        plati_analyzer: PlatiAnalyzer,
        *,
        min_competitor_sales: int = 5,
        funding_rate_strategy: Literal["conservative_max", "weighted_avg"] = "conservative_max",
    ) -> None: ...

    async def run_scan_cycle(
        self,
        session: AsyncSession,
        *,
        xbox_category_id: Optional[int] = None,
        now: Optional[datetime] = None,
    ) -> ScanResult:
        """
        1. Abort with ScanResult(panic_stopped=True) if PANIC_STOP == 'true'.
        2. Fetch Xbox US games and upsert XboxGame.
        3. Check active DigisellerListing expiry/margin -> listings_to_pause.
        4. Filter liquid Plati key competitors (total sales >= min_competitor_sales)
           and create/update MarketOpportunity(status='pending_approval') when
           expected_net_profit_usd >= MIN_NET_PROFIT_USD (skipping published /
           approved / active ignored_until).
        """
        ...


async def run_scan_cycle(
    session: AsyncSession,
    httpx_client: httpx.AsyncClient,
    xbox_category_id: Optional[int] = None,
    *,
    min_competitor_sales: int = 5,
) -> ScanResult: ...
```

### 3.3 DB Interactions (Module A)

| Operation | Model | Condition |
|-----------|-------|-----------|
| Upsert | `XboxGame` | On conflict `product_id`, update price/sale/edition fields |
| Read | `DigisellerListing` | Active listings (`is_active=True`) checked for expiry/profit guard |
| Read | `MSAccount` | Active eligible accounts for effective `funding_rate` calculation |
| Insert/Update | `MarketOpportunity` | Create or update `pending_approval`; skip `published`, `approved`, or unexpired `ignored_until` |
| Read | `SystemSetting` | Key `PANIC_STOP` — abort scan if `value == 'true'` |

---

## 4. Module B — `digiseller_client`

**Location:** `src/modules/digiseller_client/`  
**Entry point:** `src/modules/digiseller_client/client.py`

### 4.1 Responsibilities

1. Obtain and cache Digiseller API auth tokens (15-min TTL) via `POST /api/apilogin`.
2. Create `uniquefixed` products (`POST /api/product/create/uniquefixed`), configure delivery redirect form (`POST /api/product/content/update/form`), manage auto-generated `DigisellerCode` inventory (`GET`/`PUT /api/product/content/code/count`), attach preview images (`POST /api/product/preview/add/images/{product_id}`), and assign platform categories (`GET /api/dictionary/platforms/categories/{id}`, `GET /api/dictionary/platforms/subcategories/{category_id}`, `GET /api/product/platform/category/add/{product_id}/{category_id}`).
3. Toggle listing active/paused status (`POST /api/product/edit/V2/status`) and bulk-update prices (`POST /api/product/edit/prices`).
4. Fetch fast bulk product info (`POST /api/products/list2` with `base_currency=USD`) and seller sales history (`POST /api/seller-sells/v2`).
5. Read/send order chat messages (`GET`/`POST /api/debates/v2`) and verify `unique_code` payment status (`GET /api/purchases/unique-code/{unique_code}`).

### 4.2 Auth Token Caching

```python
# src/modules/digiseller_client/auth.py

class DigisellerAuth:
    """
    Thread-safe async token cache.

    Token lifetime: 900 seconds (15 minutes) per Digiseller docs.
    Refresh 60 seconds before expiry to avoid mid-request expiry.

    POST https://api.digiseller.ru/api/apilogin
    Body: {"seller_id": int, "timestamp": int, "sign": str}
    sign = SHA256(api_key + str(timestamp))
    """

    def __init__(self, seller_id: int, api_key: str) -> None: ...

    async def get_token(self, *, http: httpx.AsyncClient) -> str:
        """
        Return a valid token, refreshing if expired or absent.
        Never returns a stale token.
        """
        ...
```

### 4.3 Function Signatures

```python
# src/modules/digiseller_client/client.py

class DigisellerClient:
    def __init__(self, auth: DigisellerAuth, http: httpx.AsyncClient) -> None: ...

    async def create_uniquefixed_product(
        self,
        name: str,
        price_usd: Decimal,
        category_id: int,
        description: str,
        *,
        subcategory_id: Optional[int] = None,
        image_url: Optional[str] = None,
    ) -> int:
        """
        Create a new 'uniquefixed' (auto-generated unique code) product on Digiseller.

        POST https://api.digiseller.ru/api/product/create/uniquefixed
        Returns: digiseller_product_id (int)

        DRY_RUN: Returns 0 without making the API call.
        Raises: DigisellerAPIError on HTTP/API error.
        """
        ...

    async def get_code_count(self, product_id: int) -> int:
        """
        GET https://api.digiseller.ru/api/product/content/code/count
        Returns the configured auto-generated DigisellerCode count.
        """
        ...

    async def set_code_count(self, product_id: int, count: int) -> None:
        """
        PUT https://api.digiseller.ru/api/product/content/code/count
        Update the auto-generated DigisellerCode count (e.g. replenish stock).
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def update_delivery_form(
        self,
        product_id: int,
        redirect_url: str,
        *,
        auto_redirect: bool = True,
    ) -> None:
        """
        POST https://api.digiseller.ru/api/product/content/update/form
        Configure buyer delivery redirect URL (?uniquecode=...) on purchase.
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def add_preview_image(self, product_id: int, image_url: str) -> None:
        """
        POST https://api.digiseller.ru/api/product/preview/add/images/{product_id}
        Attach cover art preview image to a Digiseller product.
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def get_platform_categories(self, platform_id: int) -> list[dict]:
        """GET https://api.digiseller.ru/api/dictionary/platforms/categories/{id}"""
        ...

    async def get_platform_subcategories(self, category_id: int) -> list[dict]:
        """GET https://api.digiseller.ru/api/dictionary/platforms/subcategories/{category_id}"""
        ...

    async def assign_platform_category(self, product_id: int, category_id: int) -> None:
        """
        GET https://api.digiseller.ru/api/product/platform/category/add/{product_id}/{category_id}
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def set_product_active(self, product_id: int, is_active: bool) -> None:
        """
        Toggle listing visibility (pause/resume) on Plati.market.
        POST https://api.digiseller.ru/api/product/edit/V2/status
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def update_prices_bulk(self, prices_by_product: dict[int, Decimal]) -> None:
        """
        Bulk-update USD prices for one or more products.
        POST https://api.digiseller.ru/api/product/edit/prices
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def get_chat_messages(self, invoice_id: str) -> list[dict]:
        """GET https://api.digiseller.ru/api/debates/v2"""
        ...

    async def reply_to_chat(
        self,
        invoice_id: str,
        message: str,
    ) -> None:
        """
        Send a support reply to a buyer in Digiseller order chat.
        POST https://api.digiseller.ru/api/debates/v2
        DRY_RUN: logs message, no API call.
        """
        ...

    async def list_seller_sales(
        self,
        *,
        date_start: Optional[datetime] = None,
        date_finish: Optional[datetime] = None,
        page: int = 1,
        rows: int = 50,
    ) -> dict:
        """POST https://api.digiseller.ru/api/seller-sells/v2"""
        ...

    async def verify_unique_code(
        self,
        unique_code: str,
    ) -> dict:
        """
        Verify that a unique_code belongs to a paid order.

        GET https://api.digiseller.ru/api/purchases/unique-code/{unique_code}

        Returns raw API dict. Caller must check:
          - retval == 0 (success)
          - paid == 1
          - product_id matches expected listing

        Raises: DigisellerPaymentUnverifiedError if not paid.
        """
        ...

    async def get_bulk_products_info(
        self, product_ids: list[int]
    ) -> dict[int, DigisellerProduct]:
        """
        Fetch current USD prices & metadata for multiple product IDs in one call.
        POST https://api.digiseller.ru/api/products/list2  (base_currency="USD")
        Returns: {product_id: DigisellerProduct}
        """
        ...
```

### 4.4 DB Interactions (Module B)

| Operation | Model | Notes |
|-----------|-------|-------|
| Insert | `DigisellerListing` | After successful `create_uniquefixed_product` |
| Update | `DigisellerListing.is_active` | After `set_product_active` |
| Update | `DigisellerListing.current_price_usd` | After `update_prices_bulk` |
| Read | `Order` | In `verify_unique_code` to check idempotency |

---

## 5. Module C — `telegram_bot`

**Location:** `src/modules/telegram_bot/`  
**Entry point:** `src/modules/telegram_bot/bot.py`

### 5.1 Responsibilities

1. Send deal approval cards to admin.
2. Accept `/approve {opportunity_id}` and `/reject {opportunity_id}` replies.
3. Handle `/add_acc`, `/update_rate`, `/panic_stop` admin commands.
4. Forward fulfillment alerts and error notifications.

### 5.2 Command Contracts

All commands must be gated by `TELEGRAM_ADMIN_ID` check:

```python
async def guard_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Return True only if message.from_user.id == settings.TELEGRAM_ADMIN_ID."""
    ...
```

#### `/add_acc` — Register a new MS account

```
/add_acc email=foo@live.com proxy=socks5://user:pass@host:port funding_rate=0.86
```

Creates an `MSAccount` with status `active` and balance prompted separately.

**DB side effects:**
- `INSERT INTO ms_accounts (email, proxy_url, funding_rate, status, ...)`
- Validates `proxy_url` is unique; replies with error if duplicate.

#### `/update_rate` — Change funding rate for an account

```
/update_rate account_id=3 rate=0.87
```

**DB side effects:**
- `UPDATE ms_accounts SET funding_rate=0.87 WHERE id=3`

#### `/panic_stop` — Emergency halt all operations

```
/panic_stop [reason]
```

**DB side effects:**
- `INSERT OR REPLACE INTO system_settings (key, value) VALUES ('PANIC_STOP', 'true')`
- All modules must poll `SystemSetting(key='PANIC_STOP')` before any action.
- Bot replies: "⛔ PANIC STOP activated. All operations halted."

#### `/resume` — Re-enable after panic

```
/resume
```

**DB side effects:**
- `UPDATE system_settings SET value='false' WHERE key='PANIC_STOP'`

#### `/status` — System health summary

Returns:
- Number of active MS accounts + total balance
- Open orders by status
- DRY_RUN state
- PANIC_STOP state

### 5.3 Deal Approval Card Format

```python
async def send_deal_card(
    opportunity: MarketOpportunity,
    game: XboxGameInfo,
    bot,  # telegram.Bot instance
) -> None:
    """
    Send an inline-keyboard approval card to TELEGRAM_ADMIN_ID.

    Card content:
        🎮 {game.title}
        💰 MS Price: ${us_sale_price_usd} | Sell: ${suggested_sell_price_usd}
        📈 Net Profit: ${expected_net_profit_usd} | Competitor: ${lowest_plati_price}
        📊 Competitor Sales: {competitor_sales_count}
        ⏰ Sale ends: {sale_end_at or 'Unknown'}

    Buttons:
        [✅ Approve] [❌ Reject] [🔇 Ignore 24h]
    """
    ...
```

**On approval callback:**
1. Update `MarketOpportunity.status = 'approved'`
2. Call `digiseller_client.create_uniquefixed_product()`
3. Insert `DigisellerListing`
4. Update `MarketOpportunity.status = 'published'`
5. Confirm to admin.

---

## 6. Module D — `fulfillment_portal`

**Location:** `src/modules/fulfillment_portal/`  
**Entry point:** `src/modules/fulfillment_portal/main.py`

### 6.1 Responsibilities

1. Accept buyer requests at `GET /redeem?uniquecode={unique_code}`.
2. Verify payment via Digiseller API.
3. Trigger `ms_gifter_worker` and wait for key.
4. Deliver key to buyer (HTML page, bilingual RU/EN).
5. Check for positive review to issue Steam bonus key.

### 6.2 FastAPI Route Contracts

```python
# src/modules/fulfillment_portal/routes.py

@router.get("/redeem")
async def redeem_key(
    uniquecode: str = Query(..., min_length=10, max_length=128),
    session: AsyncSession = Depends(get_async_session),
) -> HTMLResponse:
    """
    Main fulfillment endpoint.

    Flow:
      1. IDEMPOTENCY CHECK: SELECT Order WHERE unique_code=uniquecode
         - If status == 'delivered': return already-delivered HTML page
         - If status == 'failed': return error page with support link
         - If not found: proceed to step 2

      2. PAYMENT VERIFY: await digiseller_client.verify_unique_code(uniquecode)
         - On failure: return "Payment not verified" page (HTTP 402)

      3. LOCK & CREATE: INSERT Order(unique_code=uniquecode, status='new')
         - On IntegrityError (race condition): re-fetch and return existing

      4. DISPATCH: await ms_gifter_worker.enqueue_gift_task(GiftTaskRequest(...))

      5. POLL (max 120s): await order reaches 'delivered' or 'failed'

      6. DELIVER: Return HTML page with xbox_key

    DRY_RUN: Returns a fake key page without real dispatch.
    """
    ...


@router.get("/bonus")
async def claim_bonus_key(
    uniquecode: str = Query(...),
    session: AsyncSession = Depends(get_async_session),
) -> HTMLResponse:
    """
    Buyer claims Steam bonus key after leaving a positive review.

    Flow:
      1. Fetch Order by unique_code (must be 'delivered')
      2. Check review_verified flag
      3. If not verified: call digiseller review check API
         - Only proceed if rating >= 4 stars
         - Set Order.review_verified = True
      4. Assign unused SteamBonusKey to this order
      5. Return key on HTML page

    Rate limit: 1 bonus key per unique_code (enforced by FK constraint).
    """
    ...


@router.get("/health")
async def health() -> dict:
    """Returns {"status": "ok", "dry_run": bool, "panic_stop": bool}"""
    ...
```

### 6.3 Delivery Page Contract

The HTML response MUST:
- Display in both **Russian and English** (tab-switcher or dual column).
- Never expose the Xbox key in page source (render via JS injection from an
  API call after user proves they are a buyer — `uniquecode` as proof).
- Include redemption instructions with MS Store deep link.

---

## 7. Module E — `ms_gifter_worker`

**Location:** `src/modules/ms_gifter_worker/`  
**Entry points:** `assisted_fulfillment.py`, `outlook_oauth.py`, `account_parser.py`

### 7.1 Responsibilities

1. Parse and bulk-import Microsoft accounts (`email|password|refresh_token|client_id[|proxy_url|balance_usd|funding_rate]` and `email|password|totp_secret[...]`), serializing credentials as JSON and encrypting with Fernet (`src/core/crypto.py`) inside `MSAccount.encrypted_totp_secret`.
2. Authenticate to Outlook via OAuth2 (`POST https://login.microsoftonline.com/consumers/oauth2/v2.0/token`) and read recent emails (last 15 minutes) via IMAP `XOAUTH2` (`outlook.office365.com:993`) or Microsoft Graph `/me/messages` fallback.
3. Extract normalized 25-character Xbox gift redemption keys (`^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){4}$`) and 4–8 digit Microsoft login security OTPs without Playwright browser automation.
4. Dispatch assisted fulfillment orders by selecting the safest `MSAccount` via `select_best_ms_account()` and sending an interactive Admin Fulfillment Card to Telegram (`TELEGRAM_ADMIN_ID`) with tap-to-copy credentials, direct Xbox Store URL, and inline controls (`pull_code`, `manual_code`, `get_otp`, `switch_acc`).
5. Atomically finalize delivery (`complete_order_delivery`) with `FOR UPDATE` locks, strict idempotency, balance/quota updates, Digiseller order chat key + RU/EN bonus delivery, and admin confirmation.

### 7.2 Function Signatures

```python
# src/modules/ms_gifter_worker/account_parser.py

def parse_account_line(
    line: str,
    *,
    default_balance_usd: float = 0.0,
    default_funding_rate: Optional[float] = None,
) -> ParsedMSAccount:
    """
    Parse bulk Outlook OAuth2 (email|password|refresh_token|client_id[|proxy|bal|rate])
    or standard TOTP (email|password|totp_secret[|proxy|bal|rate]) strings.
    """
    ...

async def bulk_import_accounts(
    session: AsyncSession,
    raw_text: str,
    *,
    key: Optional[bytes] = None,
) -> BulkImportResult:
    """
    Validate, check duplicate email/proxy_url, encrypt JSON credentials into
    MSAccount.encrypted_totp_secret, and persist new MSAccount rows.
    """
    ...
```

```python
# src/modules/ms_gifter_worker/outlook_oauth.py

class OutlookOAuthReader:
    async def fetch_latest_xbox_gift_code(
        self,
        account: MSAccount,
        expected_game_title: Optional[str] = None,
        since_utc: Optional[datetime] = None,
    ) -> Optional[str]:
        """
        Exchange refresh_token + client_id, inspect recent emails (15m window),
        and extract normalized ^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){4}$ Xbox gift key.
        DRY_RUN=True returns 'DRYRN-FAKE1-KEY23-45678-9ABCD' with no network calls.
        """
        ...

    async def fetch_latest_security_otp(
        self,
        account: MSAccount,
        since_utc: Optional[datetime] = None,
    ) -> Optional[str]:
        """
        Extract 4-8 digit Microsoft account login/security verification OTP.
        DRY_RUN=True returns simulated OTP with no network calls.
        """
        ...
```

```python
# src/modules/ms_gifter_worker/assisted_fulfillment.py

async def dispatch_assisted_order(
    session: AsyncSession,
    order_id: int,
    bot: Any,
) -> Optional[int]:
    """
    Lock Order, verify idempotency (abort if delivered/refunded) and PANIC_STOP,
    pick safest MSAccount via select_best_ms_account(), set Order.status='processing',
    and send Admin Fulfillment Card with inline action buttons:
      - pull_code:{order_id}   (polls Outlook every 10s up to 3m)
      - manual_code:{order_id} (FSM key entry + validation)
      - get_otp:{account_id}   (fetches latest Microsoft login OTP)
      - switch_acc:{order_id}  (excludes current account, picks next best, refreshes card)
    """
    ...

async def complete_order_delivery(
    session: AsyncSession,
    order_id: int,
    xbox_key: str,
    digiseller_client: Optional[DigisellerClient],
    bot: Any,
) -> bool:
    """
    Inside transaction with FOR UPDATE locks:
      1. Validate key format (^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){4}$).
      2. Enforce strict idempotency (return False if already delivered).
      3. Set Order.delivered_xbox_key = xbox_key, Order.status = 'delivered'.
      4. Update MSAccount: balance_usd -= xbox_price, gifts_sent_24h += 1,
                           gifts_sent_14d += 1, last_gift_at = now.
      5. Post key + bilingual RU/EN review bonus invitation via
         digiseller_client.reply_to_chat(invoice_id, ...).
      6. Send delivery confirmation to admin on Telegram.
    """
    ...
```

### 7.3 Credential Payload & Proxy Contract

- `MSAccount.encrypted_totp_secret` stores Fernet-encrypted JSON:
  - Outlook OAuth2: `{"type": "outlook_oauth2", "refresh_token": "...", "client_id": "..."}`
  - Standard TOTP: `{"type": "totp", "secret": "..."}` (also backwards-compatible with legacy raw secret strings).
- Each `MSAccount.proxy_url` MUST be a unique static US residential proxy (`socks5://...` or `http://...`). Never reuse a proxy across accounts.
- Admin is explicitly reminded on every fulfillment card: `"Send gift to this account's OWN email to prevent account linking."`

### 7.4 DB Interactions (Module E)

| Operation | Model | Trigger |
|-----------|-------|---------|
| Insert | `MSAccount` | Bulk `/import_accs` with duplicate email/proxy checks |
| Read + Lock | `Order`, `MSAccount` | `dispatch_assisted_order`, `switch_order_account`, `complete_order_delivery` (`FOR UPDATE`) |
| Update | `Order.assigned_ms_account_id`, `Order.status = 'processing'` | On assisted dispatch / account switch |
| Update | `MSAccount.gifts_sent_24h`, `gifts_sent_14d`, `last_gift_at`, `balance_usd` | Inside `complete_order_delivery` |
| Update | `Order.status = 'delivered'`, `delivered_xbox_key`, `error_log` | Inside `complete_order_delivery` |

---

## 8. DB Interaction Rules

### 8.1 Session Lifecycle

- Use `get_session()` context manager from `src.db.session`.
- Never share a session across async tasks (one session per coroutine).
- Always use `with_for_update()` when reading a row you intend to mutate
  (especially `Order` and `MSAccount`).

### 8.2 Quota Counter Reset

The `gifts_sent_24h` counter is a **snapshot**, not a live window.
A scheduled job (outside module scope, run via APScheduler or cron) MUST:

```python
# Reset at midnight UTC or on-read via last_gift_at delta
async def reset_24h_counters(session: AsyncSession) -> None:
    cutoff = datetime.now(tz=timezone.utc) - timedelta(hours=24)
    await session.execute(
        update(MSAccount)
        .where(MSAccount.last_gift_at < cutoff)
        .values(gifts_sent_24h=0)
    )
```

### 8.3 PANIC_STOP Check Pattern

```python
async def is_panic_stopped(session: AsyncSession) -> bool:
    result = await session.get(SystemSetting, "PANIC_STOP")
    return result is not None and result.value.lower() == "true"
```

All modules MUST call this at the start of each major action cycle.

### 8.4 Encryption

`MSAccount.encrypted_password` and `encrypted_totp_secret` are stored
as Fernet-encrypted base64 strings. The encryption key is **not** in the DB.

```python
# Contract for encryption helpers (to be implemented in src/core/crypto.py)
def encrypt(plaintext: str, key: bytes) -> str: ...
def decrypt(ciphertext: str, key: bytes) -> str: ...
```

The key is loaded from env var `ENCRYPTION_KEY` (32-byte base64-encoded).

---

## 9. Error Taxonomy

All custom exceptions inherit from `PlatiBotError`:

```python
# src/core/exceptions.py

class PlatiBotError(Exception):
    """Base class for all platform errors."""

class DigisellerAPIError(PlatiBotError):
    """Digiseller API returned an error code."""
    def __init__(self, code: int, message: str): ...

class DigisellerPaymentUnverifiedError(PlatiBotError):
    """unique_code payment not confirmed."""

class OrderNotFoundError(PlatiBotError):
    """unique_code not found in DB."""

class OrderAlreadyProcessedError(PlatiBotError):
    """Order is already in a terminal state (delivered/refunded)."""

class MSLoginError(PlatiBotError):
    """Failed to log in to Microsoft account."""

class MSPriceChangedError(PlatiBotError):
    """MS Store price changed between scan and purchase."""

class MSKeyExtractionError(PlatiBotError):
    """Could not extract gift key from confirmation page."""

class MSDryRunGuard(PlatiBotError):
    """Raised to prevent actual purchase when DRY_RUN=True."""

class NoEligibleAccountError(PlatiBotError):
    """No MSAccount passes eligibility criteria for this order."""

class PanicStopError(PlatiBotError):
    """PANIC_STOP system setting is active."""
```

---

## 10. DRY_RUN Enforcement

| Module | Behavior when `DRY_RUN=True` |
|--------|------------------------------|
| `market_scanner` | **Permitted:** read-only Xbox/Plati API scanning & staging `pending_approval` rows in local DB (`XboxGame`, `MarketOpportunity`). **Blocked:** any external listing creation/pausing. |
| `digiseller_client` | **Blocked:** all external write mutations (`create_uniquefixed_product`, `set_code_count`, `update_delivery_form`, `add_preview_image`, `assign_platform_category`, `set_product_active`, `update_prices_bulk`, `reply_to_chat`). |
| `telegram_bot` | **Blocked:** sending live messages/cards to `TELEGRAM_ADMIN_ID` (logs payload instead). |
| `fulfillment_portal` | **Blocked:** dispatching real `GiftTaskRequest` orders (returns simulated dry-run fulfillment page). |
| `ms_gifter_worker` | **Blocked:** Playwright browser launch, MS Store purchase, and real key extraction (returns `DRY-RUN-FAKE-KEY-{order_id}`). |

> [!CAUTION]
> Never set `DRY_RUN=false` in production without end-to-end verification of:
> 1. At least one test order processed successfully in DRY_RUN mode
> 2. MS account balances are funded
> 3. Digiseller listing is live with real code inventory
> 4. Admin Telegram notifications confirmed working
> 5. `PANIC_STOP` functionality tested and confirmed operable
