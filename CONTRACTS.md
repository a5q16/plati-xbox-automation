# CONTRACTS.md — Plati Arbitrage Platform: Module Interface Contracts

> **Purpose:** This document is the authoritative interface specification for all
> platform modules. Any module implementor MUST conform to the schemas, function
> signatures, and rules defined here. Changes require updating this file first
> and reviewing impacts on all dependents before writing code.
>
> **Hybrid Deployment Architecture:**
> - **Vercel (`src/main.py`, `vercel.json` `maxDuration=60`)**: Runs Telegram Webhook (`POST /api/telegram/webhook`), FastAPI Fulfillment Portal (`/redeem`, `/bonus`, `/api/order-status`, `/api/claim-bonus`), and `/api/cron/fast` (`RepricerService` + `check_expiry_and_profit_guard()`).
> - **Supabase PostgreSQL (`src/db/session.py`)**: Shared cloud database across Vercel and Local PC.
> - **Local Windows PC (`scripts/local_scan.py`)**: Runs heavy Xbox US + Plati.market scanning without 60s serverless timeouts and pushes Telegram Deal Cards directly without Bot polling (`/scan` on `VERCEL=1` redirects to `scripts/local_scan.py`).
>
> **LOCKED CORE MODULES:** `src/core/pricing.py` remains **LOCKED — DO NOT MODIFY**. (`src/db/models.py` was unlocked in Phase 2 for additive tables/columns and remains unchanged in Phase 3 & Phase 4; `handlers.py` sub-router refactoring remains intentionally deferred until post-Pilot.)
> **IMPLEMENTED SEARCH ENGINE:** [RESEARCH_SEARCH_ENGINE.md](RESEARCH_SEARCH_ENGINE.md) (`Status: IMPLEMENTED`) documents the Option C Hybrid search architecture (`suggest.ashx` + `/games/product/{id_cb}` + `block_goods_category_2.asp` + Cataloguer `37799-80935` + `list2` + paced `/data`) and `SystemSetting("PLATI_COMP_CACHE:{xbox_product_id}")` caching powering Vercel's fast Repricer.
> **ROADMAP:** **Phase 4 Code Complete — Ready for Pilot Cutover** (`Fail-Closed Pinned Repricer, Stocked Lot Accounting & Pilot Cutover Readiness`) — see §11 and [PROGRESS.md](PROGRESS.md) for Phases 1–4.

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

1. Poll **Xbox US Store Browse + Emerald API** (`https://www.xbox.com/en-US/games/browse` + `https://emerald.xboxservices.com/xboxcomfd/browse?locale=en-US`) and **Xbox US DisplayCatalog v7.0** (`bigIds=...&market=US&languages=en-US`), plus on-demand `search_xbox_product_by_title()` via Xbox US autosuggest, filtering out virtual currency packs, F2P titles, PC-only items, trials, and non-giftable SKUs. Also caches catalog refresh freshness via `SystemSetting('XBOX_CATALOG_REFRESHED_AT')`.
2. Search and hydrate competitor listings on Plati.market via **Option C Hybrid Pipeline** (`plati.market/api/suggest.ashx` + `/games/product/{ID_CB}` `#cat_selector` `Xbox Code` facets + `/asp/block_goods_category_2.asp` + parallel `api.digiseller.com/api/cataloguer/front/products` `37799-80935`, batch pre-hydrated via `POST /api/products/list2` and pace-verified via `GET /api/products/{id}/data` with `options` inspection), keeping genuine 25-digit Xbox digital keys (including region/VPN keys) matching target game & edition.
3. Evaluate deals (`DealScore`) using `calculate_net_profit` (`src/core/pricing.py`), `max(0, sales_count)` hidden-sales liquidity normalization, and active `MSAccount` funding rates; persist `SystemSetting('PLATI_COMP_CACHE:{xbox_product_id}')`, check expiry/margin (`check_expiry_and_profit_guard`), and run fast competitive repricing via `RepricerService`.
4. Coordinate multi-environment execution via self-healing DB lease `SystemSetting('SCAN_LOCK_UNTIL')`: full catalog scans run on Local Windows PC (`scripts/local_scan.py`), while Vercel `/api/cron/fast` runs `RepricerService` + expiry guard in `< 15s`.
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
        search_rows: int = 80,
        max_detail_fetches: int = 12,
        early_exit_target: int = 5,
        prehydrate_limit: int = 24,
        top_n: int = 5,
        max_concurrency: int = 3,
        min_delay_s: float = 0.25,
        max_retries: int = 2,
        base_backoff_s: float = 0.5,
        timeout_s: float = 10.0,
    ) -> None: ...

    async def find_key_competitors(
        self,
        game_title: str,
        *,
        edition: Optional[str] = None,
        category_id: Optional[int] = None,
        limit: Optional[int] = None,
        match_edition: bool = True,
    ) -> list[CompetitorListing]:
        """
        Option C Hybrid discovery & verification (RESEARCH_SEARCH_ENGINE.md):
          1. GET https://plati.market/api/suggest.ashx -> /games/product/{id_cb} ->
             GET /asp/block_goods_category_2.asp?sort=price&curr=USD (Xbox Code facets)
          2. Parallel GET https://api.digiseller.com/api/cataloguer/front/products
             (attributes[]=37799-80935, sortBy=price-asc)
          3. Batch pre-hydrate via 1 POST https://api.digiseller.ru/api/products/list2
          4. Pace-hydrate survivors via GET /api/products/{id}/data (retval=5 retry)
             inspecting options, negation-safe platforms, DLC/add-on markers, and prices.default.USD.
        Returns top N sorted by (price_usd, -max(0, sales_count)).
        """
        ...

    async def refresh_cached_competitors(
        self,
        game_title: str,
        *,
        edition: Optional[str],
        cache_payload: dict[str, Any],
        prefetched_list2: Optional[dict[int, dict[str, Any]]] = None,
        limit: int = 5,
    ) -> tuple[list[CompetitorListing], dict[str, Any]]:
        """Fast Vercel Repricer path reusing shared list2 batch + lightweight cached facet/cataloguer check."""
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

```python
# src/modules/market_scanner/xbox_catalog.py & scanner_service.py additions

# On-demand lookup used by /check <game>
async def search_xbox_product_by_title(query: str, ...) -> Optional[XboxGameData]: ...

# Self-healing DB scan lease (SystemSetting key='SCAN_LOCK_UNTIL')
async def acquire_scan_lease_on_session(...) -> bool: ...
async def release_scan_lease_on_session(...) -> None: ...

# Cost-basis resolution, Pause Reason persistence, Auto-Reactivation & Expiry/profit guard run by /api/cron/fast and scan cycles
def resolve_listing_cost_and_rate(...) -> tuple[Decimal, Decimal, bool]: ...
async def check_expiry_and_profit_guard(...) -> list[ListingPauseAlert]: ...
async def save_listing_pause_reason(...) -> None: ...
async def check_and_reactivate_paused_listings(...) -> dict[str, Any]: ...
# Note: Auto-pauses persist SystemSetting('LISTING_PAUSE_REASON:{pid}') JSON; /api/cron/fast runs
# rate-limited (30m) check_and_reactivate_paused_listings enforcing Sale Runway (>6h or evergreen),
# MS Account Coverage, and Profitability (>= $1.50 & >= breakeven via src/core/pricing.py).
# Note: DigisellerListing rows with fulfillment_mode == 'stocked' NEVER emit
# 'sale_expiring_soon' / 'sale_expired' alerts and evaluate margin strictly against
# listing.cost_basis_usd (falling back to InventoryLot.unit_cost_usd) with rate=1.0.
```

```python
# src/modules/market_scanner/repricer.py & scripts/local_scan.py

def calculate_breakeven_sell_price(...) -> Decimal:
    """Exact mathematical breakeven ceil_2dp((xbox_cost * funding_rate) / (1 - total_fee_pct)) via calculate_min_sell_price(..., min_profit_usd=0)."""
    ...

def compute_reprice_decision(
    ...,
    fail_closed_mode: Optional[Literal["stale", "uncertain", "no_competitor"]] = None,
) -> ...:
    """Fail-closed competitive repricing: $0.02 undercut, upward recovery, $3.50 stop-loss floor via calculate_min_sell_price (clamped >= breakeven_floor even when custom floor set); holds on stale/uncertain/no_competitor unless current_price < hard_floor (or breakeven for stale/uncertain)."""
    ...

class RepricerService:
    async def run_reprice_cycle(self, session: AsyncSession, ...) -> ...:
        """
        Run fail-closed competitive repricing for tracked active DigisellerListing rows.
        Executed every ~5m on Vercel (/api/cron/fast) or locally via /reprice.
        Skips any listing paused via SystemSetting('REPRICE_PAUSED:{pid}') while keeping
        DigisellerListing.is_active=True for order dispatch. On scheduled runs, edits a
        single live Telegram dashboard message (SystemSetting('REPRICER_LIVE_MSG_ID'))
        in-place (zero push spam) while still sending deduplicated anomaly push alerts.
        Merges listing pinned_competitor_ids / excluded_competitor_ids with
        PLATI_COMP_CACHE:{xbox_product_id} excluded_pids (+ DIGISELLER_SELLER_ID), honors
        pinned_plati_id_cb/c, executes ONE shared POST /api/products/list2 batch + lightweight
        facet check in < 10s, resolves stocked cost_basis_usd (rate=1.00) vs on_demand Xbox cost,
        rejects unpinned price anomalies (<45% cost or <60% pinned peer median) with deduplicated
        inline [🚫 استبعاد] / [📌 تثبيت كمنافس] Telegram alerts, logs 60m-throttled
        CompetitorPriceHistory snapshots, and records guarded overrides in
        SystemSetting('AUDIT_REPRICER_OVERRIDES') (100-entry ring buffer).
        """
        ...

# scripts/local_scan.py — Local Windows PC CLI runner
# Runs full-catalog Xbox US scan (default max_games=100, min_list_price=$14.99,
# search_rows=80, TopPaid+Deals up to 400 items) against Supabase PostgreSQL, populates
# PLATI_COMP_CACHE:{xbox_product_id}, and pushes Deal Cards directly without bot polling.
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
        Configure buyer delivery form URL (`address` normalized to start with http:// or
        https://, `method="JSON"`, `encoding="UTF8"`, `options=True`, `answer=False`).
        Tolerates valid non-JSON HTTP 200 acks (`allow_non_json_ok=True`); non-fatal on
        confirm_pub after 1.5s create delay + 2.0s product-0 retry.
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def create_activation_help_option(
        self,
        product_id: int,
        extra_price_usd: Decimal = Decimal("2.00"),
    ) -> dict:
        """
        POST https://api.digiseller.ru/api/products/options
        Attach optional bilingual checkbox (`YES`/`ДА`, `priceplus` `+$2.00`) for buyer activation help.
        DRY_RUN: returns simulated dict, no API call.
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
        Accepts empty / XML <retval>0</retval> / short OK HTTP 200 acks via allow_non_json_ok=True.
        DRY_RUN: logs intent, no API call.
        """
        ...

    async def update_prices_bulk(self, prices_by_product: dict[int, Decimal]) -> None:
        """
        Bulk-update USD prices for one or more products.
        POST https://api.digiseller.ru/api/product/edit/prices
        Accepts empty / XML <retval>0</retval> / short non-error text HTTP 200 responses
        via allow_non_json_ok=True; raises DigisellerAPIError on HTML error pages or <retval> != 0.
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

1. Expose 31 admin-gated `aiogram` 3.x commands (`ADMIN_COMMANDS`) over Telegram Webhook (Vercel `/api/telegram/webhook`) or local polling.
2. Send rich Deal Cards (`deal_cards.py`) with Top-3 Plati competitor ladder (`format_competitor_ladder`), bulletproof 2-step Draft Preview & Edit workflow (`preview:`, `confirm_pub:`, `draft_edit_price:`, `draft_edit_title:`, `draft_edit_desc:`, `draft_cancel:`) persisted in Supabase `SystemSetting` (`PUBLISH_DRAFT`, `ADMIN_DRAFT_EDIT`, live-verified `PUBLISH_CREATED_PID` with 1.5s create-indexing delay, `product-0` retry, & non-fatal `configure_delivery_form`), and listing pause controls (`pause_listings_from_alerts`).
3. Manage MS accounts (`/add_acc` with manual/skip 2FA & direct proxy callbacks `add_acc_skip:totp_secret|proxy_url`, `/import_accs`, `/accounts`, `/update_rate`, `/update_balance`, `/refill_plan`, `/retire_acc`).
4. Control scanning, diagnostics, repricing, safe per-listing floors, repricer pause toggles, listing unpause, pinned/excluded competitor lists, stocked key lots, 1-step manual linking, and partner-safe listing onboarding (`/scan`, `/check`, `/listings`, `/unpause`, `/set_floor`, `/set_stock`, `/pin_comp`, `/exclude_comp`, `/reprice_off`, `/reprice_on`, `/sync_listings`, `/link`, `/auto_sync`, `/unignore`, `/ignore_partner`, `/reprice`, `/panic_stop`, `/resume`, `/cancel`) plus inline callbacks (`reprice_exclude:`, `reprice_pin:`, `pause_listing:`, `unpause_listing:`, `autosync_unignore:`). *(Note: `handlers.py` sub-router refactoring remains intentionally deferred until post-Pilot.)*
5. Dispatch Assisted Manual Fulfillment Cards (both via portal callbacks and directly from the `/api/cron/fast` / 2m Digiseller sales poller for tracked active `on_demand` listings without posting `.vercel.app` chat links) and reprice/stop-loss alerts to `TELEGRAM_ADMIN_ID`.

### 5.2 Command Contracts (`ADMIN_COMMANDS` — `aiogram` 3.x)

All commands and callbacks are gated to `settings.TELEGRAM_ADMIN_ID`:

| Command | Summary & Behavior |
|---------|--------------------|
| `/start`, `/help`, `/status` | Onboarding, command list, active MS accounts/balances, open orders, `DRY_RUN` & `PANIC_STOP` flags |
| `/accounts`, `/add_acc`, `/import_accs` | List accounts, FSM add account (supports `add_acc_skip:totp_secret` -> `manual` mode & `add_acc_skip:proxy_url` -> `direct://{email}`), bulk pipe-delimited import |
| `/update_rate`, `/update_balance` | Update MS account funding rate or balance in DB |
| `/refill_plan`, `/retire_acc` | Gift-card top-up recommendations & safe account retirement |
| `/add_steam_keys` | Bulk import complimentary bonus Steam keys into `SteamBonusKey` |
| `/scan` | Acquires `SCAN_LOCK_UNTIL` DB lease. When `VERCEL=1`, blocks heavy scan to avoid 60s timeout and instructs admin to run `python scripts/local_scan.py` locally |
| `/check <game>` | On-demand single-game lookup via `search_xbox_product_by_title()` (with Russian edition normalization) + Plati Option C competitor check, `PLATI_COMP_CACHE` update & profitability breakdown |
| `/listings`, `/unpause`, `/sync_listings`, `/link`, `/reprice`, `/reprice_off`, `/reprice_on` | View active + `⏸️ Paused Listings` (reason + `[▶️ إعادة تفعيل]` `unpause_listing:{pid}` button), safely re-activate paused listings via `/unpause <pid>` (checking live Xbox US price, MS balance coverage & breakeven), sync from Digiseller, 1-step link `/link <pid> <price\|xbox_url>`, trigger `RepricerService.run_reprice_cycle()`, or toggle `REPRICE_PAUSED:{pid}` |
| `/set_floor <id> <price\|auto>` | Save/clear `SystemSetting('LISTING_FLOOR:{pid}')` & append `AUDIT_REPRICER_OVERRIDES`; enforces hard safety guard rejecting any price below mathematical breakeven (`calculate_breakeven_sell_price`) |
| `/set_stock <id> <qty> <unit_cost_usd> [on_demand]` | Create `InventoryLot`, switch listing to `stocked` (`cost_basis_usd`, `inventory_lot_id`), & append `AUDIT_REPRICER_OVERRIDES`, replying with breakeven and target `$3.50`-profit prices; passing `on_demand` or `qty=0` reverts to `on_demand` |
| `/pin_comp <id> <comp_ids...\|clear>` | Add/clear IDs in `DigisellerListing.pinned_competitor_ids` (removing them from `excluded_competitor_ids` if present) & append `AUDIT_REPRICER_OVERRIDES` |
| `/exclude_comp <id> <comp_ids...\|clear>` | Add/clear IDs in `DigisellerListing.excluded_competitor_ids` (removing them from `pinned_competitor_ids` if present) & append `AUDIT_REPRICER_OVERRIDES` (also triggered one-tap via inline `reprice_exclude:{pid}:{comp}` & `reprice_pin:{pid}:{comp}` anomaly buttons) |
| `/auto_sync` | Partner-safe opt-in sync: scans unlisted Digiseller seller goods (excluding `AUTO_SYNC_IGNORED:{pid}`) with `[Track & Reprice]` (`autosync_track`), `[Ignore]` (`autosync_ignore` + inline `[↩️ Undo]` `autosync_unignore:`), `[Review]` (`autosync_review`), and `[🔗 ربط يدوي بـ Xbox ID]` (`autosync_manual:` FSM pre-order / US cost linking) |
| `/unignore <id...>`, `/ignore_partner <id...>` | Remove `AUTO_SYNC_IGNORED:{id}` rows or bulk-ignore partner listing IDs (also setting `DigisellerListing.is_active=False` if previously tracked) |
| `/panic_stop`, `/resume`, `/cancel` | Toggle `SystemSetting(key='PANIC_STOP')` (`true`/`false`), cancel active FSM dialog |

### 5.3 Deal Cards & Draft Preview Flow (`deal_cards.py`)

```python
async def send_deal_card(
    opportunity: MarketOpportunity,
    game: XboxGameInfo,
    bot: Any,  # aiogram Bot instance
    ...,
) -> None:
    """
    Sends bilingual Arabic/English Deal Card to TELEGRAM_ADMIN_ID showing:
      - Xbox US Store / sale price & sale end time
      - Top-3 Plati key competitors via format_competitor_ladder()
      - Suggested sell price, stop-loss floor & projected net profit
      - 2-step Draft Preview & Publish flow callbacks:
        preview:{opp_id}, confirm_pub:{opp_id}, draft_edit_price:{opp_id},
        draft_edit_title:{opp_id}, draft_edit_desc:{opp_id}, draft_cancel:{opp_id}
    """
    ...
```

---

## 6. Module D — `fulfillment_portal`

**Location:** `src/modules/fulfillment_portal/`  
**Entry points:** `src/main.py` (Vercel ASGI + local runner), `src/modules/fulfillment_portal/routes.py`

### 6.1 Responsibilities

1. Accept buyer requests at `GET /redeem?uniquecode={unique_code}` and async polling at `GET /api/order-status`.
2. Verify payment via Digiseller API, dispatch Assisted Manual Fulfillment (`ms_gifter_worker`), and deliver bilingual RU/EN key pages.
3. Serve `/bonus` and `POST /api/claim-bonus` to idempotently issue complimentary Steam bonus keys (strictly 1 per delivered order, zero positive-review gating).
4. Host Vercel production serverless endpoints: Telegram Webhook (`POST /api/telegram/webhook`, `GET /api/setup-webhook`), Fast Cron Repricer & Sale Expiry Guard (`GET /api/cron/fast`), and guarded Scan Cron (`GET /api/cron/scan`).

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
    Buyer portal view for claiming a complimentary Steam bonus key.
    No positive-review or minimum star-rating condition is enforced.
    Rate limit: 1 bonus key per unique_code (enforced by DB lock + FK constraint).
    """
    ...


@router.get("/health")
async def health() -> dict:
    """Returns {"status": "ok", "dry_run": bool, "panic_stop": bool}"""
    ...


@router.get("/api/order-status")
async def order_status(...) -> dict:
    """Async status polling endpoint consumed by /redeem page."""
    ...


@router.post("/api/claim-bonus")
async def api_claim_bonus(...) -> dict:
    """Idempotently assigns one complimentary SteamBonusKey for a delivered order (no review gating)."""
    ...


@router.post("/api/telegram/webhook")
async def telegram_webhook(...) -> dict:
    """Receives Telegram Bot API updates on Vercel (secret-token verified)."""
    ...


@router.get("/api/setup-webhook")
async def setup_webhook(...) -> dict:
    """Registers Telegram webhook URL against PORTAL_BASE_URL."""
    ...


@router.get("/api/cron/fast")
async def cron_fast(...) -> dict:
    """
    Vercel Cron (Bearer CRON_SECRET, maxDuration=60):
    Runs rate-limited (30m) check_and_reactivate_paused_listings() +
    RepricerService.run_reprice_cycle() (single live-edited REPRICER_LIVE_MSG_ID
    dashboard, returning dashboard_edited & skipped_paused_count) + active on_demand
    sales poller dispatch + check_expiry_and_profit_guard().
    """
    ...


@router.get("/api/cron/scan")
async def cron_scan(...) -> dict:
    """
    Vercel Cron (Bearer CRON_SECRET):
    Lightweight serverless fallback scan (serverless_scan_limit=3); full-catalog
    scanning is offloaded to Local PC scripts/local_scan.py.
    """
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

1. Parse and bulk-import Microsoft accounts (`email|password|refresh_token|client_id[|proxy_url|balance_usd|funding_rate]` and `email|password|totp_secret[...]`), plus `manual` mode (`encode_manual_secret()` when 2FA/OAuth is skipped and `direct://{email}` when proxy is skipped in `/add_acc`), serializing credentials as JSON and encrypting with Fernet (`src/core/crypto.py`) inside `MSAccount.encrypted_totp_secret`.
2. Authenticate to Outlook via OAuth2 (`POST https://login.microsoftonline.com/consumers/oauth2/v2.0/token`) and read recent emails (last 15 minutes) via IMAP `XOAUTH2` (`outlook.office365.com:993`) or Microsoft Graph `/me/messages` fallback.
3. Extract normalized 25-character Xbox gift redemption keys (`^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){4}$`) and 4–8 digit Microsoft login security OTPs without Playwright browser automation.
4. Dispatch assisted fulfillment orders by selecting the safest `MSAccount` via `select_best_ms_account()` and sending an interactive Admin Fulfillment Card to Telegram (`TELEGRAM_ADMIN_ID`) with tap-to-copy credentials, direct Xbox Store URL, and inline controls (`pull_code`, `manual_code`, `get_otp`, `switch_acc`).
5. Atomically finalize delivery (`complete_order_delivery`) with `FOR UPDATE` locks, strict idempotency, balance/quota updates, Digiseller order chat key + RU/EN complimentary bonus gift & honest-review invite, and admin confirmation.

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
      4. If listing.fulfillment_mode == 'stocked' and listing.inventory_lot_id is set:
         lock InventoryLot FOR UPDATE and decrement quantity_remaining = max(0, qty - 1)
         (append low-stock / lot-exhausted notice if quantity_remaining == 0).
         Do NOT deduct MSAccount.balance_usd when order.assigned_ms_account_id is None.
         Otherwise update MSAccount: balance_usd -= xbox_price, gifts_sent_24h += 1,
         gifts_sent_14d += 1, last_gift_at = now.
      5. Post key + bilingual RU/EN complimentary bonus gift / honest-review invite via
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

---

## 11. Supply-Agnostic Roadmap (Phases 1–4)

| Phase | Scope | Status |
|-------|-------|--------|
| **Phase 1 — Operational Baseline & Compliance Cleanup** | Remove positive-review / >= 4-star gating from Steam bonus flow (`assisted_fulfillment.py`, `routes.py`, `redeem.html`); deduplicate scheduled `/api/cron/fast` repricer alerts (`REPRICE_LAST_SIG:{pid}`); enforce mathematical breakeven safety guard on `/set_floor` (`LISTING_FLOOR:{pid}`); upgrade `scripts/verify_system.py` single source-of-truth baseline + `--probe-plati-api`; sync docs & tests (`pricing.py` & `models.py` locked) | **Completed** |
| **Phase 2 — Safe Schema Migration, Stocked vs On-Demand & Groq LLM Config** | Unlock `models.py` for additive schema (`InventoryLot`, `CompetitorPriceHistory`, and `DigisellerListing` stocked/pinned fields; `pricing.py` remains **LOCKED**, `handlers.py` refactor deferred post-Pilot), add idempotent `migrations/002_phase2_inventory_and_history.sql` + `scripts/migrate_phase2.py`, protect `stocked` listings in `check_expiry_and_profit_guard()`, add `/set_stock` + `/listings` badge, configure Groq LLM settings + `verify_system.py --probe-llm` | **Completed** |
| **Phase 3 — Winner Finder & Demand Intelligence** | Independent local `src/modules/winner_finder/` (`discovery.py`, `demand.py`, `classifier.py`, `engine.py`, `evidence_card.py`) + `scripts/run_winner_finder.py` implementing Plati-First Cataloguer popularity (`sortBy=popular`), Seed + Auto-Discover Seller Spy (`seller_goods.asp`), live `/api/reviews` + `CompetitorPriceHistory` (`sales_delta_24h` & 7d stability), 4-layer deterministic + fail-closed Groq JSON classifier, Hard Gates + Tiered `< $50` High-Velocity (`$1.75`) / Standard (`$3.50`) profit rule via locked `src/core/pricing.py`, `PLATI_COMP_CACHE:{xbox_product_id}` (`excluded_pids`), and bilingual Evidence Cards reusing `deal_cards.py` buttons | **Completed** |
| **Phase 4 — Fail-Closed Pinned Repricer, Stocked Lot Accounting & Pilot Cutover Readiness** | Pinned/excluded competitor controls (`/pin_comp`, `/exclude_comp`, inline `reprice_pin:`/`reprice_exclude:`), fail-closed stale/`list2`-failure/`no_competitor` & unpinned anomaly guards, stocked vs on-demand floor resolution, 60m-throttled `CompetitorPriceHistory`, `AUDIT_REPRICER_OVERRIDES` 100-entry ring buffer, atomic `InventoryLot` delivery decrement without MS balance double-charging, and `verify_system.py --pilot-check` Go/No-Go gate | **Completed** |
| **Phase 5 — Competitor-Consensus Placement, Zero-Touch Publish, Launch Boost & High-Turnover Winner Finder** | `resolve_consensus_plati_category()` majority-vote category resolver + `DigisellerClient.update_product_category()` (`POST /api/product/edit/uniquefixed/{pid}`); `scripts/fix_categories.py` (`--dry-run`, `--apply`, `--also-sync-repricer`) & `/fix_categories` Telegram audit + inline repair; post-publish placement check, auto-pin/auto-exclude, tiered `LISTING_FLOOR:{pid}` (`+$1.00`/`+$1.50`/`+$3.00`), and `[⚡ نشر فوري]` (`quick_pub:`) on Evidence Cards; `RepricerService` 0-sales launch boost (`-clamp(1.5%, $0.15, $0.40)` while `sales < 2`, reverting to `-$0.02` at `sales >= 2`); `$4.99` expanded catalog, 10-page/25-seller Winner discovery, Mandatory DemandProof gate (`gate3_unproven_demand`), Impulse `<$20` tier, Daily Turnover ranking, `--max-alerts 15`, and `<= 85`-char deduplicated listing titles | **Completed** |
