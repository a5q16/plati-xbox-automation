# PROJECT_SNAPSHOT.md

Updated at: `2026-12-06T19:05:00+01:00`
Baseline Prior Commit: `2c75782` (run `python scripts/verify_system.py` for live `HEAD` commit hash)
Phase: **Phase 1 of 4 — Operational Baseline & Compliance Cleanup**

---

## 1. Project Directory Tree

*(Excludes `.venv`, `__pycache__`, `.git`, `.pytest_cache`, `.mypy_cache`, `.env`, local SQLite `.db`, and local binaries.)*

```text
.
├── data
│   └── competitor_samples
│       ├── 5957900.json
│       └── 5997931.json
├── scripts
│   ├── inspect_competitors.py
│   ├── local_scan.py
│   ├── test_live_scan.py
│   └── verify_system.py
├── src
│   ├── core
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── crypto.py
│   │   ├── exceptions.py
│   │   ├── pricing.py              # LOCKED (Phase 1)
│   │   └── schemas.py
│   ├── db
│   │   ├── __init__.py
│   │   ├── models.py               # LOCKED (Phase 1)
│   │   └── session.py
│   ├── modules
│   │   ├── __init__.py
│   │   ├── digiseller_client
│   │   │   ├── __init__.py
│   │   │   ├── auth.py
│   │   │   ├── client.py
│   │   │   └── listing_generator.py
│   │   ├── fulfillment_portal
│   │   │   ├── __init__.py
│   │   │   ├── main.py
│   │   │   ├── routes.py
│   │   │   └── templates
│   │   │       └── redeem.html
│   │   ├── market_scanner
│   │   │   ├── __init__.py
│   │   │   ├── _editions.py
│   │   │   ├── _http.py
│   │   │   ├── plati_analyzer.py
│   │   │   ├── repricer.py
│   │   │   ├── scanner_service.py
│   │   │   └── xbox_catalog.py
│   │   ├── ms_gifter_worker
│   │   │   ├── __init__.py
│   │   │   ├── account_parser.py
│   │   │   ├── assisted_fulfillment.py
│   │   │   └── outlook_oauth.py
│   │   └── telegram_bot
│   │       ├── __init__.py
│   │       ├── _helpers.py
│   │       ├── bot.py
│   │       ├── deal_cards.py
│   │       ├── guards.py
│   │       ├── handlers.py
│   │       └── scheduler.py
│   ├── __init__.py
│   └── main.py
├── tests
│   ├── __init__.py
│   ├── conftest.py
│   ├── test_digiseller_client.py
│   ├── test_fulfillment_portal.py
│   ├── test_listing_generator.py
│   ├── test_market_scanner.py
│   ├── test_ms_gifter_worker.py
│   ├── test_pricing_and_db.py
│   ├── test_repricer.py
│   ├── test_telegram_deals_scheduler.py
│   └── test_telegram_handlers.py
├── .env.example
├── .gitignore
├── CONTRACTS.md
├── PROGRESS.md
├── PROJECT_SNAPSHOT.md
├── pyproject.toml
├── requirements.txt
├── RESEARCH_SEARCH_ENGINE.md
└── vercel.json
```

---

## 2. Production Topology & Architecture Baseline

- **Vercel Serverless (`src/main.py`, `vercel.json` `maxDuration=60`)**:
  - `POST /api/telegram/webhook` & `GET /api/setup-webhook` (23 admin commands in `ADMIN_COMMANDS`)
  - Fulfillment Portal (`/health`, `/redeem`, `/bonus`, `/api/order-status`, `/api/claim-bonus` — complimentary Steam bonus keys with zero positive-review gating)
  - `GET /api/cron/fast` (Sale Expiry Guard + `RepricerService` with `REPRICE_LAST_SIG:{pid}` deduplication & safe `LISTING_FLOOR:{pid}` >= breakeven + Chat Redirect + 24h Quota Reset / Low-Balance Guard)
  - `GET /api/cron/scan` (lightweight 3-game fallback on `VERCEL=1`; `/scan` instructs running `scripts/local_scan.py` locally)
- **Local Windows PC (`scripts/local_scan.py`)**:
  - Full-catalog Xbox US + Plati.market Option C scanner (`max_games=100`, `min_list_price=$14.99`), populating `PLATI_COMP_CACHE:{xbox_product_id}` and pushing Deal Cards without Telegram polling.
- **Database (`src/db/session.py`)**:
  - Shared Supabase PostgreSQL required across Vercel and Local PC (`scripts/verify_system.py` enforces `postgresql` dialect check and fails if `.env` points to `sqlite`).
- **Core Locks (Phase 1):** `src/core/pricing.py` and `src/db/models.py` remain **LOCKED**.

---

## 3. Verified Test Baseline (`python -m pytest -v`)

All 9 test modules pass (`220 passed` total):

| Test File | Scope |
|-----------|-------|
| `tests/test_pricing_and_db.py` | Pure `Decimal` pricing math, config invariants (`WMT`, `DRY_RUN`), DB constraints |
| `tests/test_market_scanner.py` | Xbox US DisplayCatalog/Emerald, Option C Plati discovery (`suggest` + facets + `cataloguer` + `list2` + paced `/data`), 7 forensic filters |
| `tests/test_repricer.py` | `RepricerService`, `REPRICE_LAST_SIG:{pid}` spam deduplication, `/set_floor` breakeven safety guard & `/listings`, `/auto_sync`, `verify_system.py` baseline + `--probe-plati-api` |
| `tests/test_digiseller_client.py` | Fernet crypto, Digiseller SHA-256 auth cache, `DRY_RUN`/`PANIC_STOP` guards, v1 endpoints |
| `tests/test_listing_generator.py` | RU/EN SEO listing templates, optional LLM fallback, Pillow cover badge rendering |
| `tests/test_telegram_handlers.py` | `AdminGuardMiddleware`, account management FSM, `/check`, `/refill_plan`, `/retire_acc`, `/panic_stop` |
| `tests/test_telegram_deals_scheduler.py` | Deal Cards, 2-step Draft Preview/Edit, `BotScheduler` expiry & low-balance guards |
| `tests/test_fulfillment_portal.py` | `/health`, `/redeem`, `/api/order-status`, `/api/claim-bonus` (no review gating, strict 1-per-order), `/api/cron/fast`, `/api/cron/scan` |
| `tests/test_ms_gifter_worker.py` | Outlook OAuth2/IMAP/Graph capture, `dispatch_assisted_order`, idempotent `complete_order_delivery`, honest-review compliance wording |

---

## 4. `scripts/verify_system.py --probe-plati-api` Baseline Findings

Running `python scripts/verify_system.py --probe-plati-api` (2026-12-06) established:

1. **Local `.env` Database Target Alert:**
   - Currently `DATABASE_URL` in local `.env` points to `sqlite+aiosqlite:///./plati_arbitrage.db` (`MSAccount=1`, `DigisellerListing=0`). `verify_system.py` intentionally **FAILS** Check #2 with Supabase PostgreSQL pooler URI remediation instructions so local scans and Vercel never split state.
2. **Safety & Auth Verified:**
   - `.env` required keys present (`PORTAL_BASE_URL=https://plati-xbox-automation.vercel.app`), Fernet round-trip OK, `DRY_RUN=True` mutation guard verified (`0` outbound HTTP calls across `update_prices_bulk`, `set_product_active`, `create_uniquefixed_product`), Digiseller `/api/apilogin` + `/api/token/perms` (`perms=['*']`) OK, Vercel `/health` HTTP 200 OK.
3. **Plati Partner/XML & Digiseller JSON Endpoints (9/13 Usable — Feeds Phase 3 Winner Finder):**
   - **Usable Live (HTTP 200):**
     - `https://plati.market/api/` (HTML API reference docs)
     - `https://plati.market/xml/seller_goods.asp` (XML `retval=0`, seller catalog)
     - `https://plati.market/api/suggest.ashx` (JSON canonical game lookup)
     - `https://plati.market/api/search.ashx?response=json` (JSON search)
     - `https://plati.market/feed_games.yml` (YML game catalog feed)
     - `https://api.digiseller.com/api/cataloguer/front/categories` (JSON Plati category tree)
     - `https://api.digiseller.com/api/cataloguer/front/products?sortBy=popular` (JSON popularity-sorted catalog, `total_count=27315` in Games `33177`)
     - `https://api.digiseller.ru/api/reviews` (JSON product/seller reviews)
     - `https://api.digiseller.ru/api/seller-goods` (Authenticated JSON seller catalog)
   - **Partner `guid_agent` Required (HTTP 200 XML `retval=-1` without Affiliate GUID):**
     - `https://plati.market/xml/sections.asp`, `goods.asp`, `responses.asp`, `seller_info.asp`

---

## 5. Supply-Agnostic Roadmap (Phases 1–4)

- **Phase 1 — Operational Baseline & Compliance Cleanup (Completed):** Honest-review Steam bonus compliance, Repricer cron deduplication, `/set_floor` breakeven safety guard, `verify_system.py` baseline + `--probe-plati-api`, doc & test sync.
- **Phase 2 — Schema Migration & Supply-Agnostic Sourcing Core:** Unlock `models.py`/`pricing.py`, add Alembic migrations on Supabase PostgreSQL for multi-supplier sourcing (Xbox US Gifting, wholesale key pools, external suppliers), and refactor `handlers.py` into focused sub-routers.
- **Phase 3 — Winner Finder & Demand Intelligence:** Use verified `cataloguer/front/products?sortBy=popular`, `feed_games.yml`, `suggest.ashx`, and `/api/reviews` endpoints to rank high-velocity, underserved SKUs across suppliers.
- **Phase 4 — Multi-Supplier Automation & Scale:** Automated key-pool routing, fulfillment telemetry/SLAs, and controlled `DRY_RUN=false` production cutover.
