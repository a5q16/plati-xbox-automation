# PROJECT_SNAPSHOT.md

Updated at: `2026-12-06T20:15:00+01:00`
Baseline Prior Commit: `b00a980` (run `python scripts/verify_system.py` for live `HEAD` commit hash)
Phase: **Phase 4 Code Complete — Ready for Pilot Cutover (Fail-Closed Pinned Repricer, Stocked Lot Accounting & Pilot Cutover Readiness)**

---

## 1. Project Directory Tree

*(Excludes `.venv`, `__pycache__`, `.git`, `.pytest_cache`, `.mypy_cache`, `.env`, local SQLite `.db`, and local binaries.)*

```text
.
├── data
│   └── competitor_samples
│       ├── 5957900.json
│       └── 5997931.json
├── migrations
│   └── 002_phase2_inventory_and_history.sql
├── scripts
│   ├── inspect_competitors.py
│   ├── local_scan.py
│   ├── migrate_phase2.py
│   ├── run_winner_finder.py
│   ├── test_live_scan.py
│   └── verify_system.py
├── src
│   ├── core
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── crypto.py
│   │   ├── exceptions.py
│   │   ├── pricing.py              # LOCKED (DO NOT MODIFY)
│   │   └── schemas.py
│   ├── db
│   │   ├── __init__.py
│   │   ├── models.py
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
│   │   ├── telegram_bot
│   │   │   ├── __init__.py
│   │   │   ├── _helpers.py
│   │   │   ├── bot.py
│   │   │   ├── deal_cards.py
│   │   │   ├── guards.py
│   │   │   ├── handlers.py         # sub-router refactor deferred post-Pilot
│   │   │   └── scheduler.py
│   │   └── winner_finder
│   │       ├── __init__.py
│   │       ├── classifier.py
│   │       ├── demand.py
│   │       ├── discovery.py
│   │       ├── engine.py
│   │       ├── evidence_card.py
│   │       └── schemas.py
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
│   ├── test_phase2_migration_and_stock.py
│   ├── test_pricing_and_db.py
│   ├── test_repricer.py
│   ├── test_telegram_deals_scheduler.py
│   ├── test_telegram_handlers.py
│   └── test_winner_finder.py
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
  - `POST /api/telegram/webhook` & `GET /api/setup-webhook` (26 admin commands in `ADMIN_COMMANDS`, incl. `/set_floor`, `/set_stock`, `/pin_comp`, `/exclude_comp`, plus inline `reprice_exclude:` / `reprice_pin:` callbacks)
  - Fulfillment Portal (`/health`, `/redeem`, `/bonus`, `/api/order-status`, `/api/claim-bonus` — complimentary Steam bonus keys with zero positive-review gating)
  - `GET /api/cron/fast` (Sale Expiry Guard skipping `stocked` listings + `RepricerService` with `REPRICE_LAST_SIG:{pid}` deduplication & safe `LISTING_FLOOR:{pid}` >= breakeven + Chat Redirect + 24h Quota Reset / Low-Balance Guard skipping `stocked` listings)
  - `GET /api/cron/scan` (lightweight 3-game fallback on `VERCEL=1`; `/scan` instructs running `scripts/local_scan.py` locally)
- **Local Windows PC (`scripts/local_scan.py`, `scripts/run_winner_finder.py`)**:
  - Full-catalog Xbox US + Plati.market Option C scanner (`max_games=100`, `min_list_price=$14.99`) and independent Phase 3 Plati-First Winner Finder (`--max-candidates 40`), populating `CompetitorPriceHistory` + `PLATI_COMP_CACHE:{xbox_product_id}` (with `excluded_pids`) and pushing Deal / Evidence Cards directly without Telegram polling.
- **Database (`src/db/session.py`, `migrations/002_phase2_inventory_and_history.sql`, `scripts/migrate_phase2.py`)**:
  - Shared Supabase PostgreSQL required across Vercel and Local PC (`scripts/verify_system.py` enforces `postgresql` dialect check and fails if `.env` points to `sqlite`).
  - Phase 2 additive schema (`SCHEMA_VERSION=2`): `inventory_lots` (`InventoryLot`), `competitor_price_history` (`CompetitorPriceHistory`), and 7 additive columns on `digiseller_listings` (`fulfillment_mode`, `cost_basis_usd`, `inventory_lot_id`, `pinned_competitor_ids`, `excluded_competitor_ids`, `pinned_plati_id_cb`, `pinned_plati_id_c`).
- **Core Locks & Deferrals (Phase 4):**
  - `src/core/pricing.py` remains **LOCKED — DO NOT MODIFY**.
  - `src/db/models.py` remains unchanged from Phase 2.
  - `src/modules/telegram_bot/handlers.py` sub-router refactoring remains intentionally deferred until post-Pilot.

---

## 3. Verified Test Baseline (`python -m pytest -v`)

All 11 test modules pass (`236 passed` total):

| Test File | Scope |
|-----------|-------|
| `tests/test_pricing_and_db.py` | Pure `Decimal` pricing math, config invariants (`WMT`, `DRY_RUN`), DB constraints |
| `tests/test_phase2_migration_and_stock.py` | Phase 2 ORM models (`InventoryLot`, `CompetitorPriceHistory`, `DigisellerListing`), idempotent `migrate_phase2.py` zero-data-loss & double-run no-op, `stocked` expiry/repricer/low-balance guard, `/set_stock` & `/listings` badges, Groq LLM config & `--probe-llm` |
| `tests/test_winner_finder.py` | Phase 3 Plati-First discovery + seed/auto seller dedup, 4-layer classifier (bots/accounts/activations/DLCs/benign `"1"`/real sample JSONs), selective fail-closed Groq LLM fallback, tiered `< $50` high-velocity profit gate & Gate 5 skips, `CompetitorPriceHistory` + `sales_delta_24h` + `PLATI_COMP_CACHE` (`excluded_pids`), Evidence Cards & SQLite warning banner |
| `tests/test_market_scanner.py` | Xbox US DisplayCatalog/Emerald, Option C Plati discovery (`suggest` + facets + `cataloguer` + `list2` + paced `/data`), 7 forensic filters |
| `tests/test_repricer.py` | Phase 4 fail-closed stale/`list2`-failure/`no_competitor` holds, unpinned anomaly rejection + pinned acceptance + deduplicated alerts, `stocked` vs `on_demand` repricing & throttled `CompetitorPriceHistory`, `/pin_comp`, `/exclude_comp`, `reprice_pin:`/`reprice_exclude:` callbacks, `AUDIT_REPRICER_OVERRIDES` ring buffer, `verify_system.py --pilot-check` Go/No-Go & secret redaction, `/set_floor` breakeven safety guard & `/listings`, `/auto_sync`, and baseline checks |
| `tests/test_digiseller_client.py` | Fernet crypto, Digiseller SHA-256 auth cache, `DRY_RUN`/`PANIC_STOP` guards, v1 endpoints |
| `tests/test_listing_generator.py` | RU/EN SEO listing templates, optional LLM fallback, Pillow cover badge rendering |
| `tests/test_telegram_handlers.py` | `AdminGuardMiddleware`, account management FSM, `/check`, `/refill_plan`, `/retire_acc`, `/panic_stop` |
| `tests/test_telegram_deals_scheduler.py` | Deal Cards, 2-step Draft Preview/Edit, `BotScheduler` expiry & low-balance guards |
| `tests/test_fulfillment_portal.py` | `/health`, `/redeem`, `/api/order-status`, `/api/claim-bonus` (no review gating, strict 1-per-order), `/api/cron/fast`, `/api/cron/scan` |
| `tests/test_ms_gifter_worker.py` | Outlook OAuth2/IMAP/Graph capture, `dispatch_assisted_order`, idempotent `complete_order_delivery`, stocked `InventoryLot` decrement & exhausted notice, honest-review compliance wording |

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
- **Phase 2 — Safe Schema Migration, Stocked vs On-Demand & Groq LLM Config (Completed):** Unlocked `models.py` for additive schema (`InventoryLot`, `CompetitorPriceHistory`, and `DigisellerListing` stocked/pinned fields; `pricing.py` remains **LOCKED**, `handlers.py` sub-router refactor deferred post-Pilot), created idempotent `migrations/002_phase2_inventory_and_history.sql` + `scripts/migrate_phase2.py`, protected `stocked` listings in `check_expiry_and_profit_guard()`, added `/set_stock` + `/listings` badges, and wired Groq LLM config + `verify_system.py --probe-llm` (`225 passed` pytest suite).
- **Phase 3 — Winner Finder & Demand Intelligence (Completed):** Independent `src/modules/winner_finder/` (`discovery.py`, `demand.py`, `classifier.py`, `engine.py`, `evidence_card.py`) + `scripts/run_winner_finder.py` implementing Plati-First popularity + Seed/Auto-Discover seller spy, live `/api/reviews` + `CompetitorPriceHistory` velocity & 7d stability, 4-layer deterministic + fail-closed Groq JSON classifier, Hard Gates + Tiered `< $50` High-Velocity `$1.75` / Standard `$3.50` profit rule via locked `src/core/pricing.py`, `PLATI_COMP_CACHE` (`excluded_pids`), and bilingual Evidence Cards (`230 passed` pytest suite).
- **Phase 4 — Fail-Closed Pinned Repricer, Stocked Lot Accounting & Pilot Cutover Readiness (Code Complete — Ready for Pilot Cutover):** Pinned/excluded competitor overrides (`/pin_comp`, `/exclude_comp`, inline `reprice_pin:` / `reprice_exclude:` callbacks), fail-closed stale/`list2`-failure/`no_competitor` & unpinned anomaly protection (`REPRICER_MAX_CACHE_AGE_HOURS=24`, `REPRICER_ANOMALY_COST_RATIO=0.45`, `REPRICER_ANOMALY_PEER_RATIO=0.60`), stocked vs on-demand floor resolution, 60m-throttled `CompetitorPriceHistory`, bounded `AUDIT_REPRICER_OVERRIDES` 100-entry ring buffer, atomic `InventoryLot.quantity_remaining` decrement without MS balance double-charging in `complete_order_delivery()`, and `scripts/verify_system.py --pilot-check` Go/No-Go readiness gate (`236 passed` pytest suite).
