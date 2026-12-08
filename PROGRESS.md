# PROGRESS.md — Plati Arbitrage Platform Implementation Tracker

> **Handoff Status:** **Phase 4 Code Complete — Ready for Pilot Cutover** (**Fail-Closed Pinned Repricer, Stocked Lot Accounting & Pilot Cutover Readiness** on top of Phase 3 `winner_finder`, Hybrid Production Architecture & Option C Search Engine — run `python scripts/verify_system.py` for live `HEAD` commit hash or `python scripts/verify_system.py --pilot-check` for Go/No-Go checklist).
> **Architecture Reference:** [RESEARCH_SEARCH_ENGINE.md](RESEARCH_SEARCH_ENGINE.md) (`Status: IMPLEMENTED`) documents the Option C Hybrid search pipeline, 7 forensic fixes, and `PLATI_COMP_CACHE:{xbox_product_id}` Repricer fast path.
> **HARD LOCK REMINDER:** `src/core/pricing.py` remains **LOCKED — DO NOT MODIFY**, `src/db/models.py` remains unchanged from Phase 2, and `src/modules/telegram_bot/handlers.py` sub-router refactoring remains intentionally deferred until post-Pilot.

---

## Supply-Agnostic Roadmap (Phase 1–4 Plan)

1. **Phase 1 — Operational Baseline & Compliance Cleanup (COMPLETED):**
   - Removed positive-review / >= 4-star review gating from Steam bonus flow (`assisted_fulfillment.py`, `routes.py`, `templates/redeem.html`, `CONTRACTS.md`); complimentary Steam keys now invite an **honest review** with zero marketplace manipulation risk.
   - Deduplicated scheduled `/api/cron/fast` repricer Telegram summaries via `SystemSetting("REPRICE_LAST_SIG:{pid}")` while always replying on manual `/reprice` or state/price/competitor changes (`repricer.py`, `routes.py`).
   - Hardened `/set_floor <pid> <min_sell_price_usd|auto>` (`handlers.py`, `repricer.py`, `bot.py`) with a **hard mathematical breakeven safety guard** (`calculate_breakeven_sell_price` -> `calculate_min_sell_price(..., min_profit_usd=0)` from `src/core/pricing.py`), rejecting any loss-making floor and clamping stale DB floors while keeping global `MIN_NET_PROFIT_USD` ($3.50) intact.
   - Upgraded `scripts/verify_system.py` into a Single Source-of-Truth Baseline Report (git branch/commit, `DATABASE_URL` dialect check failing on `sqlite` with Supabase remediation, live `MSAccount`/`DigisellerListing`/ignored partner counts & rate bounds, `DRY_RUN`/`PANIC_STOP` + mutation guard verification, and `--probe-plati-api` live endpoint discovery).
   - Synchronized `PROGRESS.md`, `PROJECT_SNAPSHOT.md`, `CONTRACTS.md`, and `RESEARCH_SEARCH_ENGINE.md` (`220 passed` pytest suite).
2. **Phase 2 — Safe Schema Migration, Stocked vs On-Demand & Groq LLM Config (COMPLETED):**
   - Unlocked `src/db/models.py` for minimal, zero-breakage additive schema (keeping `src/core/pricing.py` **LOCKED** and deferring `handlers.py` sub-router refactoring until post-Pilot): added `InventoryLot` (`inventory_lots`), `CompetitorPriceHistory` (`competitor_price_history` with `(plati_product_id, observed_at)` & `(xbox_product_id, observed_at)` indexes), and 7 additive columns on `DigisellerListing` (`fulfillment_mode`, `cost_basis_usd`, `inventory_lot_id`, `pinned_competitor_ids`, `excluded_competitor_ids`, `pinned_plati_id_cb`, `pinned_plati_id_c`).
   - Created idempotent PostgreSQL DDL (`migrations/002_phase2_inventory_and_history.sql`) and dual-dialect migration runner (`scripts/migrate_phase2.py` with `--dry-run`, before/after row-count zero-data-loss checks, repeated-run no-op safety, and `SystemSetting("SCHEMA_VERSION") = "2"`).
   - Protected `stocked` listings in `check_expiry_and_profit_guard()` (`scanner_service.py`), `RepricerService`, `/listings`, `/set_floor`, and `BotScheduler` low-balance guard so `stocked` listings never trigger `sale_expiring_soon`/`sale_expired` and evaluate margin strictly against `cost_basis_usd` (falling back to `InventoryLot.unit_cost_usd`).
   - Added `/set_stock <digiseller_product_id> <qty> <unit_cost_usd> [on_demand]` (`handlers.py`, `bot.py` `ADMIN_COMMANDS`) and `[STOCKED qty@cost]` vs `[ON-DEMAND]` badges in `/listings`.
   - Configured OpenAI-compatible Groq LLM settings (`LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL=openai/gpt-oss-120b`) in `src/core/config.py` and `.env.example`, plus `--probe-llm` JSON-mode check in `scripts/verify_system.py`.
   - Synchronized `PROGRESS.md`, `CONTRACTS.md`, and `PROJECT_SNAPSHOT.md` (`225 passed` pytest suite across 10 test modules).
3. **Phase 3 — Winner Finder & Demand Intelligence Engine (COMPLETED):**
   - Added configurable Winner Finder thresholds in `src/core/config.py` and `.env.example` (`WINNER_LOW_TICKET_MAX_PRICE_USD=50.00`, `WINNER_LOW_TICKET_MIN_PROFIT_USD=1.75`, `WINNER_HIGH_VELOCITY_REVIEWS_7D=3`, `WINNER_HIGH_VELOCITY_SALES_DELTA_24H=2`, `WINNER_LLM_CONFIDENCE_THRESHOLD=0.80`, `WINNER_SEED_SELLERS`).
   - Built independent package `src/modules/winner_finder/` (`schemas.py`, `discovery.py`, `demand.py`, `classifier.py`, `engine.py`, `evidence_card.py`):
     - Plati-First discovery (`api.digiseller.com/api/cataloguer/front/products` `sortBy=popular` `37799-80935`), Seed + 2-wave Auto-Discover Seller Spy (`plati.market/xml/seller_goods.asp`), canonical `(base_title, edition)` clustering, Xbox US matching (`search_xbox_product_by_title` + `DisplayCatalog v7.0`), and Option C competitor hydration (`PlatiAnalyzer` `suggest.ashx` + `/games/product/{id_cb}` + `block_goods_category_2.asp` + `list2` + paced `/data`).
     - Live demand velocity (`GET https://api.digiseller.ru/api/reviews`), `CompetitorPriceHistory` persistence, monotonic non-hidden `sales_delta_24h`, and 7-day `price_7d_min`/`price_7d_max`/`price_stability_score`.
     - Strict 4-layer deterministic + Groq JSON fallback classifier (`key_25digit`, `account`, `activation`, `dlc`, `service_or_bot`, `unknown`; benign `"1"` on first-entry titles; price anomaly signal + Pydantic-validated Groq JSON fallback with fail-closed behavior when key is missing, HTTP fails, confidence `< 0.80`, or non-key).
     - Two-stage Hard Gates + Tiered `< $50` High-Velocity Profit Rule (`src/core/pricing.py` locked) + Composite Ranking, staging `MarketOpportunity(status="pending_approval")` & `PLATI_COMP_CACHE:{xbox_product_id}` (including `excluded_pids`), plus bilingual Evidence Cards reusing `deal_cards.py` inline buttons.
   - Added local CLI runner `scripts/run_winner_finder.py` (`--max-candidates`, `--no-telegram`, `--no-llm`, `--output-json`, SQLite warning banner) and `tests/test_winner_finder.py` (`230 passed` pytest suite across 11 test modules).
4. **Phase 4 — Fail-Closed Pinned Repricer, Stocked Lot Accounting & Pilot Cutover Readiness (Code Complete — Ready for Pilot Cutover):**
   - Fail-closed stale/uncertain/no-competitor holds, admin-pinned & excluded competitor overrides (`/pin_comp`, `/exclude_comp`, inline `reprice_pin:` / `reprice_exclude:`), unpinned price anomaly rejection & deduplicated alerts, throttled `CompetitorPriceHistory` logging, bounded `AUDIT_REPRICER_OVERRIDES` ring buffer, stocked `InventoryLot` atomic decrement in `complete_order_delivery`, and `scripts/verify_system.py --pilot-check` Go/No-Go cutover checklist (`236` pytest tests passing).
5. **Live Publishing Polish Fixes (COMPLETED — `258 passed` pytest suite):**
   - **Game-Aware Plati Category Resolution (`deal_cards.py`, `client.py`):** Replaced hardcoded `DEFAULT_DIGISELLER_CATEGORY_ID = 20884` (GTA > Keys) and broken `get_platform_categories(1)` (`marketplace-2`) with strict 3-tier resolution (verified competitor `GET /api/products/{comp_id}/data` -> Digiseller `'plati'` category/subcategory dictionary token match -> safe generic `20887` `Activation keys > Games > Miscellaneous`), and displayed resolved Category Name + ID on Telegram Draft Preview and publish confirmations.
   - **Clean Non-Duplicated Titles (`listing_generator.py`):** Stripped embedded/trailing Xbox platform noise (`XBOX One & XBOX Series X|S`, `(Xbox One / Xbox Series X|S)`, `(Xbox)`) before EN/RU title construction and enforced `<= 100` chars while preserving `KEY` / `КЛЮЧ` and `(US)`.
   - **Optional `+$2` Activation Help Checkbox (`client.py`, `deal_cards.py`):** Verified against `#6445070` / Swagger `CreateProductParameterRequest`: removed invalid `"comment": None` schema violation, added 2-step `/api/products/options/{option_id}/variants` fallback + structured Digiseller `errors[]` code/message extraction, retried `product-0` lag (`_max_retries=2`), and logged/surfaced exact error codes & messages in Telegram publish confirmations.
6. **Live Winner Finder Resilience & CLI UX Fixes (`261 passed` pytest suite):**
   - **Non-ASCII Cookie & Header Sanitization (`_http.py`, `store_inventory.py`, `discovery.py`):** Added `_purge_non_ascii_cookies()` to strip non-ASCII cookies (e.g. `\u2019` from Plati game titles) before/after requests while preserving valid ASCII cookies (`__ddg1_`), plus ASCII header sanitization in `RateLimitedHttpClient._request()`.
   - **Per-Candidate Error Isolation & Live Progress (`schemas.py`, `discovery.py`, `engine.py`, `scripts/run_winner_finder.py`):** Wrapped per-candidate enrichment and evaluation in `try ... except Exception`, logging concise warnings and incrementing `skipped_errors`, and added `progress_cb` emitting flushed `[1/4]`–`[4/4]` progress lines.
   - **Vercel `/scan` Hint Update (`handlers.py`):** Updated `VERCEL=1` `/scan` guidance to point admins to `python scripts/run_winner_finder.py --max-candidates 40`.
7. **Automatic Unique-Code Portal, Delivery Confirmation & Chat Reply Fixes (`268 passed` pytest suite):**
   - **Real Digiseller Schema Verification (`client.py`):** Fixed `verify_unique_code()` to validate Digiseller's live `/api/purchases/unique-code/{code}` schema (`retval == 0`, valid `inv`/`id_goods`, `unique_code_state.state` in `{1, 2, 3, 5}`, rejecting refuted `state=4` or explicit `paid=0`) without requiring a non-existent `paid: 1` field, returning normalized `invoice_id`, `product_id`, `unique_code_state`, and `raw`.
   - **Official Unique-Code Delivery Confirmation (`client.py`, `assisted_fulfillment.py`):** Added `confirm_unique_code_delivery(unique_code)` (`PUT /api/purchases/unique-code/{code}/deliver?token=...`, tolerant of empty/non-JSON HTTP 200 and respecting `DRY_RUN`) and wired non-fatal confirmation into `complete_order_delivery()` for real 16-char hex codes (`^[A-F0-9]{16}$`).
   - **Portal & Poller Deduplication (`routes.py`):** Updated `/redeem` & `/api/order-status` to merge real `unique_code` onto existing poller-created `Order` rows by `invoice_id` without creating duplicate Orders or Telegram cards (immediately displaying delivered keys and confirming unconfirmed Digiseller delivery), while dispatching new portal-first orders immediately.
   - **Chat Fallback Auto-Capture & Verification Badge (`scheduler.py`, `assisted_fulfillment.py`):** Added chat `unique_code` extraction/verification for open `new`/`awaiting_code`/`processing` orders holding placeholder codes, and added `🔐 Unique Code: VERIFIED (...)` vs `⚠️ Unique Code: NOT CAPTURED YET (...)` badge to Telegram Fulfillment Cards.
   - **Empty HTTP 200 Chat Reply Fix & Auto-Verify Publish (`client.py`, `deal_cards.py`):** Enabled `allow_non_json_ok=True` on `reply_to_order_chat` (`POST /api/debates/v2`), and wired `verify_code: {auto_verify: true, verify_url: ".../redeem"}` into `create_uniquefixed_product` while keeping public descriptions free of `.vercel.app` URLs.

---

## Hybrid Production Topology

- **Vercel Serverless (`src/main.py`, `vercel.json` `maxDuration=60`)**:
  - **Telegram Webhook (`POST /api/telegram/webhook`, `GET /api/setup-webhook`)**: Handles all 29 admin commands (including `/link`, `/set_floor`, `/set_stock`, `/pin_comp`, `/exclude_comp`, `/reprice_off`, `/reprice_on`) and inline callbacks (`reprice_exclude:`, `reprice_pin:`, `autosync_unignore:`, `pause_listing:`) without polling; persists Draft Previews (`PUBLISH_DRAFT:{opp_id}`, 24h TTL), edit intents (`ADMIN_DRAFT_EDIT:{admin_id}`, `ADMIN_MANUAL_CODE:{admin_id}`, 1h TTL), and `PUBLISH_CREATED_PID:{opp_id}` in DB across cold starts.
  - **Fulfillment Portal (`src/modules/fulfillment_portal/routes.py`)**: `/redeem`, `/bonus`, `/api/order-status`, `/api/claim-bonus`.
  - **Fast Cron (`GET /api/cron/fast`, Bearer `CRON_SECRET`)**: Runs 5-minute `RepricerService` (editing single live dashboard `SystemSetting("REPRICER_LIVE_MSG_ID")` in-place with zero push spam, skipping `REPRICE_PAUSED:{pid}` listings, using `PLATI_COMP_CACHE:{xbox_product_id}` + 1 shared `POST /api/products/list2` batch + lightweight `block_goods_category_2.asp` undercut check in `< 10s`), direct `on_demand` sales poller dispatch via `dispatch_assisted_order()` (zero `.vercel.app` chat links; skips `stocked` listings), and `check_expiry_and_profit_guard()`.
  - **Guarded Scan Cron (`GET /api/cron/scan`)**: Lightweight 3-game fallback on `VERCEL=1`; Telegram `/scan` intentionally instructs the admin to run `scripts/run_winner_finder.py --max-candidates 40` locally when `VERCEL=1`.
- **Supabase PostgreSQL (`src/db/session.py`)**: Shared source of truth across Vercel and Local PC (`asyncpg`, SSL required).
- **Local Windows PC (`scripts/local_scan.py`)**: Full-catalog Xbox US + Plati.market Option C heavy scanner (no 60s timeout; up to 400 catalog candidates / 100 default games, `min_list_price=$14.99`), populating `PLATI_COMP_CACHE:{xbox_product_id}` and pushing Deal Cards directly to Telegram without polling.

---

## Core Foundation

- [x] `src/core/config.py` — `Settings` via `pydantic-settings` (`DRY_RUN=True`, `PAYOUT_CURRENCY="WMT"`, `REPRICER_INTERVAL_MINUTES=5`, `REPRICER_MAX_CACHE_AGE_HOURS=24`, `REPRICER_ANOMALY_COST_RATIO=0.45`, `REPRICER_ANOMALY_PEER_RATIO=0.60`, `CRON_SECRET`, `LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `WINNER_*` thresholds, business & safety limits)
- [x] `.env.example` — Documented environment configuration template (`REPRICER_INTERVAL_MINUTES=5`, `REPRICER_MAX_CACHE_AGE_HOURS=24`, `REPRICER_ANOMALY_COST_RATIO=0.45`, `REPRICER_ANOMALY_PEER_RATIO=0.60`, `CRON_SECRET`, `LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `WINNER_*`)
- [x] `requirements.txt` & `vercel.json` — Clean Vercel serverless Python dependency manifest (`asyncpg>=0.29`, FastAPI, aiogram, SQLAlchemy) and `src/main.py` `maxDuration=60` configuration
- [x] `src/core/pricing.py` — Pure `Decimal` financial engine (`calculate_net_profit`, `calculate_min_sell_price`, `select_best_ms_account`) — **LOCKED, DO NOT MODIFY**
- [x] `src/core/schemas.py` — Shared Pydantic v2 schemas (`CONTRACTS.md` §2)
- [x] `src/core/exceptions.py` — Platform exception hierarchy (`CONTRACTS.md` §9)
- [x] `src/db/models.py` — SQLAlchemy 2.0 ORM models (`MSAccount`, `XboxGame`, `MarketOpportunity`, `InventoryLot`, `CompetitorPriceHistory`, `DigisellerListing` with Phase 2 stocked/pinned columns, `Order`, `SteamBonusKey`, `SystemSetting`)
- [x] `migrations/002_phase2_inventory_and_history.sql` & `scripts/migrate_phase2.py` — Idempotent Phase 2 schema migration (`SCHEMA_VERSION=2`, zero-data-loss row-count verification, `--dry-run`, PostgreSQL + SQLite support)
- [x] `src/db/session.py` — Async SQLAlchemy engine (`normalize_database_url` for `postgres://`/`postgresql://` -> `postgresql+asyncpg://`, stripping `sslmode`/`pgbouncer`/`channel_binding`, `connect_args={"ssl": "require"}`, `pool_pre_ping=True`, and SQLite WAL/`busy_timeout` for SQLite only) + `get_session()`
- [x] `scripts/inspect_competitors.py` — Public Digiseller product inspector (`5957900.json`, `5997931.json`)
- [x] `CONTRACTS.md` — Authoritative module contracts synced with real Digiseller v1 & MS DisplayCatalog APIs
- [x] `tests/test_pricing_and_db.py` — 58 passing unit tests for pricing, config, account selection, and DB constraints

---

## Module A — `market_scanner` (`src/modules/market_scanner/`)

- [x] `src/modules/market_scanner/__init__.py` — Module public exports
- [x] `src/modules/market_scanner/_http.py` — Shared async `RateLimitedHttpClient` (semaphore, rate pacing, `Retry-After`, exponential backoff, `_purge_non_ascii_cookies()`, ASCII header sanitization)
- [x] `src/modules/market_scanner/_editions.py` — Shared canonical edition parser & strict matcher (`Standard`/`Standart`, `Deluxe`, `Ultimate`, `Ultra`, `Revolution`, `Galactic`, `Cross-Gen`, `Digital Version`, trailing connector cleanup, `allow_bundle` support for Bundle targets, `detect_description_edition_conflict()`)
- [x] `src/modules/market_scanner/xbox_catalog.py` — Xbox US Store Browse + Emerald pagination + DisplayCatalog v7.0 + `search_xbox_product_by_title()` (with Russian-to-English edition normalization `Стандартное` -> `Standard`, `Ультимативное` -> `Ultimate`, `Делюкс` -> `Deluxe`, parenthetical alias scoring, and `fetch_product_metadata_relaxed()` pre-order fallback for manual linking)
- [x] `src/modules/market_scanner/plati_analyzer.py` — Option C Hybrid Competitor Scanner (`plati.market/api/suggest.ashx` with Roman/`GTA 6`/`Grand Theft Auto 6` & Collection-base aliases + `/games/product/{ID_CB}` `#cat_selector` `id_c` plural `Xbox Codes` facets excluding `Upgrade` + `block_goods_category_2.asp` + parallel `api.digiseller.com/api/cataloguer/front/products` `37799-80935` + stopword-free Collection fallback + 1-call `POST /api/products/list2` pre-hydration + paced `/api/products/{id}/data` with `retval=5` retry, `options` credential/activation inspection, negation-safe platform regex, safe `shared account` regex, Collection/Bundle description DLC tolerance with foreign-collection/standalone-DLC rejection, `from_xbox_code_facet` provenance, and `refresh_cached_competitors()` for fast repricing)
- [x] `src/modules/market_scanner/store_inventory.py` — Shared `StoreOwnedIndex`, `load_live_store_owned_index()` (`seller_goods.asp` XML / `get_seller_goods()` + DB `DigisellerListing` + `AUTO_SYNC_IGNORED:*`), and canonical `(base_title, edition)` normalization used by `ScannerService` (`fetch_live_store=True`) and `WinnerFinderEngine`
- [x] `src/modules/market_scanner/scanner_service.py` — `ScannerService` & `run_scan_cycle()` (`SCAN_LOCK_UNTIL` self-healing DB lease, `XBOX_CATALOG_REFRESHED_AT` 6h cache, HTTP fetches before DB write, `PANIC_STOP` check, `XboxGame` upsert, live-store exclusion via `StoreOwnedIndex`, `check_expiry_and_profit_guard()`, `max(0, sales_count)` hidden-sales liquidity fix, `PLATI_COMP_CACHE:{xbox_product_id}` persistence, `$3.50` profit filtering, `score_deal` `-$0.10`, `pending_approval` staging)
- [x] `src/modules/market_scanner/repricer.py` — Fail-closed `calculate_breakeven_sell_price()`, `compute_reprice_decision()` & `RepricerService.run_reprice_cycle()` (per-listing `REPRICE_PAUSED:{pid}` opt-out, single live-edited Telegram dashboard `REPRICER_LIVE_MSG_ID` on scheduled runs with zero push spam, pinned & excluded competitor intelligence merging `PLATI_COMP_CACHE.excluded_pids` + `DIGISELLER_SELLER_ID`, `pinned_plati_id_cb`/`c`, 1 shared `POST /api/products/list2` batch + lightweight facet check `< 10s`, stocked `cost_basis_usd` @ `1.00` vs on-demand live Xbox cost, fail-closed `hold_stale`/`hold_uncertain`/`hold_no_competitor`, unpinned price anomaly rejection `<45%` cost or `<60%` peer median w/ deduplicated Telegram alerts & `[🚫 استبعاد]`/`[📌 تثبيت كمنافس]` buttons, 60m-throttled `CompetitorPriceHistory` snapshots, `AUDIT_REPRICER_OVERRIDES` 100-entry ring buffer, `$3.50` stop-loss / `LISTING_FLOOR:{pid}` >= breakeven)
- [x] `scripts/local_scan.py` — Local Windows PC full-catalog scanner (`max_games=100`, `min_list_price=$14.99`, `search_rows=80`, Option C paced `/data` hydration `concurrency=3`, `min_delay_s=0.25`, TopPaid+Deals up to 400 items, Supabase PostgreSQL connection, direct Telegram Deal Card push without bot polling)
- [x] `tests/test_market_scanner.py` — Mocked-HTTP & async SQLite unit tests covering all 7 forensic fixes, Option C hybrid discovery (`suggest` + facets + `cataloguer` + `list2` + `retval=5` retry + hidden `-1` sales + `PLATI_COMP_CACHE`), GTA VI plural `Xbox Codes`/aliases/`xboxigri` exclusion of `#6420751`, Collection/Bundle DLC tolerance (`Destiny 2: The Collection` / `GamingParadise` `$16.04`), SQLite WAL, and local scan defaults
- [x] `tests/test_repricer.py` — Unit tests for Phase 4 fail-closed stale/`list2`-failure/`no_competitor` holds, unpinned anomaly rejection + pinned acceptance + deduplicated alerts, `stocked` vs `on_demand` repricing & throttled `CompetitorPriceHistory`, `/pin_comp`, `/exclude_comp`, `reprice_pin:`/`reprice_exclude:` callbacks, `AUDIT_REPRICER_OVERRIDES` ring buffer, `verify_system.py --pilot-check` Go/No-Go & secret redaction, `/set_floor`, Option C fast path, cron dedup, `/auto_sync`, and baseline checks
- [x] `scripts/test_live_scan.py` — Read-only live API verification script (covering `Grand Theft Auto VI: Ultimate Edition` & `Destiny 2: The Collection`)
- [x] `scripts/verify_system.py` — Single Source-of-Truth Baseline Report & `--pilot-check` Phase 4 Go/No-Go checklist (git branch/commit, `DATABASE_URL` PostgreSQL + `SCHEMA_VERSION == "2"` check, active `MSAccount` count/balance/rates, active `DigisellerListing` mode/floor/pinned/excluded table w/ 0-pinned warning, `PANIC_STOP=false` + `/health` 200 + `DRY_RUN`, `AUTO_SYNC_IGNORED:*` partner safety count, redacted Groq LLM config presence, Digiseller auth, and `--probe-plati-api` / `--probe-llm`)

---

## Module B — `digiseller_client` (`src/modules/digiseller_client/`)

- [x] `src/modules/digiseller_client/__init__.py`
- [x] `src/modules/digiseller_client/auth.py` — `DigisellerAuth` (`POST /api/apilogin`, SHA-256 signature, 15-min token cache with 60s early refresh)
- [x] `src/modules/digiseller_client/client.py` — `DigisellerClient` implementing official Digiseller v1 endpoints:
  - [x] `POST /api/product/create/uniquefixed`
  - [x] `POST /api/product/edit/V2/status` & `POST /api/product/edit/prices` (tolerant `allow_non_json_ok=True` HTTP 200 parsing for empty/XML `<retval>0</retval>`/short `"OK"` Digiseller responses)
  - [x] `GET` / `PUT /api/product/content/code/count` (auto-generated `DigisellerCode` count)
  - [x] `POST /api/product/content/update/form` (`configure_delivery_form` / `update_delivery_form`: validated HTTP(S) `address`, `method="JSON"`, `encoding="UTF8"`, `options=True`, `answer=False`, non-fatal during publish with `product-0` lag retry)
  - [x] `POST /api/products/options` (`create_activation_help_option`: optional `+$2.00` bilingual `checkbox` parameter omitting invalid `comment=null` with 2-step `/variants` fallback & full `errors[]` extraction, non-fatal during publish)
  - [x] `POST /api/product/preview/add/images/{product_id}`
  - [x] `GET /api/dictionary/platforms/categories/{id}` (defaulting to `'plati'` with legacy `1 -> plati` fallback), `GET /api/dictionary/platforms/subcategories/{category_id}`, `GET /api/product/platform/category/add/{product_id}/{category_id}`
  - [x] `GET` / `POST /api/debates/v2` (order chat)
  - [x] `POST /api/seller-sells/v2` (seller sales formatted in MSK `UTC+3`)
  - [x] `GET /api/purchases/unique-code/{unique_code}` (payment verification)
  - [x] `POST /api/products/list2` (`base_currency=USD` fast bulk info)
  - [x] `POST /api/seller-goods` (`get_seller_goods` existing live listings sync) & `GET /api/products/{id}/data` (`get_product_data`)
- [x] `src/modules/digiseller_client/listing_generator.py` — `generate_listing_copy()` (strips embedded Xbox platform strings, enforces `<= 100`-char non-duplicated EN/RU titles preserving `KEY`/`КЛЮЧ` & `(US)`, clean Plati trust copy modeled on `#6445070` / `#6420751`, zero external portal / `.vercel.app` URLs, `https://www.xbox.com/en-us/redeem` only, `+$2` help note & continuous video notice, plus URL sanitizer on optional LLM output) & `generate_cover_image()` (Pillow downloader/dark fallback + `"XBOX SERIES X|S"`, `"25-DIGIT KEY"`, `"US • INSTANT"` badges)
- [x] `tests/test_digiseller_client.py` — Unit tests with `DRY_RUN` & mocked Digiseller v1 JSON
- [x] `tests/test_listing_generator.py` — Offline unit tests for `generate_listing_copy()` and `generate_cover_image()`

---

## Module C — `telegram_bot` (`src/modules/telegram_bot/`)

- [x] `src/modules/telegram_bot/__init__.py` — Module public exports
- [x] `src/modules/telegram_bot/_helpers.py` — Shared async DB/client/Telegram messaging helpers
- [x] `src/modules/telegram_bot/guards.py` — `AdminGuardMiddleware` & `AdminOnlyFilter` strictly gated by `TELEGRAM_ADMIN_ID`
- [x] `src/modules/telegram_bot/handlers.py` — 29 admin commands (`/start`, `/help`, `/status`, `/accounts`, `/add_acc` with manual/skip 2FA & direct proxy mode, `/import_accs`, `/add_steam_keys`, `/update_rate`, `/update_balance`, `/refill_plan`, `/retire_acc`, `/scan` with `SCAN_LOCK_UNTIL` DB lease & `VERCEL=1` redirect to `scripts/run_winner_finder.py --max-candidates 40`, `/check <game>` saving `PLATI_COMP_CACHE`, `/listings` displaying `[STOCKED qty@cost]` / `[ON-DEMAND]` & `[REPRICER PAUSED]` badges, floors & `Pinned: N | Excl: M`, `/set_floor <id> <price|auto>`, `/set_stock <id> <qty> <unit_cost_usd> [on_demand]`, `/pin_comp <id> <ids...|clear>`, `/exclude_comp <id> <ids...|clear>`, `/reprice_off <id>`, `/reprice_on <id>`, `/sync_listings`, `/link <pid> <price|url>`, `/auto_sync`, `/unignore`, `/ignore_partner`, `/reprice`, `/panic_stop`, `/resume`, `/cancel`) + inline `reprice_pin:`, `reprice_exclude:`, `pause_listing:`, `autosync_unignore:` callbacks logging `AUDIT_REPRICER_OVERRIDES` *(sub-router refactoring intentionally deferred until post-Pilot)*
- [x] `src/modules/telegram_bot/deal_cards.py` — `format_deal_card` (Xbox/Plati inspection links), `send_deal_card`, strict 3-tier game-aware Plati category resolver (`competitor /data -> 'plati' dictionary -> generic 20887`) shown on Draft Preview & publish confirmation, bulletproof 2-step Draft Preview & Edit flow (`preview:`, `confirm_pub:`, `draft_edit_price:`, `draft_edit_title:`, `draft_edit_desc:`, `draft_cancel:`) backed by Supabase `SystemSetting` (`PUBLISH_DRAFT`, `ADMIN_DRAFT_EDIT`, `PUBLISH_CREATED_PID` verified live before reuse, `1.5s` create-indexing wait, `2.0s` `product-0` lag retry, non-fatal `configure_delivery_form` & explicit-error `+$2` activation help option), `DRY_RUN` preview summaries
- [x] `src/modules/telegram_bot/scheduler.py` — `BotScheduler` (`AsyncIOScheduler`): 30m Market Scan & Expiry Guard + hourly 24h quota reset & Low-Balance Guard (skipping `stocked` listings) + 2m Digiseller Sales Poller dispatching active `on_demand` sales directly via `dispatch_assisted_order()` (zero `.vercel.app` chat links; skips `stocked`) + 5m Competitive Auto-Repricer (`REPRICER_INTERVAL_MINUTES`)
- [x] `src/modules/telegram_bot/bot.py` — `create_bot_and_dispatcher()` & `main()` registering 29 `ADMIN_COMMANDS`, routers & scheduler lifecycle hooks
- [x] `tests/test_telegram_handlers.py` — Unit tests for admin guards, operational commands, FSM account wizard, and `/panic_stop`
- [x] `tests/test_telegram_deals_scheduler.py` — Unit tests for Deal Cards, callbacks, custom price FSM, `/scan`, Expiry Guard, quota reset, and Low-Balance Guard

---

## Module D — `fulfillment_portal` (`src/modules/fulfillment_portal/`)

- [x] `src/modules/fulfillment_portal/__init__.py` — Module D public exports
- [x] `src/modules/fulfillment_portal/main.py` — FastAPI app factory (`create_app`, `app`) with Jinja2 templates and `app.state` DI
- [x] `src/modules/fulfillment_portal/routes.py` & `templates/redeem.html` — `/health`, `/redeem?uniquecode=...`, `/bonus`, `/api/order-status`, `/api/claim-bonus`, `POST /api/telegram/webhook`, `GET /api/setup-webhook`, `GET /api/cron/fast` (exposing `dashboard_edited`, `skipped_paused_count`, `notification_suppressed`), `GET /api/cron/scan`, dark bilingual RU/EN UI without key leakage in HTML, idempotent `unique_code`, strict 1-per-order complimentary Steam bonus key claiming with zero positive-review gating
- [x] `src/main.py` — Exports top-level FastAPI `app` for Vercel serverless (lifespan DB init + `app.state` sharing) alongside unified local CLI runner (`python -m src.main`)
- [x] `tests/test_fulfillment_portal.py` — `ASGITransport` integration tests for `/health`, `/redeem`, `/api/order-status`, `/api/claim-bonus` (no review gating + strict 1-per-order idempotency), `/add_steam_keys`, `/status`, `/api/cron/fast`, `/api/cron/scan`, and 2m chat redirect worker

---

## Module E — `ms_gifter_worker` (`src/modules/ms_gifter_worker/`)

- [x] `src/core/crypto.py` — Fernet encryption/decryption helpers (`ENCRYPTION_KEY`)
- [x] `src/modules/ms_gifter_worker/__init__.py` — Module E public exports
- [x] `src/modules/ms_gifter_worker/account_parser.py` — Bulk Outlook OAuth2 (`email|pass|refresh_token|client_id[|proxy|bal|rate]`), TOTP parser, & manual-mode (`encode_manual_secret()`, `direct://{email}`) JSON credential encoding + Fernet encryption, duplicate-safe DB bulk import (`/import_accs` & `/add_acc`)
- [x] `src/modules/ms_gifter_worker/outlook_oauth.py` — `OutlookOAuthReader`: OAuth2 token refresh (`login.microsoftonline.com`), IMAP `XOAUTH2` (`outlook.office365.com:993`) + Graph `/me/messages` fallback, 25-char Xbox gift key & 4–8 digit security OTP extraction, `DRY_RUN` simulation
- [x] `src/modules/ms_gifter_worker/assisted_fulfillment.py` — `dispatch_assisted_order`, mobile-first Admin Fulfillment Card (Xbox Store & MS Order History URL buttons, tap-to-copy credentials, primary manual entry & switch account, secondary Outlook OAuth2 auto-capture/OTP for `outlook_oauth2` accounts), `complete_order_delivery` (idempotent `FOR UPDATE` balance/quota updates + `InventoryLot.quantity_remaining` atomic decrement & lot-exhausted notice without double-charging `MSAccount.balance_usd` for `stocked` listings + auto-retire `< $1.00` to `disabled`/`retired_zeroed` + Digiseller chat key & RU/EN complimentary bonus gift / honest-review invite)
- [x] `tests/test_ms_gifter_worker.py` — Unit tests for parser/encryption, regex extraction, OAuth/IMAP/Graph & `DRY_RUN`, dispatch, idempotent delivery, stocked `InventoryLot` decrement & exhausted notice, honest-review compliance wording, and account switching

---

## Module F — `winner_finder` (`src/modules/winner_finder/`)

- [x] `src/modules/winner_finder/schemas.py` — Pydantic v2 contracts (`LLMClassificationResult`, `PlatiRawListing`, `DiscoveredCandidateCluster`, `ClassificationVerdict`, `DemandMetrics`, `WinnerCandidateEvaluation`, `DiscoveryStats`, `WinnerFinderReport`)
- [x] `src/modules/winner_finder/discovery.py` — `PlatiFirstDiscovery`: widened Source A (`cataloguer/front/products` `sortBy=popular` up to 6 pages / 600 items), Source B (`seller_goods.asp` up to 15 seed + 2-wave auto-discovered sellers x 200 items/seller), Source D Xbox US Active Deals Cross-Feed (`fetch_deals_and_top_games`), live-store exclusion via `StoreOwnedIndex`, canonical `(base_title, edition)` clustering, Source C Xbox US matching + Option C competitor collection (`PlatiAnalyzer`)
- [x] `src/modules/winner_finder/demand.py` — `fetch_product_reviews_7d()` (`GET /api/reviews`), `record_competitor_snapshots()` (`CompetitorPriceHistory`), and `compute_historical_demand_metrics()` (`sales_delta_24h`, `price_7d_min`/`max`, `price_stability_score`)
- [x] `src/modules/winner_finder/classifier.py` — `FourLayerClassifier` & `GroqClassifierClient`: 4-layer deterministic + Pydantic-validated Groq JSON fallback (fail-closed on missing key, HTTP error, `< 0.80` confidence, or non-`key_25digit`)
- [x] `src/modules/winner_finder/engine.py` — `WinnerFinderEngine`, `evaluate_profit_tier()`, `rank_winners()`: full live-store exclusion (`StoreOwnedIndex` + Gate 5), Hard Gates + Tiered `< $50` High-Velocity `$1.75` vs Standard `$3.50` profit rule via locked `src/core/pricing.py`, composite ranking, `MarketOpportunity(status="pending_approval")`, and `PLATI_COMP_CACHE:{xbox_product_id}` (with `excluded_pids`)
- [x] `src/modules/winner_finder/evidence_card.py` — `format_evidence_card()` & `send_evidence_card()` bilingual AR/EN Evidence Cards reusing `deal_cards.py` inline controls
- [x] `scripts/run_winner_finder.py` — Local CLI runner (`--max-candidates 100` default, `--no-telegram`, `--no-llm`, `--output-json`, SQLite warning banner, live flushed `[1/4]`–`[4/4]` progress, Source D & store-owned exclusion summary)
- [x] `tests/test_winner_finder.py` — Comprehensive tests for widened 6-page / 15-seller / Source D discovery, full live-store exclusion (`WinnerFinderEngine` + `ScannerService`), 4-layer classifier traps & benign `"1"`, selective fail-closed Groq fallback, tiered profit gates, `CompetitorPriceHistory` + `sales_delta_24h`, and Evidence Cards
