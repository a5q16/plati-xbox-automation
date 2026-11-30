# PROGRESS.md — Plati Arbitrage Platform Implementation Tracker

> **Handoff Status:** Core Foundation (including `src/core/crypto.py`), Module A (`market_scanner`), Module B (`digiseller_client`, including `listing_generator.py`), Module C (`telegram_bot`, including `deal_cards.py`, `scheduler.py`, `/import_accs`, `/add_steam_keys`, and fulfillment router wiring), Module D (`fulfillment_portal` FastAPI + Jinja2 portal & unified `src/main.py` runner), and Module E (`ms_gifter_worker` Assisted Manual Fulfillment + Outlook OAuth2 Auto-Capture) are all complete and verified with `pytest`. Ready for end-to-end staging validation.

---

## Core Foundation

- [x] `src/core/config.py` — `Settings` via `pydantic-settings` (`DRY_RUN=True`, `PAYOUT_CURRENCY="WMT"`, `REPRICER_INTERVAL_MINUTES=5`, `CRON_SECRET`, business & safety limits)
- [x] `.env.example` — Documented environment configuration template (`REPRICER_INTERVAL_MINUTES=5`, `CRON_SECRET`)
- [x] `requirements.txt` & `vercel.json` — Clean Vercel serverless Python dependency manifest (`asyncpg>=0.29`, FastAPI, aiogram, SQLAlchemy) and `src/main.py` `maxDuration=60` configuration
- [x] `src/core/pricing.py` — Pure `Decimal` financial engine (`calculate_net_profit`, `calculate_min_sell_price`, `select_best_ms_account`) — **LOCKED, DO NOT MODIFY**
- [x] `src/core/schemas.py` — Shared Pydantic v2 schemas (`CONTRACTS.md` §2)
- [x] `src/core/exceptions.py` — Platform exception hierarchy (`CONTRACTS.md` §9)
- [x] `src/db/models.py` — SQLAlchemy 2.0 ORM models (`MSAccount`, `XboxGame`, `MarketOpportunity`, `DigisellerListing`, `Order`, `SteamBonusKey`, `SystemSetting`) — **LOCKED, DO NOT MODIFY**
- [x] `src/db/session.py` — Async SQLAlchemy engine (`normalize_database_url` for `postgres://`/`postgresql://` -> `postgresql+asyncpg://`, stripping `sslmode`/`pgbouncer`/`channel_binding`, `connect_args={"ssl": "require"}`, `pool_pre_ping=True`, and SQLite WAL/`busy_timeout` for SQLite only) + `get_session()`
- [x] `scripts/inspect_competitors.py` — Public Digiseller product inspector (`5957900.json`, `5997931.json`)
- [x] `CONTRACTS.md` — Authoritative module contracts synced with real Digiseller v1 & MS DisplayCatalog APIs
- [x] `tests/test_pricing_and_db.py` — 58 passing unit tests for pricing, config, account selection, and DB constraints

---

## Module A — `market_scanner` (`src/modules/market_scanner/`)

- [x] `src/modules/market_scanner/__init__.py` — Module public exports
- [x] `src/modules/market_scanner/_http.py` — Shared async `RateLimitedHttpClient` (semaphore, rate pacing, `Retry-After`, exponential backoff)
- [x] `src/modules/market_scanner/_editions.py` — Shared canonical edition parser & strict matcher (`Standard` vs `Deluxe` vs `Ultimate`, etc.)
- [x] `src/modules/market_scanner/xbox_catalog.py` — Xbox US Store Browse + Emerald pagination + DisplayCatalog v7.0 (`bigIds`, `market=US`, `languages=en-US`) + `search_xbox_product_by_title()` via public US autosuggest endpoint, handling split `Purchase`/`Gift` availabilities and excluding currency packs, F2P games, trials, PC-only, Game Pass/EA Play remediations, and non-giftable items
- [x] `src/modules/market_scanner/plati_analyzer.py` — Plati.market public search (`plati.io/api/search.ashx`, `pagesize=100`, clean base query without over-restricting `"Standard Edition"`), USD price-ascending pre-sort before `max_detail_fetches=30`, Digiseller `/api/products/{id}/data` hydration, Digital-Key-Only filter (rejecting account activation, rent, shared, home, offline, P1/P2/P3, foreign regions, VPN), OOS (`is_available == 0`) & own-seller exclusion, exact edition matching, top-5 cheapest key sorting
- [x] `src/modules/market_scanner/scanner_service.py` — `ScannerService` & `run_scan_cycle()` (`_scan_lock` concurrency guard, all HTTP fetches completed before DB write transaction, `PANIC_STOP` check, `XboxGame` upsert, `listings_to_pause` expiry/margin guard, effective `funding_rate`, liquidity & `$3.50` profit filtering, `pending_approval` staging)
- [x] `src/modules/market_scanner/repricer.py` — `compute_reprice_decision()` & `RepricerService.run_reprice_cycle()` (competitive `$0.02` undercutting, upward bounce-back price recovery, mathematical `$3.50` stop-loss floor via `calculate_min_sell_price`, own-seller & out-of-stock exclusion, bulk Digiseller updates, immediate Telegram alerts to `TELEGRAM_ADMIN_ID` with competitor name/price, floor & net profit, plus inline `[⏸️ إيقاف الإعلان مؤقتاً]` stop-loss alerts)
- [x] `tests/test_market_scanner.py` — Mocked-HTTP & async SQLite unit tests (including price-first pre-sort, OOS/own-seller filtering, Standard Edition query cleanup, SQLite WAL/`busy_timeout=30000`, non-blocking HTTP before DB write, and concurrent `/scan` lock guard)
- [x] `tests/test_repricer.py` — Unit tests for auto-repricer stop-loss, bounce-back recovery, filtering, scheduler job, `/listings`, `/auto_sync`, `search_xbox_product_by_title`, `/sync_listings`, `/reprice`, admin price/stop-loss alerts, Supabase/SQLite DB engine config, and `verify_system.py`
- [x] `scripts/test_live_scan.py` — Read-only live API verification script
- [x] `scripts/verify_system.py` — Read-only system readiness & health diagnostic script (`.env` + non-`example.com` `PORTAL_BASE_URL`, Fernet round-trip, DB counts, Digiseller `/api/apilogin` + `/api/token/perms`, and portal `/health`)

---

## Module B — `digiseller_client` (`src/modules/digiseller_client/`)

- [x] `src/modules/digiseller_client/__init__.py`
- [x] `src/modules/digiseller_client/auth.py` — `DigisellerAuth` (`POST /api/apilogin`, SHA-256 signature, 15-min token cache with 60s early refresh)
- [x] `src/modules/digiseller_client/client.py` — `DigisellerClient` implementing official Digiseller v1 endpoints:
  - [x] `POST /api/product/create/uniquefixed`
  - [x] `POST /api/product/edit/V2/status` (consume `ScannerService` `listings_to_pause` alerts)
  - [x] `POST /api/product/edit/prices` (bulk price updates)
  - [x] `GET` / `PUT /api/product/content/code/count` (auto-generated `DigisellerCode` count)
  - [x] `POST /api/product/content/update/form` (buyer redirect URL `?uniquecode=...`)
  - [x] `POST /api/product/preview/add/images/{product_id}`
  - [x] `GET /api/dictionary/platforms/categories/{id}`, `GET /api/dictionary/platforms/subcategories/{category_id}`, `GET /api/product/platform/category/add/{product_id}/{category_id}`
  - [x] `GET` / `POST /api/debates/v2` (order chat)
  - [x] `POST /api/seller-sells/v2` (seller sales)
  - [x] `GET /api/purchases/unique-code/{unique_code}` (payment verification)
  - [x] `POST /api/products/list2` (`base_currency=USD` fast bulk info)
  - [x] `POST /api/seller-goods` (`get_seller_goods` existing live listings sync) & `GET /api/products/{id}/data` (`get_product_data`)
- [x] `src/modules/digiseller_client/listing_generator.py` — `generate_listing_copy()` (bilingual RU/EN SEO templates + optional OpenAI-compatible endpoint via `LLM_API_KEY`) & `generate_cover_image()` (Pillow downloader/dark fallback + `"XBOX SERIES X|S"`, `"25-DIGIT KEY"`, `"US • INSTANT"` badges)
- [x] `tests/test_digiseller_client.py` — Unit tests with `DRY_RUN` & mocked Digiseller v1 JSON
- [x] `tests/test_listing_generator.py` — Offline unit tests for `generate_listing_copy()` and `generate_cover_image()`

---

## Module C — `telegram_bot` (`src/modules/telegram_bot/`)

- [x] `src/modules/telegram_bot/__init__.py` — Module public exports
- [x] `src/modules/telegram_bot/_helpers.py` — Shared async DB/client/Telegram messaging helpers
- [x] `src/modules/telegram_bot/guards.py` — `AdminGuardMiddleware` & `AdminOnlyFilter` strictly gated by `TELEGRAM_ADMIN_ID`
- [x] `src/modules/telegram_bot/handlers.py` — Admin commands (`/start`, `/help`, `/status`, `/accounts`, `/add_acc` with optional 2FA/proxy, `/import_accs`, `/add_steam_keys`, `/update_rate`, `/update_balance`, `/refill_plan`, `/retire_acc`, `/scan` with `_scan_lock` guard, `/listings`, `/auto_sync`, `/sync_listings`, `/reprice`, `/panic_stop`, `/resume`, `/cancel`) + inline `[⏸️ إيقاف الإعلان مؤقتاً]` and `/auto_sync` Ignore/Review callbacks
- [x] `src/modules/telegram_bot/deal_cards.py` — `format_deal_card` (Xbox/Plati inspection links), `send_deal_card`, 2-step Draft Preview & Edit flow (`preview:`, `confirm_pub:`, `draft_edit_price:`, `draft_edit_title:`, `draft_edit_desc:`, `draft_cancel:`), strict `settings.PORTAL_BASE_URL` wiring + `example.com` warning, RU/EN + Pillow cover publishing via `listing_generator` & `DigisellerClient`, `DRY_RUN` preview summaries
- [x] `src/modules/telegram_bot/scheduler.py` — `BotScheduler` (`AsyncIOScheduler`): 30m Market Scan & Expiry Guard + hourly 24h quota reset & Low-Balance Guard + 2m Digiseller Sales Chat Redirect Worker + 5m Competitive Auto-Repricer (`REPRICER_INTERVAL_MINUTES`)
- [x] `src/modules/telegram_bot/bot.py` — `create_bot_and_dispatcher()` & `main()` wiring admin, deal-card, and assisted-fulfillment routers + scheduler startup/shutdown hooks
- [x] `tests/test_telegram_handlers.py` — Unit tests for admin guards, operational commands, FSM account wizard, and `/panic_stop`
- [x] `tests/test_telegram_deals_scheduler.py` — Unit tests for Deal Cards, callbacks, custom price FSM, `/scan`, Expiry Guard, quota reset, and Low-Balance Guard

---

## Module D — `fulfillment_portal` (`src/modules/fulfillment_portal/`)

- [x] `src/modules/fulfillment_portal/__init__.py` — Module D public exports
- [x] `src/modules/fulfillment_portal/main.py` — FastAPI app factory (`create_app`, `app`) with Jinja2 templates and `app.state` DI
- [x] `src/modules/fulfillment_portal/routes.py` & `templates/redeem.html` — `/health`, `/redeem?uniquecode=...`, `/bonus`, `/api/order-status`, `/api/claim-bonus`, `POST /api/telegram/webhook`, `GET /api/setup-webhook`, `GET /api/cron/fast`, `GET /api/cron/scan`, dark bilingual RU/EN UI without key leakage in HTML, idempotent `unique_code` & strict 1-per-order Steam bonus key claiming
- [x] `src/main.py` — Exports top-level FastAPI `app` for Vercel serverless (lifespan DB init + `app.state` sharing) alongside unified local CLI runner (`python -m src.main`)
- [x] `tests/test_fulfillment_portal.py` — `ASGITransport` integration tests for `/health`, `/redeem`, `/api/order-status`, `/api/claim-bonus`, `/add_steam_keys`, `/status`, and 2m chat redirect worker

---

## Module E — `ms_gifter_worker` (`src/modules/ms_gifter_worker/`)

- [x] `src/core/crypto.py` — Fernet encryption/decryption helpers (`ENCRYPTION_KEY`)
- [x] `src/modules/ms_gifter_worker/__init__.py` — Module E public exports
- [x] `src/modules/ms_gifter_worker/account_parser.py` — Bulk Outlook OAuth2 (`email|pass|refresh_token|client_id[|proxy|bal|rate]`) & TOTP parser, JSON credential encoding + Fernet encryption, duplicate-safe DB bulk import (`/import_accs`)
- [x] `src/modules/ms_gifter_worker/outlook_oauth.py` — `OutlookOAuthReader`: OAuth2 token refresh (`login.microsoftonline.com`), IMAP `XOAUTH2` (`outlook.office365.com:993`) + Graph `/me/messages` fallback, 25-char Xbox gift key & 4–8 digit security OTP extraction, `DRY_RUN` simulation
- [x] `src/modules/ms_gifter_worker/assisted_fulfillment.py` — `dispatch_assisted_order`, mobile-first Admin Fulfillment Card (Xbox Store & MS Order History URL buttons, tap-to-copy credentials, primary manual entry & switch account, secondary Outlook OAuth2 auto-capture/OTP for `outlook_oauth2` accounts), `complete_order_delivery` (idempotent `FOR UPDATE` balance/quota updates + auto-retire `< $1.00` to `disabled`/`retired_zeroed` + Digiseller chat key & RU/EN review bonus invite)
- [x] `tests/test_ms_gifter_worker.py` — Unit tests for parser/encryption, regex extraction, OAuth/IMAP/Graph & `DRY_RUN`, dispatch, idempotent delivery, and account switching
