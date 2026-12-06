# RESEARCH_SEARCH_ENGINE.md — Plati.market Search Forensics & Architecture Blueprint

> **Status:** `IMPLEMENTED` (Option C Phases 1–3, Russian Title Matching, `/auto_sync` Undo/Manual Link, Repricer Deduplication & `/set_floor` Safe Breakeven Guard implemented; verified with `220 passed` pytest suite + 4/4 live reference game & fast-cache benchmarks; `src/core/pricing.py` & `src/db/models.py` untouched)  
> **Date:** 2026-12-06  
> **Scope:** Module A (`src/modules/market_scanner/plati_analyzer.py`, `_editions.py`, `xbox_catalog.py`, `scanner_service.py`, `repricer.py`, `scripts/local_scan.py`) & Module C (`src/modules/telegram_bot/handlers.py`, `bot.py`)  
> **Hard Constraints & Roadmap:** `src/core/pricing.py` and `src/db/models.py` remain **LOCKED** during Phase 1 (`Operational Baseline & Compliance Cleanup`). Heavy Market Scanner runs on the owner's local Windows PC; Telegram Webhook, Fulfillment Portal, and `/api/cron/fast` Repricer run on **Vercel + Supabase PostgreSQL**. Phase 1 `--probe-plati-api` findings (`api.digiseller.com/api/cataloguer/front/products?sortBy=popular`, `plati.market/feed_games.yml`, `api.digiseller.ru/api/reviews`, `api.digiseller.ru/api/seller-goods`) extend this Option C architecture directly into the Phase 3 Winner Finder (see [PROGRESS.md](PROGRESS.md)).

---

## 1. Executive Diagnosis (Live Forensic Audit on 4 Reference Games)

Live read-only diagnostic probes run on 2026-12-02 against `https://plati.io/api/search.ashx`, `https://api.digiseller.ru/api/products/{id}/data`, `https://api.digiseller.ru/api/products/list2`, `https://api.digiseller.com/api/cataloguer/front/products`, `https://plati.market/api/suggest.ashx`, `https://plati.market/games/product/{id_cb}`, and `https://plati.market/asp/block_goods_category_2.asp` uncovered **seven structural root causes** explaining why `PlatiAnalyzer` misses true #1 competitors and surfaces false deals (DLCs, activations):

### Systemic Bugs Identified Across `plati_analyzer.py` & `_editions.py`

1. **`plati.io/api/search.ashx` ignores `order=price` and caps `pagesize` at 100 (`plati_analyzer.py:667-674`):**
   - Although `_search_raw_candidates()` requests `order="price"` and `pagesize=500`, `search.ashx` always returns **`Pagesize=100`** items ordered roughly by **Digiseller `id` ascending**, NOT price.
   - Only `pagenum=1` is fetched (`plati_analyzer.py:672`), so for popular games (`total=361` to `933`), any listing with a newer/higher Digiseller ID on pages 2–10 is **invisible** to `PlatiAnalyzer`.
2. **`early_exit_target = 3` + `max_detail_fetches = 10` compounds pre-filter leaks (`plati_analyzer.py:636, 803-854`):**
   - `PlatiAnalyzer` hydrates at most `10` pre-filtered items and immediately aborts once `3` items pass `is_valid_xbox_key_listing()`.
   - When false-cheap accounts (`$2.40–$5.69`) pass pre-filtering, they burn `4–6` of the `10` `/data` fetches; when named DLCs (`$8.34–$9.48`) pass validation, they fill the `3` slots and terminate scanning before true base-game keys (`$19.99+`) are ever checked.
3. **Named DLCs & Cosmetic Sets bypass `_DLC_OR_SUB_RE` (`plati_analyzer.py:80-86, 324, 401-440`):**
   - `_DLC_OR_SUB_RE` only checks generic words (`dlc`, `add-on`, `expansion`, `season pass`, `pack`, etc.) against `listing_title` inside `_titles_match_game()`.
   - Named story expansions (`Blood and Wine`, `Hearts of Stone`) and cosmetic DLCs (`The Wasp Hunter Set`, `The Reaver Set`) pass `_titles_match_game()`, AND `is_valid_xbox_key_listing()` **never checks `_DLC_OR_SUB_RE` against `listing_description`**, even when `product["info"]` explicitly declares `PRODUCT TYPE - ADD-ON`.
4. **False description rejection on innocent word `"shared"` (`plati_analyzer.py:143, 433-434`):**
   - `_STRICT_DESC_REJECT_RE` uses bare `\bshared\b`, rejecting legitimate 25-digit keys whose official store synopsis mentions `"the shared living world of Red Dead Online"`.
   - Meanwhile, boilerplate `"Xbox Home Console feature is available"` on legitimate key sellers (`4402295`, `4405508`) triggers `\bhome\s+console\b` (`plati_analyzer.py:145`).
5. **False title rejection on negated platform `(не steam)` (`plati_analyzer.py:72-77, 374-376`):**
   - `_OTHER_PLATFORM_TITLE_RE` checks `\bsteam\b` without stripping negations like `(не steam)` / `(not steam)` / `(no steam)`, falsely dropping legitimate keys such as `ossis` (`4748139`).
6. **`product["options"]` is completely ignored (`plati_analyzer.py:536-537`):**
   - `parse_product_data_payload()` only reads `info` + `add_info`. Sellers like `Blvckgamer` (`5493519`, `$28.89`) and `DiscountStore` (`6259258`, `$8.99`; `6263686`, `$13.99`) hide account-credential fields (`"Email Xbox profile"`, `"Pass Xbox profile"`) or `"activation on my Microsoft account"` inside `product["options"]` (`label`, `comment`, `variants[].text`).
7. **Title-only Xbox signal drops clean-titled keys + burst `retval=5` + `sales=-1` bug:**
   - Clean titles inside Plati's `Xbox Code` game facets (e.g., `FreshKeys` `5646372` `"ARC Raiders"` at `$15.75`, `Pepogames12` `5968358` `"ARC Raiders"` at `$15.87`) lack `"Xbox"` in the title and are rejected at `plati_analyzer.py:387` (`missing_xbox_platform_signal`), even though `info` explicitly lists `Platforms: PC, Xbox Series X|S` and Plati places them in `Xbox Code Standard Edition`.
   - `_prefilter_search_item` (`plati_analyzer.py:592-625`) fails to reject bilingual mismatches when `name` lacks digits and `name_eng` has currency-pack digits (e.g., `5518443` Raider Tokens).
   - High-concurrency `/data` bursts (`max_concurrency=8`) occasionally trigger Digiseller `retval=5` / empty-body throttling on valid products (`5871581`, `5530119`, `6399419` all succeeded with `retval=0` when paced at `0.35s`).
   - Hidden sales (`statistics.sales_hidden == 1`) return `sales = -1`; `scanner_service.py:1228` sums `c.sales_count` directly, causing `-1` to subtract from total liquidity.

---

### Probe Results for the 4 Reference Games

#### 1. `Red Dead Redemption 2: Ultimate Edition`
- **Plati Web UI Ground Truth:** `$15.98` (`NeMeNi`), `$16.15` (`LMAO_94`), `$16.67` (`GameSales` / `GamesSales`, live `$16.65` due to UAH/RUB FX).
- **Current `PlatiAnalyzer` Output:** `#1 $15.98 (NeMeNi, 3155139)`, `#2 $16.15 (LMAO_94, 3361776)`, **`#3 $16.99 (KomolovA, 3266637)`** — **`GamesSales` (`3426111`) was dropped.**
- **Did true #1/#2/#3 appear in `search.ashx` (`pagenum=1`)?**
  - **YES** (out of 581 total items across 6 pages, page 1 returned 100 items): `3155139` (`idx=30`), `3361776` (`idx=39`), `3426111` (`idx=45`). Newer/higher-ID listings like `5908499` (`VIA.GAMES`, `$18.06`, `page=3 idx=277`) and `6048615` (`Dandelions`, `$17.85`, `page=5 idx=484`) were missing from page 1 due to the ignored `order=price` and `100`-item cap.
- **Exact drop reason for #3 (`3426111`, `GamesSales`, `$16.65`):**
  - Passed `_prefilter_search_item()` (`(True, None)`), hydrated via `/data`, then **dropped by `is_valid_xbox_key_listing()` at `plati_analyzer.py:433-434` (`rejected_description_keyword`)**: `_STRICT_DESC_REJECT_RE` (`plati_analyzer.py:143`, `\bshared\b`) matched `"shared living world of Red Dead Online"` in Rockstar's synopsis.
  - Meanwhile, 4 cheap non-key listings (`4130143` `$3.01`, `2665202` `$5.47`, `2675856` `$5.47`, `3257625` `$5.47`) passed pre-filter and wasted 4 of the 10 `/data` fetch slots before failing on description.

#### 2. `Warhammer 40,000: Space Marine 2`
- **Plati Web UI Ground Truth:** `$16.90` (`Gamesfor_Xbox`).
- **Current `PlatiAnalyzer` Output:** `#1 $16.90 (Gamesfor_Xbox, 5052678, sales=44)`, `#2 $16.99 (NeMeNi, 3318285)`, `#3 $17.89 (XboxCodeShop, 4629574)`.
- **Did true #1 (`5052678`) appear in `search.ashx` (`pagenum=1`)?**
  - **YES** (`idx=56` out of 100 on `pagenum=1`; `total=933` across `Totalpages=10`), strictly because `5052678` happened to sit inside the oldest/lowest-ID 100 items (`id` `3265534..5839676`). Newer listings (`5678012` `$24.07` `page=6`, `6351524` `$24.34` `page=7`) were absent from page 1.
- **Key Risk Exposed:** On Plati Web UI (`Xbox Code` facet `id_c=7704` and Cataloguer `Xbox + Keys`), `DiscountStore` has `$8.99` (`6259258`) and `$10.99` (`6241100`) above `Gamesfor_Xbox` `$16.90`. `6241100` is rejected on edition (`1-Year Anniversary`), while `6259258` is an account activation whose `"New account"` regions and `"activation on my Microsoft account"` disclaimer live primarily in `product["options"]` (plus `info` `"To any account"`).

#### 3. `The Witcher 3: Wild Hunt — Remastered`
- **Plati Web UI Search (`Platform: Xbox + Content type: Keys + Sort: Cheap first`) Ground Truth:** `$19.99` (`IgorDeRish`, `2732373`), `$21.31` (`sosimple`, `3802741`), `$22.93` (`ossis`, `4748139`, live `$22.62`).
  - *(Critical discovery: On Plati's `/games/the-witcher-3-wild-hunt/467/` facet `id_c=6331` and Cataloguer `Platform=Xbox` without `Content type=Keys`, even cheaper legitimate Xbox Remastered keys exist: `NeMeNi` `3112741` `$15.99`, `LMAO_94` `3499704` `$16.00`, `GamesSales` `3511635` `$16.57` — omitted from the Web Search `Keys` filter only because those sellers did not populate optional tag `37800-80939`!)*
- **Current `PlatiAnalyzer` Output (Catastrophic Failure):**
  - **`#1 $8.34 (GamesSales, 5587025)` — `THE WITCHER 3: WILD HUNT – BLOOD AND WINE` (FALSE DEAL: Expansion DLC!)**
  - **`#2 $9.48 (GamingParadise, 4018026)` — `THE WITCHER 3: WILD HUNT – BLOOD AND WINE` (FALSE DEAL: Expansion DLC!)**
  - `#3 $15.99 (NeMeNi, 3112741)` — valid key, which hit `early_exit_target = 3` and stopped the scan.
- **Exact Root Causes:**
  1. **`5587025` ($8.34) & `4018026` ($9.48) DLC false positives:** `_build_search_query` stripped `— Remastered` to `"The Witcher 3 Wild Hunt"`. `_DLC_OR_SUB_RE` (`plati_analyzer.py:80-86`) lacks named expansions (`blood and wine`, `hearts of stone`), AND `is_valid_xbox_key_listing()` (`plati_analyzer.py:401-440`) never checks `_DLC_OR_SUB_RE` on `description` (`5587025` states `PRODUCT TYPE - ADD-ON` in `info`).
  2. **`sosimple` (`3802741`, `$21.31`) missing from `search.ashx` `pagenum=1`:** Located on **`pagenum=2` (`idx=114`) and `pagenum=3` (`idx=202`)** out of `total=361` (`Totalpages=4`). Ignored `order=price` + `100`-row cap hid it.
  3. **`ossis` (`4748139`, `$22.62`) missing from `pagenum=1` AND dropped by regex:** Located on `pagenum=2` (`idx=134`) and `pagenum=3` (`idx=218`), **and** rejected by `_prefilter_search_item()` (`plati_analyzer.py:374-376`, `competing_platform_in_title`) because `_OTHER_PLATFORM_TITLE_RE` (`\bsteam\b`) matched `(не steam)` (`"not steam"`). Furthermore, `sales_hidden=1` yields `sales_count=-1`.
  4. **`IgorDeRish` (`2732373`, `$19.99`):** Appeared on `pagenum=1` (`idx=9`), passed `_prefilter_search_item()`, but was never hydrated because `early_exit_target = 3` stopped after the two `$8.34`/`$9.48` DLCs + `NeMeNi` `$15.99`.

#### 4. `ARC Raiders`
- **Live Verified Cheapest Xbox 25-Digit Keys (via `/games/arc-raiders/1700/?id_c=11090` + `/data`):**
  1. `5646372` (`FreshKeys`, **`$15.75`**, `sales=1072`) — Colombia 25-digit key (`title="ARC Raiders"`, platform/key stated in `info` + `id_c=11090`).
  2. `5498535` (`NeMeNi`, **`$15.75`**, `sales=685`) — `'ARC Raiders Standard Edition XBOX SERIES X|S PC KEY'`.
  3. `5968358` (`Pepogames12`, **`$15.87`**, `sales=343`) — Colombia 25-digit key (`title="ARC Raiders"`).
  4. `5871582` (`Gamesfor_Xbox`, **`$15.99`**, `sales=107`) — `'ARC Raiders Standart Edition XBOX Key'`.
  5. `5518638` (`LMAO_94`, **`$16.00`**, `sales=1359`) — `'ARC Raiders XBOX SERIES XS|PC KEY'`.
  *(Note: On Web Search UI filtered by `Xbox + Keys`, only `Pepogames12` `$15.87` and `Gamesfor_Xbox` `$15.99` show at the top because `FreshKeys`, `NeMeNi`, and `LMAO_94` omitted `37800-80939`.)*
- **Current `PlatiAnalyzer` Output:** `#1 $15.75 (NeMeNi, 5498535)`, `#2 $15.99 (Gamesfor_Xbox, 5871582)`, `#3 $16.00 (LMAO_94, 5518638)`.
- **Forensic Anomalies Found on `ARC Raiders`:**
  - `5646372` (`FreshKeys`, `$15.75`) and `5968358` (`Pepogames12`, `$15.87`) were missed (dropped by `missing_xbox_platform_signal` on title).
  - `5518443` (`$5.42` Raider Tokens) passed `_prefilter_search_item()` because `name` (`"Игровая валюта ARC Raiders - Токены (XBOX + PC)"`) lacked digits while `name_eng` (`"... 500 1150 ..."`) failed only `title_or_dlc_mismatch` (missing from `hard_reject_reasons` at `plati_analyzer.py:592-600`), wasting a `/data` call.
  - `5493519` (`Blvckgamer`, `$28.89`, `"ARC Raiders (XBOX+PC) - Activation"`) returned **`is_valid=(True, None)`** despite `options` explicitly requiring `"Email Xbox profile"` and `"Pass Xbox profile"`.
  - `5810190` (`Gamesfor_Xbox`, `$18.90`, `"ARC Raiders - The Wasp Hunter Set XBOX"`) returned **`is_valid=(True, None)`** despite being a cosmetic DLC set (Plati places it in `id_c=11969 Xbox Code DLC`, not `11090`).

---

## 2. Plati.market Modern Search & Facet Mechanics (Reverse-Engineered)

Inspecting `plati.market/js/search-elastic.js`, `plati.market/js/game.js`, `plati.market/js/plati.js`, and live XHR traffic revealed that Plati.market uses **two completely distinct discovery backends**:

1. **Search Page ElasticSearch API (`api.digiseller.com/api/cataloguer/front/*`):**
   - `GET https://api.digiseller.com/api/cataloguer/front/categories/33177/attributes` returns exact filter IDs:
     - **Platform = Xbox:** `37799-80935` (`attribute_id=37799`)
     - **Content type = Keys:** `37800-80939` (`attribute_id=37800`) — *alongside `80940` Accounts, `80941` Services, `80942` Activation, `80943` Gifts, `80945` Items, `80946` Currency*.
   - `GET https://api.digiseller.com/api/cataloguer/front/products` supports `ownerId=plati`, `currency=USD`, `sortBy=price-asc`, `count<=100`, `attributes[]=...` (accessible directly via `httpx` — HTTP 200 JSON, zero Cloudflare/DDoS-Guard block).
   - **Critical Pitfall #1 (`37800-80939` omission):** Established Xbox key sellers (`NeMeNi`, `LMAO_94`, `GamesSales`, `FreshKeys`) frequently set `37799-80935` (`Xbox`) **without** setting `37800-80939` (`Keys`). Filtering by `37800-80939` hides the cheapest real keys (`$15.98` RDR2 Ult, `$15.99` Witcher 3, `$15.75` ARC Raiders), while `DiscountStore` actively tags account activations with `37800-80939`.
   - **Critical Pitfall #2 (Index exclusions):** Certain titles (verified: `Battlefield 1`) return **`total_count: 0`** from `cataloguer/front/products` even with zero attribute filters, despite having 38 active Xbox keys on Plati's `/games/` catalog.

2. **Canonical Game Pages & Facets (`/api/suggest.ashx` + `/games/product/{ID_CB}` + `/asp/block_goods_category_2.asp`):**
   - `GET https://plati.market/api/suggest.ashx?q=<query>&lang=en-US` returns canonical game entries (`type == "Games"`, e.g., `RDR2 -> ID_CB=854`, `Space Marine 2 -> 1357`, `Witcher 3 -> 467`, `ARC Raiders -> 1700`, `Battlefield 1 -> 603`). Measured hit rate: **11/12 (91.7%)** on live Xbox US sale games (`1.93s` sequential).
   - `GET https://plati.market/games/product/{ID_CB}?lang=en-US` (HTTP 200 via plain `httpx`, zero Cloudflare/DDoS-Guard challenge) exposes `#cat_selector` (`id_c_radios`) game-specific facets:
     - RDR2 (`854`): `id_c=3255` (`Xbox One Ultimate Edition Code`), `id_c=2453` (`Xbox One Code`), `id_c=5951` (`Xbox code DLC`), `id_c=14980` (`Xbox Accounts`)
     - Space Marine 2 (`1357`): `id_c=7704` (`Xbox Code`), `id_c=7705` (`Xbox Code Gold Edition`), `id_c=7706` (`Xbox Code Ultra Edition`), `id_c=9410` (`Xbox Code DLC`)
     - Witcher 3 (`467`): `id_c=6331` (`Xbox Code Complete Edition`), `id_c=2459` (`Xbox One Code`), `id_c=3848` (`DLC Expansion Pass Xbox Code`)
     - ARC Raiders (`1700`): `id_c=11090` (`Xbox Code Standard Edition`), `id_c=11091` (`Xbox Code Deluxe Edition`), `id_c=11969` (`Xbox Code DLC`)
   - `GET https://plati.market/asp/block_goods_category_2.asp?id_cb={id_cb}&id_c={id_c}&sort=price&page=1&rows=24&curr=USD&lang=en` returns pipe-delimited `total|min|max|<html>` already sorted by USD price ascending, containing ALL true key sellers (`NeMeNi`, `LMAO_94`, `GamesSales`, `FreshKeys`, `Pepogames12`, `Gamesfor_Xbox`, `IgorDeRish`, `sosimple`, `ossis`) with DLCs and Accounts cleanly separated into different `id_c` / `ID_CB` buckets!

3. **Fast Public Bulk Hydration (`POST https://api.digiseller.ru/api/products/list2`):**
   - Verified working **without auth token** (`HTTP 200`, `0.432s` for 7 IDs in one call). Returns `id`, `id_seller`, `name`, `info`, `add_info`, `price_usd`, `cnt_sell`, `cnt_sell_hidden`, `in_stock` — ideal for pre-filtering 15–20 candidates without triggering `/data` burst throttling (`retval=5`), and ideal for **Vercel's `/api/cron/fast` Repricer**! Only the top surviving 3–6 candidates need `GET /api/products/{id}/data` (for `options` inspection & `prices.default.USD`).

---

## 3. Comparison Matrix: Options A, B, and C

| Dimension | **Option A — Cataloguer ElasticSearch HTTP (`api.digiseller.com`)** | **Option B — Local PC Playwright + `/data` Hydration** | **Option C — Hybrid Canonical `/games/` + Cataloguer + `list2`/`data` (RECOMMENDED)** |
| :--- | :--- | :--- | :--- |
| **1. Ground-Truth Accuracy (4 Reference Games)** | **2/4** with `Xbox+Keys` (`37799-80935,37800-80939` drops `NeMeNi`/`LMAO_94`/`GamesSales`). **3.5/4** with `Xbox`-only + fixed filters (fails on `Battlefield 1`-like excluded games). | **4/4** if driving `/games/` + `/search/` and hydrating `/data` (`options`); **2/4** if only scraping `/search/` `Xbox+Keys` UI. | **4/4 exact match** (finds true cheapest keys via `/games/` `Xbox Code*` facets AND catches uncategorized/edition-specific items via Cataloguer `Xbox`-only fallback). |
| **2. False-Positive Rate (Accounts / DLC / Edition)** | **Medium-High** pre-filter (PS4/PS5, accounts, named DLCs all mix in `Xbox` results); relies entirely on `/data` + `options` regexes. | **Low** if reading `/games/` `Xbox Code*` facets + `/data` `options`; **High** if trusting Plati `Keys` UI badge (`DiscountStore` tags accounts as `Keys`). | **Lowest** — Plati's curated `id_c` facets strip named DLCs (`Blood and Wine`, `Wasp Hunter Set`) & accounts structurally, reinforced by `list2` + `/data` (`options` + negation fixes). |
| **3. Speed on Local PC (60–150 Xbox US games)** | **~25–60s** (`~0.44s/game` @ concurrency 6, measured `1.74s` for 4 games). | **~40–100s** sequential with blocked CSS/img (`0.65s/game` nav measured), or **~150–375s** full render; high CPU/RAM (`~500 MB`). | **~45–95s** for 60–150 games (`~0.97s/game` measured @ concurrency 4, incl. `suggest` + `/games/` + `list2` + `/data` hydration); minimal RAM (`<80 MB`). |
| **4. Anti-Bot / Cloudflare Reliability & Maintenance** | **High** (JSON REST API, HTTP 200, zero Cloudflare/DDoS-Guard block). Fragile only to publisher/DMCA index exclusions (`Battlefield 1`). | **High** vs JS challenges, **High maintenance** (DOM selectors, Chromium binaries, tab crash recovery, slower retries). | **Very High** — Plain `httpx` gets HTTP 200 (`ddos-guard` passive), zero browser maintenance; optional local Playwright fallback only if HTML endpoints ever challenge. |
| **5. Compatibility with Vercel Repricer & Locked DB** | **Good** on Vercel (`httpx` only), **but** misses `Battlefield 1` / `NeMeNi` unless `Xbox`-only + heavy `/data` calls. | **Incompatible** with Vercel (no Chromium on serverless; Vercel Repricer must maintain a separate HTTP implementation). | **Ideal** — Local PC writes `PLATI_COMP_CACHE:{xbox_product_id}` into **`SystemSetting`** (0 schema changes; `models.py` & `pricing.py` stay LOCKED). Vercel Repricer finishes in **< 5s** using `list2` + cached `id_cb`/`id_c`. |

---

## 4. Recommended Architecture (Option C: Local Heavy Discovery + Vercel Fast Repricer)

### End-to-End Data Flow Across Local PC, Supabase, and Vercel

```text
┌───────────────────────────────────────────────────────────────────────────┐
│ 1. OWNER LOCAL WINDOWS PC (scripts/local_scan.py — Unrestricted CPU/Time) │
│                                                                           │
│  [XboxCatalogClient] -> Fetch TopPaid + Deals (up to 400 US giftable)     │
│         │                                                                 │
│         ▼                                                                 │
│  [PlatiAnalyzer (Option C Hybrid)] for 60–150 qualifying sale games:      │
│    1) GET plati.market/api/suggest.ashx?q=<clean_base>  -> match ID_CB    │
│    2) GET plati.market/games/product/{ID_CB}            -> pick Xbox Code │
│       facets (id_c excluding DLC/Accounts/Services)                       │
│    3) GET /asp/block_goods_category_2.asp?sort=price&curr=USD -> top IDs  │
│    4) (Parallel/Fallback) GET cataloguer/front/products (37799-80935)     │
│    5) POST api.digiseller.ru/api/products/list2 (1 batch call, ~0.4s)     │
│    6) GET  api.digiseller.ru/api/products/{id}/data (top 5-8, paced)      │
│       -> Validate title, edition, description, AND product["options"]     │
│         │                                                                 │
│         ▼                                                                 │
│  [Persist to Supabase PostgreSQL]                                         │
│    - Upsert XboxGame + MarketOpportunity (pending_approval)               │
│    - Upsert SystemSetting("PLATI_COMP_CACHE:{xbox_product_id}") = JSON:   │
│      {id_cb, id_cs, cataloguer_q, edition, competitor_pids[:8], ts}       │
│    - Dispatch Deal Approval Cards via Telegram Bot (no polling)           │
└───────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌───────────────────────────────────────────────────────────────────────────┐
│ 2. SUPABASE POSTGRESQL (Shared State — LOCKED src/db/models.py)           │
│    XboxGame | MarketOpportunity | DigisellerListing | MSAccount | Order   │
│    SystemSetting (PANIC_STOP, SCAN_LOCK_UNTIL, PLATI_COMP_CACHE:{pid},…)  │
└───────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌───────────────────────────────────────────────────────────────────────────┐
│ 3. VERCEL SERVERLESS (/api/cron/fast — Every 5m, < 15s, Zero Playwright)  │
│                                                                           │
│  [RepricerService] for active DigisellerListing rows:                     │
│    1) Read PLATI_COMP_CACHE:{xbox_product_id} from SystemSetting          │
│    2) ONE batch POST /api/products/list2 on all cached competitor_pids    │
│       (~0.4s total -> instant live price & in_stock check)                │
│    3) Lightweight 1-call discovery per listing (cached id_cb/id_c via     │
│       block_goods_category_2.asp OR cataloguer 37799-80935 count=25)      │
│       to catch brand-new undercuts; only call /data if unknown ID < #1    │
│    4) Compute stop-loss floor via LOCKED src/core/pricing.py & bulk push  │
└───────────────────────────────────────────────────────────────────────────┘
```

### Why `SystemSetting` Suffices Without Modifying `src/db/models.py`
`SystemSetting` (`key: String(128)`, `value: Text`) already stores dynamic per-entity records in production (`DEAL_NOTIFIED:{id}`, `CHAT_WELCOMED:{inv}`, `AUTO_SYNC_IGNORED:{pid}`). Storing `PLATI_COMP_CACHE:{xbox_product_id}` (max key length `17 + 12 = 29 <= 128` chars) requires **zero Alembic migrations** and preserves the lock on `src/db/models.py`.

---

## 5. Step-by-Step Implementation Blueprint (Ready for Review Before Coding)

### Phase 1 — Harden Core Filtering & Query Normalization (`_editions.py`, `plati_analyzer.py`, `scanner_service.py`)
1. **`_editions.py`:**
   - Extend `_EDITION_PATTERNS` / noise stripping for `Revolution`, `Galactic`, `Digital Version`, `Cross-Gen` without leaving dangling stopword suffixes (`"The"`, `"&"`).
   - Add helper to detect edition mismatch inside `description` when a seller uses `"Remastered"` in the title for a `"Complete Edition"` key (`5697709`).
2. **`plati_analyzer.py`:**
   - **Query cleaner (`_build_search_query`):** Strip dangling punctuation/conjunctions (`&`, trailing `The` after stripping `: The Definitive Edition`).
   - **Negation-safe platform regex:** Strip `(не steam)`, `(not steam)`, `(no steam)`, `без steam` before checking `_OTHER_PLATFORM_TITLE_RE` (fixes `ossis` `4748139`).
   - **Description & `options` validation (`parse_product_data_payload` + `is_valid_xbox_key_listing`):**
     - Extract `options` (`label`, `comment`, `variants[].text`) into a dedicated field `options_text` (or inspect directly). Reject listings whose options ask for Microsoft credentials (`Email Xbox profile`, `Pass Xbox profile`), account activation (`activation on my Microsoft account`, `New account`, `Rental Term`), or required extra account-login variants (`default: 1`).
     - Replace bare `\bshared\b` in `_STRICT_DESC_REJECT_RE` with account-specific phrasing (`shared account`, `общий аккаунт`, `account sharing`, `shared login/access`) so Rockstar's `"shared living world"` passes (`GamesSales` `3426111`).
     - Treat `Xbox Home Console` boilerplate cautiously when the listing is in a verified `Xbox Code` facet and explicitly delivers a 25-digit key (`key`/`ключ`/`25-digit`) without requiring login credentials.
     - Run `_DLC_OR_SUB_RE` (expanded with `product type\s*[-:]\s*add-on`, `expansion`, `hearts of stone`, `blood and wine`, `cosmetic set`, `upgrade to`) against **both** title and description.
   - **Bilingual pre-filter fix (`_prefilter_search_item`):** Reject immediately if any title variant triggers `_DLC_OR_SUB_RE` or `unexpected_digits` (fixes `5518443` Raider Tokens).
   - **Digital key + Xbox signal via provenance:** Allow `from_xbox_code_facet=True` (or Xbox+Key signals inside `info`) to satisfy platform/key checks for clean-titled listings (`FreshKeys` `5646372`, `Pepogames12` `5968358`).
3. **`scanner_service.py`:**
   - Normalize `sales_count < 0` (`sales_hidden == 1`) via `max(0, c.sales_count)` before summing liquidity (`scanner_service.py:1228`) so hidden-sales competitors (`ossis`, `spark_shop`) never subtract from valid demand totals.

### Phase 2 — Replace `search.ashx` Discovery with Option C Hybrid (`plati_analyzer.py`)
1. Implement `PlatiAnalyzer._resolve_game_category(game_title)` calling `GET https://plati.market/api/suggest.ashx?q=<base>&lang=en-US`, selecting `type == "Games"` only when base tokens & sequel/Roman numerals match (`GTA V` -> `464`, not `2027`; `Red Dead Redemption` -> `1455`, not `854`).
2. Implement `PlatiAnalyzer._fetch_game_facet_candidates(id_cb, target_edition)`:
   - Fetch `/games/product/{id_cb}?lang=en-US`, parse `#cat_selector` labels, classify each `id_c` by platform (`xbox`), content (`code`/`key` vs `account`/`dlc`/`service`), and edition (`Standard` vs `Ultimate`/`Deluxe`/`Gold`/`Complete`).
   - Query `GET /asp/block_goods_category_2.asp?id_cb={id_cb}&id_c={id_c}&sort=price&page=1&rows=24&curr=USD&lang=en` for matching facets.
3. Implement `PlatiAnalyzer._fetch_cataloguer_candidates(query)` calling `GET https://api.digiseller.com/api/cataloguer/front/products` (`attributes[]=37799-80935`, `sortBy=price-asc`, `currency=USD`, `count=50`).
4. Merge candidates, batch pre-hydrate top 15–20 via `POST https://api.digiseller.ru/api/products/list2`, then pace-hydrate top 6–8 survivors (`concurrency=3, min_delay_s=0.25`) via `GET /api/products/{id}/data` (with retry on `retval=5`). Keep `max_detail_fetches` high enough (e.g., `12`) and `early_exit_target = 5` (configurable) so true top-3 + safety buffer are guaranteed.
5. *(Optional Resilience Hook)*: Inject optional `playwright` HTML fallback ONLY on local PC if `plati.market` ever returns HTTP 403/5xx.

### Phase 3 — Wire Supabase `SystemSetting` Cache & Fast Vercel Repricer (`scanner_service.py`, `repricer.py`, `handlers.py`)
1. After `local_scan.py` / `ScannerService` / `/check` / `/auto_sync` (`cb_autosync_track`) resolves a game, persist `PLATI_COMP_CACHE:{xbox_product_id}` in `SystemSetting`.
2. Update `RepricerService.run_reprice_cycle()` (preserving `compute_reprice_decision()` and `src/core/pricing.py`):
   - Load `PLATI_COMP_CACHE:*` rows for active listings.
   - Run 1 shared `POST /api/products/list2` across all cached `competitor_pids`, plus 1 lightweight facet/cataloguer check per active listing (`timeout < 8s`), calling `/data` only on newly appeared cheaper IDs.
   - Refresh `PLATI_COMP_CACHE:{xbox_product_id}` when top IDs change.

### Edge Cases & Verification Benchmarks
- **Edge Cases to Guard:**
  1. Games missing from `suggest.ashx` (`Poppy Playtime: Chapter 1`) -> handled by Cataloguer `37799-80935` fallback.
  2. Games missing from Cataloguer ElasticSearch (`Battlefield 1`) -> handled by `suggest.ashx` + `/games/battlefield-1/603/` (`id_c=3435`).
  3. Multi-edition `options` (`"Select edition"` radio modifiers inside a single listing) -> inspect default vs option modifiers or reject ambiguous multi-edition listings.
  4. Rate limiting (`retval=5` or empty response on `/data`) -> solved by `list2` pre-hydration + paced `/data` (`concurrency=3`, `0.25s` delay) + `1` retry with backoff.
  5. Unapproved/stale test doubles in `tests/test_market_scanner.py` & `tests/test_repricer.py` -> mock both new endpoints cleanly or preserve injectable HTTP mocks.
- **Verification Benchmarks (Acceptance Criteria Before Merging Implementation):**
  1. **4/4 Reference Benchmark Probe (`scripts/test_live_scan.py` / integration test):**
     - `Red Dead Redemption 2: Ultimate Edition` -> #1 `$15.98` (`NeMeNi`), #2 `$16.15` (`LMAO_94`), #3 `$16.65–$16.67` (`GamesSales`).
     - `Warhammer 40,000: Space Marine 2` -> #1 `$16.90` (`Gamesfor_Xbox`), with `DiscountStore` `$8.99` rejected.
     - `The Witcher 3: Wild Hunt — Remastered` -> Zero Blood & Wine / Hearts of Stone DLCs; correctly ranks cheapest Remastered keys (`NeMeNi $15.99`, `LMAO_94 $16.00`, `GamesSales $16.57`, `IgorDeRish $19.99`, `sosimple $21.31`, `ossis $22.62`) — and with optional `strict_keys_tag=True` reproduces literal Search UI `$19.99 / $21.31 / $22.62`.
     - `ARC Raiders` -> Ranks true keys (`FreshKeys $15.75` / `NeMeNi $15.75` / `Pepogames12 $15.87` / `Gamesfor_Xbox $15.99` / `LMAO_94 $16.00`) while rejecting `5518443` Tokens, `5493519` Activation (`options` email/pass), `5810190` Cosmetic Set, and all `$2.40–$5.69` accounts/rentals.
  2. **15-Listing Vercel Repricer Benchmark:** `/api/cron/fast` completes end-to-end in **< 10 seconds** with zero Playwright dependency.
  3. **Full `pytest` suite:** All existing unit tests updated/passing alongside new regression tests for all 7 forensic bugs.
