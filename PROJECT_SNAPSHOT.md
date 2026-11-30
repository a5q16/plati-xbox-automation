# PROJECT_SNAPSHOT.md

Generated at: `2026-11-29T21:12:30+01:00`

---

## 1. Project Directory Tree

*(Excludes `.venv`, `__pycache__`, `.git`, `.pytest_cache`, `.mypy_cache`, and `*.egg-info`.)*

```text
.
├── data
│   └── competitor_samples
│       ├── 5957900.json
│       └── 5997931.json
├── scripts
│   └── inspect_competitors.py
├── src
│   ├── core
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── exceptions.py
│   │   ├── pricing.py
│   │   └── schemas.py
│   ├── db
│   │   ├── __init__.py
│   │   ├── models.py
│   │   └── session.py
│   ├── modules
│   │   ├── market_scanner
│   │   │   ├── __init__.py
│   │   │   ├── _editions.py
│   │   │   ├── _http.py
│   │   │   ├── plati_analyzer.py
│   │   │   ├── scanner_service.py
│   │   │   └── xbox_catalog.py
│   │   └── __init__.py
│   └── __init__.py
├── tests
│   ├── __init__.py
│   ├── conftest.py
│   ├── test_market_scanner.py
│   └── test_pricing_and_db.py
├── .env.example
├── CONTRACTS.md
├── PROJECT_SNAPSHOT.md
└── pyproject.toml
```

---

## 2. Exact Output of `python scripts/inspect_competitors.py`

```text
[→] GET https://api.digiseller.ru/api/products/5957900/data
[✓] Saved full response → C:\Users\pc gamer\Desktop\AUTOMATION PLATI\data\competitor_samples\5957900.json

============================================================
  Product ID   : 5957900
  Title        : Grand Theft Auto VI Ultimate Edition XBOX SERIES XS KEY NOW
  Category ID  : 0
  Section ID   : 20884
  Breadcrumbs  : []
  Price USD    : 87.7 (USD)
  Sales        : 1290 (refunds: 1)
  Reviews      : +156 / -1 (total: 157)
  Seller       : 278387 (LMAO_94)
  Available    : 1 (type=text, collection=pins)
============================================================

[→] GET https://api.digiseller.ru/api/products/5997931/data
[✓] Saved full response → C:\Users\pc gamer\Desktop\AUTOMATION PLATI\data\competitor_samples\5997931.json

============================================================
  Product ID   : 5997931
  Title        : EA SPORTS FC™ 27 Standard Edition XBOX ONE|SERIES XS KEY NOW
  Category ID  : 0
  Section ID   : 21794
  Breadcrumbs  : []
  Price USD    : 32.0 (USD)
  Sales        : 706 (refunds: 0)
  Reviews      : +83 / -0 (total: 83)
  Seller       : 278387 (LMAO_94)
  Available    : 1 (type=text, collection=pins)
============================================================
```

---

## 3. Real Digiseller `/api/products/{id}/data` Schema (`5957900.json` Trimmed Sample)

**Root keys:** `['retval', 'retdesc', 'product']`

**`product` keys:**
`['id', 'id_prev', 'id_next', 'name', 'price', 'currency', 'url', 'card_url', 'info', 'add_info', 'release_date', 'agency_fee', 'agency_sum', 'agency_id', 'collection', 'propertygood', 'is_available', 'show_rest', 'num_in_lock', 'owner', 'section_id', 'pwyw', 'label', 'no_cart', 'prices', 'payment_methods', 'preview_imgs', 'type_good', 'type', 'text', 'category_id', 'breadcrumbs', 'discounts', 'options', 'options_check', 'statistics', 'seller']`

**Trimmed JSON sample (`prices` / category fields / `statistics` / `seller`):**

```json
{
  "retval": 0,
  "retdesc": "",
  "product": {
    "id": 5957900,
    "name": "Grand Theft Auto VI Ultimate Edition XBOX SERIES XS KEY NOW",
    "price": 87.7,
    "currency": "USD",
    "is_available": 1,
    "collection": "pins",
    "type": "text",
    "type_good": 1,
    "category_id": 0,
    "section_id": 20884,
    "breadcrumbs": [],
    "prices": {
      "initial": {
        "RUB": 7215.36,
        "USD": 87.7,
        "EUR": 80.71,
        "UAH": 4153.58,
        "mBTC": 1.56,
        "mLTC": 2387.1
      },
      "default": {
        "RUB": 7287.52,
        "USD": 87.7,
        "EUR": 80.71,
        "UAH": 4153.58,
        "mBTC": 1.66,
        "mLTC": 2387.4
      }
    },
    "statistics": {
      "sales": 1290,
      "sales_hidden": 0,
      "refunds": 1,
      "refunds_hidden": 0,
      "good_reviews": 156,
      "good_reviews_hidden": 0,
      "bad_reviews": 1,
      "bad_reviews_hidden": 0
    },
    "seller": {
      "id": 278387,
      "name": "LMAO_94"
    }
  }
}
```

---

## 4. Full `pytest -v` Output

```text
C:\Users\pc gamer\AppData\Local\Packages\PythonSoftwareFoundation.Python.3.13_qbz5n2kfra8p0\LocalCache\local-packages\Python313\site-packages\pytest_asyncio\plugin.py:306: PytestDeprecationWarning: The configuration option "asyncio_default_fixture_loop_scope" is unset.
The event loop scope for asynchronous fixtures will default to the fixture scope. Future versions of pytest-asyncio will default the loop scope for asynchronous fixtures to "function" scope. Set the default fixture loop scope explicitly in order to avoid unexpected behavior in the future. Valid fixture loop scopes are: "function", "class", "module", "package", "session". Set it to "fixture-scope" to keep the current behavior.

  warnings.warn(PytestDeprecationWarning(_DEFAULT_FIXTURE_LOOP_SCOPE_UNSET))
============================= test session starts =============================
platform win32 -- Python 3.13.14, pytest-9.2.0, pluggy-1.7.0 -- C:\Users\pc gamer\AppData\Local\Microsoft\WindowsApps\PythonSoftwareFoundation.Python.3.13_qbz5n2kfra8p0\python.exe
cachedir: .pytest_cache
rootdir: C:\Users\pc gamer\Desktop\AUTOMATION PLATI
configfile: pyproject.toml
testpaths: tests
plugins: anyio-4.12.1, platformdirs-4.14.8, asyncio-1.5.0
asyncio: mode=Mode.AUTO, debug=False, asyncio_default_fixture_loop_scope=None, asyncio_default_test_loop_scope=function
collecting ... collected 84 items

tests/test_market_scanner.py::TestXboxCatalog::test_parse_iso_utc_handles_7_digits_and_sentinel PASSED [  1%]
tests/test_market_scanner.py::TestXboxCatalog::test_excludes_virtual_currency_and_f2p_and_non_giftable PASSED [  2%]
tests/test_market_scanner.py::TestXboxCatalog::test_ignores_game_pass_remediation_offer_and_uses_retail_offer PASSED [  3%]
tests/test_market_scanner.py::TestXboxCatalog::test_fetch_deals_and_top_games_with_retry_and_dedup PASSED [  4%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Series X|S Key (Global / US)-25-digit official key-True] PASSED [  5%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[ELDEN RING \u041a\u043b\u044e\u0447 25 \u0441\u0438\u043c\u0432\u043e\u043b\u043e\u0432 Xbox One / Series X|S-\u041e\u0444\u0438\u0446\u0438\u0430\u043b\u044c\u043d\u044b\u0439 \u0446\u0438\u0444\u0440\u043e\u0432\u043e\u0439 \u043a\u043b\u044e\u0447. \u041d\u0435 \u0430\u043a\u043a\u0430\u0443\u043d\u0442, \u0431\u0435\u0437 \u0432\u0445\u043e\u0434\u0430 \u0438 \u0431\u0435\u0437 VPN.-True] PASSED [  7%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Series X|S \u041f\u043e\u043a\u0443\u043f\u043a\u0430 \u043d\u0430 \u0430\u043a\u043a\u0430\u0443\u043d\u0442-\u0411\u044b\u0441\u0442\u0440\u0430\u044f \u043f\u043e\u043a\u0443\u043f\u043a\u0430 \u043d\u0430 \u0432\u0430\u0448 \u0430\u043a\u043a\u0430\u0443\u043d\u0442-False] PASSED [  8%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Key Argentina-Requires Argentina VPN activation-False] PASSED [  9%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Shared Account Xbox Series X|S-\u041e\u0431\u0449\u0438\u0439 \u0430\u043a\u043a\u0430\u0443\u043d\u0442, \u043e\u0444\u0444\u043b\u0430\u0439\u043d-False] PASSED [ 10%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring (\u0410\u0440\u0435\u043d\u0434\u0430 / P1 / Offline)-Play offline from shared home account-False] PASSED [ 11%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Home Console Activation Xbox-\u0421\u0434\u0435\u043b\u0430\u0442\u044c \u0434\u043e\u043c\u0430\u0448\u043d\u0435\u0439 \u043a\u043e\u043d\u0441\u043e\u043b\u044c\u044e-False] PASSED [ 13%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox \u0422\u0443\u0440\u0446\u0438\u044f \u041f\u043e\u043a\u0443\u043f\u043a\u0430 \u0441 \u0437\u0430\u0445\u043e\u0434\u043e\u043c-Login and password required-False] PASSED [ 14%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Key (Nigeria)-25-digit Nigeria key-False] PASSED [ 15%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Key-\u0410\u043a\u0442\u0438\u0432\u0430\u0446\u0438\u044f \u043d\u0430 \u0432\u0430\u0448 \u0430\u043a\u043a\u0430\u0443\u043d\u0442 \u0422\u0443\u0440\u0446\u0438\u044f-False] PASSED [ 16%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Key-We purchase on your Microsoft account with login-False] PASSED [ 17%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Xbox Key (VPN)-\u041d\u0443\u0436\u0435\u043d VPN \u0434\u043b\u044f \u0430\u043a\u0442\u0438\u0432\u0430\u0446\u0438\u0438-False] PASSED [ 19%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Steam Key Global-PC Steam key-False] PASSED [ 20%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_digital_key_filter_rules[Elden Ring Shadow of the Erdtree DLC Xbox Key-Expansion key-False] PASSED [ 21%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_edition_mismatch_strictly_rejected PASSED [ 22%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_search_and_rank_top_5_competitors PASSED [ 23%]
tests/test_market_scanner.py::TestPlatiAnalyzer::test_parse_wrapped_digiseller_response_with_statistics_sales_and_nested_prices PASSED [ 25%]
tests/test_market_scanner.py::TestScannerService::test_expiry_guard_flags_listing_2h_before_sale_end PASSED [ 26%]
tests/test_market_scanner.py::TestScannerService::test_opportunity_creation_profit_threshold_and_demand PASSED [ 27%]
tests/test_market_scanner.py::TestScannerService::test_panic_stop_aborts_scan_cycle PASSED [ 28%]
tests/test_market_scanner.py::TestScannerService::test_effective_funding_rate_conservative_max_and_fallback PASSED [ 29%]
tests/test_market_scanner.py::TestScannerService::test_updates_existing_pending_opportunity_without_duplicating PASSED [ 30%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_basic_profitable_sale PASSED [ 32%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_typical_arbitrage_scenario PASSED [ 33%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_break_even_scenario PASSED [ 34%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_negative_profit_returned PASSED [ 35%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_decimal_input_types PASSED [ 36%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_zero_sell_price PASSED [ 38%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_zero_game_price PASSED [ 39%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_rounding_half_up PASSED [ 40%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_invalid_negative_sell_price PASSED [ 41%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_invalid_negative_game_price PASSED [ 42%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_invalid_funding_rate_zero PASSED [ 44%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_invalid_funding_rate_above_one PASSED [ 45%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_funding_rate_exactly_one PASSED [ 46%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_invalid_fee_pct_above_one PASSED [ 47%]
tests/test_pricing_and_db.py::TestCalculateNetProfit::test_high_value_game PASSED [ 48%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_basic_calculation PASSED [ 50%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_round_trip_with_net_profit PASSED [ 51%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_zero_cost_game PASSED [ 52%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_zero_min_profit PASSED [ 53%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_decimal_precision PASSED [ 54%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_invalid_negative_cost PASSED [ 55%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_invalid_funding_rate PASSED [ 57%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_invalid_negative_min_profit PASSED [ 58%]
tests/test_pricing_and_db.py::TestCalculateMinSellPrice::test_various_funding_rates PASSED [ 59%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_no_accounts PASSED [ 60%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_single_eligible_account PASSED [ 61%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_insufficient_balance_excluded PASSED [ 63%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_exact_balance_match_eligible PASSED [ 64%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_inactive_status_excluded PASSED [ 65%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_active_cooldown_excluded PASSED [ 66%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_expired_cooldown_eligible PASSED [ 67%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_naive_expired_cooldown_eligible PASSED [ 69%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_24h_quota_exceeded_excluded PASSED [ 70%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_24h_quota_at_limit_minus_one_eligible PASSED [ 71%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_14d_quota_exceeded_excluded PASSED [ 72%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_max_balance_exceeded_excluded PASSED [ 73%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_max_balance_exactly_at_limit_eligible PASSED [ 75%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_priority_lowest_gifts_24h_wins PASSED [ 76%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_priority_lowest_remaining_balance_wins_tiebreak PASSED [ 77%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_priority_funding_rate_last_resort PASSED [ 78%]
tests/test_pricing_and_db.py::TestSelectBestMSAccount::test_all_constraints_pass_multiple_accounts PASSED [ 79%]
tests/test_pricing_and_db.py::TestDBModels::test_unique_code_idempotency_constraint PASSED [ 80%]
tests/test_pricing_and_db.py::TestDBModels::test_ms_account_email_unique PASSED [ 82%]
tests/test_pricing_and_db.py::TestDBModels::test_ms_account_proxy_unique PASSED [ 83%]
tests/test_pricing_and_db.py::TestDBModels::test_order_status_transitions PASSED [ 84%]
tests/test_pricing_and_db.py::TestDBModels::test_xbox_game_product_id_primary_key PASSED [ 85%]
tests/test_pricing_and_db.py::TestDBModels::test_steam_bonus_key_unique_key_value PASSED [ 86%]
tests/test_pricing_and_db.py::TestDBModels::test_order_invoice_id_unique PASSED [ 88%]
tests/test_pricing_and_db.py::TestInternalHelpers::test_d_converts_float PASSED [ 89%]
tests/test_pricing_and_db.py::TestInternalHelpers::test_d_converts_string PASSED [ 90%]
tests/test_pricing_and_db.py::TestInternalHelpers::test_d_passthrough_decimal PASSED [ 91%]
tests/test_pricing_and_db.py::TestInternalHelpers::test_round2_half_up_exact_half PASSED [ 92%]
tests/test_pricing_and_db.py::TestInternalHelpers::test_round2_negative_half_up PASSED [ 94%]
tests/test_pricing_and_db.py::TestConfig::test_dry_run_defaults_true PASSED [ 95%]
tests/test_pricing_and_db.py::TestConfig::test_payout_currency_must_be_wmt PASSED [ 96%]
tests/test_pricing_and_db.py::TestConfig::test_wml_rejected PASSED       [ 97%]
tests/test_pricing_and_db.py::TestConfig::test_total_fee_decimal_property PASSED [ 98%]
tests/test_pricing_and_db.py::TestConfig::test_default_funding_rate_decimal_property PASSED [100%]

============================== warnings summary ===============================
tests/test_pricing_and_db.py::TestDBModels::test_xbox_game_product_id_primary_key
  <sys>:0: SAWarning: New instance <XboxGame at 0x29c599d6c10> with identity key (<class 'src.db.models.XboxGame'>, ('DUPGAME001AB',), None) conflicts with persistent instance <XboxGame at 0x29c599ab6b0>

-- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html
======================== 84 passed, 1 warning in 0.94s ========================
```

---

## 5. Discrepancies Found Between `CONTRACTS.md` and Current Implementation / Real API Schemas

1. **Module A directory & module filenames (`CONTRACTS.md` §3 vs `src/modules/market_scanner/`)**
   - `CONTRACTS.md` §3 specifies `src/market_scanner/` with `xbox_catalog.py`, `plati_fetcher.py`, `deal_scorer.py`, and `scanner.py`.
   - Current implementation places Module A under `src/modules/market_scanner/` with `xbox_catalog.py`, `plati_analyzer.py`, `scanner_service.py`, `_http.py`, and `_editions.py` (per Module A task specification).

2. **Schemas & Return Types (`CONTRACTS.md` §2 & §3.2 vs Module A)**
   - `CONTRACTS.md` §2.2 uses `XboxGameInfo`; `xbox_catalog.py` returns `XboxGameData` (subclass of `XboxGameInfo` adding `is_giftable: bool = True`) and provides `fetch_deals_and_top_games()` alongside `CONTRACTS.md`'s `fetch_xbox_sale_games()` and `fetch_game_sale_end_date()`.
   - `CONTRACTS.md` §2.4 & §3.2 define `fetch_competitor_listings(...) -> list[DigisellerProduct]` and `find_lowest_competitor_price(...)`; `plati_analyzer.py` implements `PlatiAnalyzer.find_key_competitors(...)` / `search_competitors(...)` returning `list[CompetitorListing]` so `positive_reviews`, `seller_name`, `seller_id`, `section_id`, and `edition` are preserved (`DigisellerProduct` in `CONTRACTS.md` omits `positive_reviews`, `seller_name`, and `section_id`).
   - `CONTRACTS.md` §3.2 defines `run_scan_cycle(session, httpx_client, xbox_category_id: int) -> list[MarketOpportunity]`; `scanner_service.py` returns `ScanResult` (containing `.opportunities`, `.listings_to_pause: list[ListingPauseAlert]`, `.deal_scores`, `.games_upserted`, and `.panic_stopped`) and makes `xbox_category_id` optional (`None` searches across Digiseller without restricting to a single category).

3. **Target Sell Price Formula (`CONTRACTS.md` §3.2 vs `scanner_service.py`)**
   - `CONTRACTS.md` §3.2 docstring sketches `suggested_sell_price = min(competitor_price_usd * 0.97, calculate_min_sell_price(...) * 1.15)`.
   - `scanner_service.py` uses `lowest_plati_key_price_usd - Decimal("0.10")` per Module A pricing specification to rank first among key listings while guaranteeing `expected_net_profit_usd >= MIN_NET_PROFIT_USD` ($3.50) via `src/core/pricing.py`.

4. **`DRY_RUN` Behavior in `market_scanner` (`CONTRACTS.md` §10 vs `scanner_service.py`)**
   - `CONTRACTS.md` §10 lists `DRY_RUN=True` as blocking `MarketOpportunity` DB writes ("logs only").
   - `scanner_service.py` logs `DRY_RUN=True` and still creates/updates `MarketOpportunity(status="pending_approval")` rows in DB so the scanner can stage opportunities safely without creating live Digiseller listings or MS Store purchases.

5. **DisplayCatalog Query Parameter (`CONTRACTS.md` §3.2 vs `xbox_catalog.py`)**
   - `CONTRACTS.md` §3.2 docstring mentions `?productIds={ids}`; Microsoft DisplayCatalog v7.0 actually requires `?bigIds={ids}`, which `xbox_catalog.py` uses.

6. **Digiseller Search Endpoint & Real `/api/products/{id}/data` Schema (`CONTRACTS.md` §3.2 vs `5957900.json` / `5997931.json`)**
   - `CONTRACTS.md` §3.2 references `GET /api/products/list?category_id=...`; `plati_analyzer.py` searches via `GET /api/products/search` and hydrates via `GET /api/products/{id}/data`.
   - Real `/api/products/{id}/data` responses (`5957900.json`, `5997931.json`) show:
     - `category_id` is `0` with `breadcrumbs: []` and `section_id` (`20884` / `21794`) rather than a nested `category` dict (`models.py` `DigisellerListing` has `category_id` and `subcategory_id`, not `section_id`).
     - `prices` is a dict (`{"initial": {"USD": ...}, "default": {"USD": ...}}`), not a list and not `price_usd`.
     - `statistics` uses `sales`, `refunds`, `good_reviews`, `bad_reviews` (with `*_hidden` flags), not `sells`, `sales_count`, `cnt_sell`, `rating`, or `cnt_comment`.
     - Availability uses `is_available: 1` (and `collection: "pins"`, `type: "text"`), not `in_stock`.
     - WebMoney payment methods in `5957900.json` / `5997931.json` price `WMT` at 1:1 USD (`87.7` / `32.0`) vs `WMZ` at a +30% markup (`114.01` / `41.6`), matching `config.py`'s `PAYOUT_CURRENCY="WMT"` constraint.

7. **Unimplemented Modules (Out of Scope for Current Milestone)**
   - Modules B (`digiseller_client`), C (`telegram_bot`), D (`fulfillment_portal`), E (`ms_gifter_worker`), and `src/core/crypto.py` specified in `CONTRACTS.md` are not yet implemented.
