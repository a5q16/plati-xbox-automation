"""
src/modules/market_scanner/__init__.py
======================================
Module A — Xbox US Market Scanner & Plati.market Competitor Analyzer.
"""

from src.modules.market_scanner.plati_analyzer import (
    PlatiAnalyzer,
    is_valid_xbox_key_listing,
    search_competitors,
)
from src.modules.market_scanner.scanner_service import (
    ScannerService,
    ScanProgress,
    ScanResult,
    ScanTimeoutError,
    check_expiry_and_profit_guard,
    compute_effective_funding_rate,
    is_panic_stopped,
    run_scan_cycle,
    score_deal,
    upsert_xbox_games,
)
from src.modules.market_scanner.xbox_catalog import (
    XboxCatalogClient,
    fetch_deals_and_top_games,
    fetch_game_sale_end_date,
    fetch_xbox_sale_games,
    parse_displaycatalog_product,
    search_xbox_product_by_title,
)

__all__ = [
    "PlatiAnalyzer",
    "ScanProgress",
    "ScanResult",
    "ScanTimeoutError",
    "ScannerService",
    "XboxCatalogClient",
    "check_expiry_and_profit_guard",
    "compute_effective_funding_rate",
    "fetch_deals_and_top_games",
    "fetch_game_sale_end_date",
    "fetch_xbox_sale_games",
    "is_panic_stopped",
    "is_valid_xbox_key_listing",
    "parse_displaycatalog_product",
    "run_scan_cycle",
    "score_deal",
    "search_competitors",
    "search_xbox_product_by_title",
    "upsert_xbox_games",
]
