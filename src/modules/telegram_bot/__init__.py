"""
src/modules/telegram_bot/__init__.py
====================================
Module C: Admin-gated Telegram Bot, Deal Approval Cards, and APScheduler jobs.
"""

from src.modules.telegram_bot.bot import (
    ADMIN_COMMANDS,
    create_bot_and_dispatcher,
    main,
)
from src.modules.telegram_bot.deal_cards import (
    DealEditStates,
    build_deal_card_keyboard,
    build_deal_cards_router,
    build_price_confirm_keyboard,
    format_deal_card,
    pause_listings_from_alerts,
    publish_opportunity_listing,
    send_deal_card,
)
from src.modules.telegram_bot.guards import (
    AdminGuardMiddleware,
    AdminOnlyFilter,
    extract_from_user,
    is_admin_user,
)
from src.modules.telegram_bot.handlers import (
    AddAccountStates,
    build_admin_router,
    is_panic_stopped,
)
from src.modules.telegram_bot.scheduler import BotScheduler

__all__ = [
    "ADMIN_COMMANDS",
    "AddAccountStates",
    "AdminGuardMiddleware",
    "AdminOnlyFilter",
    "BotScheduler",
    "DealEditStates",
    "build_admin_router",
    "build_deal_card_keyboard",
    "build_deal_cards_router",
    "build_price_confirm_keyboard",
    "create_bot_and_dispatcher",
    "extract_from_user",
    "format_deal_card",
    "is_admin_user",
    "is_panic_stopped",
    "main",
    "pause_listings_from_alerts",
    "publish_opportunity_listing",
    "send_deal_card",
]
