"""
src/modules/telegram_bot/bot.py
===============================
Bot and Dispatcher factory + async polling entrypoint for Module C (CONTRACTS.md §5).
"""

from __future__ import annotations

import asyncio
from typing import Any, Optional

import httpx
from aiogram import Bot, Dispatcher
from aiogram.fsm.storage.base import BaseStorage
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import BotCommand
from loguru import logger

from src.core.config import settings
from src.db.session import get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.scanner_service import ScannerService
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
from src.modules.ms_gifter_worker.assisted_fulfillment import build_fulfillment_router
from src.modules.ms_gifter_worker.outlook_oauth import OutlookOAuthReader
from src.modules.telegram_bot._helpers import SessionFactory, is_panic_stopped
from src.modules.telegram_bot.deal_cards import build_deal_cards_router
from src.modules.telegram_bot.guards import AdminGuardMiddleware
from src.modules.telegram_bot.handlers import build_admin_router
from src.modules.telegram_bot.scheduler import BotScheduler

ADMIN_COMMANDS: tuple[BotCommand, ...] = (
    BotCommand(command="start", description="Show admin commands and live status"),
    BotCommand(command="help", description="List all admin commands"),
    BotCommand(command="status", description="System health, balances, rates & orders"),
    BotCommand(command="accounts", description="List MS accounts (masked email & quotas)"),
    BotCommand(command="add_acc", description="Register a new MS account"),
    BotCommand(command="import_accs", description="Bulk import Outlook OAuth2 / TOTP accounts"),
    BotCommand(command="add_steam_keys", description="Stock Steam bonus keys"),
    BotCommand(command="update_rate", description="Update account or default funding rate"),
    BotCommand(command="update_balance", description="Update account USD balance"),
    BotCommand(command="refill_plan", description="Compute gift card top-up plan to drain dust accounts"),
    BotCommand(command="retire_acc", description="Manually retire/disable an MS account"),
    BotCommand(command="scan", description="Run immediate market scan & send deal cards"),
    BotCommand(command="check", description="Instant check 1 game on Xbox US vs Plati.market"),
    BotCommand(command="listings", description="Show active listings, floors & net profits"),
    BotCommand(command="unpause", description="Re-verify Xbox price, balance & breakeven and re-enable a listing"),
    BotCommand(command="unpause_all", description="Re-evaluate and reactivate all eligible auto-paused listings"),
    BotCommand(command="set_floor", description="Set custom hard floor USD for a listing (or 'auto')"),
    BotCommand(command="set_stock", description="Set stocked key lot & unit cost (or 'on_demand')"),
    BotCommand(command="pin_comp", description="Pin trusted competitor IDs for a listing (or 'clear')"),
    BotCommand(command="exclude_comp", description="Exclude competitor IDs from repricing (or 'clear')"),
    BotCommand(command="sync_listings", description="List live Plati products and tracking status"),
    BotCommand(command="auto_sync", description="Auto-sync active Plati listings with Xbox US Store"),
    BotCommand(command="link", description="Link a Plati listing by ID + US price or Xbox URL"),
    BotCommand(command="unignore", description="Remove listing ID(s) from /auto_sync ignore list"),
    BotCommand(command="ignore_partner", description="Bulk-ignore partner listing IDs and deactivate"),
    BotCommand(command="reprice", description="Run immediate competitive auto-repricing"),
    BotCommand(command="fix_categories", description="Audit & repair Plati catalog categories across active listings"),
    BotCommand(command="reprice_off", description="Pause auto-repricer for a listing (keep fulfillment active)"),
    BotCommand(command="reprice_on", description="Resume auto-repricer for a listing"),
    BotCommand(command="chat", description="Send a message to a buyer in Digiseller order chat"),
    BotCommand(command="panic_stop", description="Emergency halt & pause active listings"),
    BotCommand(command="resume", description="Clear PANIC_STOP (run /scan afterwards)"),
    BotCommand(command="cancel", description="Cancel active input wizard"),
)


def create_bot_and_dispatcher(
    bot_token: Optional[str] = None,
    *,
    admin_id: Optional[int] = None,
    storage: Optional[BaseStorage] = None,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    scanner_service: Optional[ScannerService] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    xbox_catalog: Optional[XboxCatalogClient] = None,
    outlook_reader: Optional[OutlookOAuthReader] = None,
    scheduler: Optional[BotScheduler] = None,
    enable_scheduler: bool = True,
    bot: Optional[Bot] = None,
) -> tuple[Bot, Dispatcher]:
    """
    Create and configure the Telegram ``Bot`` and ``Dispatcher``.

    Registers ``AdminGuardMiddleware`` on update/message/callback_query outer
    middlewares, attaches the admin, deal-card, and assisted-fulfillment
    routers, and wires ``BotScheduler`` startup/shutdown lifecycle hooks.
    """
    if bot is None:
        token = (bot_token if bot_token is not None else settings.TELEGRAM_BOT_TOKEN).strip()
        if not token:
            raise ValueError("TELEGRAM_BOT_TOKEN is not configured.")
        bot_instance = Bot(token=token)
    else:
        bot_instance = bot

    dp = Dispatcher(storage=storage or MemoryStorage())

    guard = AdminGuardMiddleware(admin_id=admin_id)
    dp.update.outer_middleware(guard)
    dp.message.outer_middleware(guard)
    dp.callback_query.outer_middleware(guard)

    resolved_sf = session_factory if session_factory is not None else get_session
    dp["session_factory"] = resolved_sf
    if digiseller_client is not None:
        dp["digiseller_client"] = digiseller_client
    if scanner_service is not None:
        dp["scanner_service"] = scanner_service
    if plati_analyzer is not None:
        dp["plati_analyzer"] = plati_analyzer
    if xbox_catalog is not None:
        dp["xbox_catalog"] = xbox_catalog
    if outlook_reader is not None:
        dp["outlook_reader"] = outlook_reader

    dp.include_router(build_admin_router(admin_id=admin_id))
    dp.include_router(build_deal_cards_router(admin_id=admin_id))
    dp.include_router(build_fulfillment_router(admin_id=admin_id))

    if enable_scheduler or scheduler is not None:
        bot_scheduler = scheduler or BotScheduler(
            bot_instance,
            session_factory=resolved_sf,
            digiseller_client=digiseller_client,
            scanner_service=scanner_service,
            plati_analyzer=plati_analyzer,
            admin_id=admin_id,
        )
        dp["scheduler"] = bot_scheduler

        async def _on_startup(**_: Any) -> None:
            bot_scheduler.start()

        async def _on_shutdown(**_: Any) -> None:
            bot_scheduler.shutdown(wait=False)
            await asyncio.sleep(0)

        dp.startup.register(_on_startup)
        dp.shutdown.register(_on_shutdown)

    return bot_instance, dp


async def main() -> None:
    """Initialize DB, wire dependencies, and start aiogram long-polling."""
    if not settings.TELEGRAM_BOT_TOKEN.strip():
        raise ValueError("TELEGRAM_BOT_TOKEN must be configured before starting the bot.")
    if settings.TELEGRAM_ADMIN_ID <= 0:
        raise ValueError("TELEGRAM_ADMIN_ID must be a positive Telegram user ID.")

    await init_db()

    async def _panic_checker() -> bool:
        async with get_session() as session:
            return await is_panic_stopped(session)

    auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as http_client:
        digiseller_client = DigisellerClient(
            auth,
            http_client,
            panic_checker=_panic_checker,
        )
        plati_analyzer = PlatiAnalyzer(http_client)
        scanner_service = ScannerService(
            xbox_catalog=XboxCatalogClient(http_client),
            plati_analyzer=plati_analyzer,
        )
        bot, dp = create_bot_and_dispatcher(
            digiseller_client=digiseller_client,
            scanner_service=scanner_service,
            plati_analyzer=plati_analyzer,
        )
        try:
            try:
                await bot.set_my_commands(list(ADMIN_COMMANDS))
            except Exception as exc:
                logger.warning("Failed to set Telegram bot commands menu: {}", exc)

            logger.info(
                "Starting Telegram admin bot (DRY_RUN={}, admin_id={})",
                settings.DRY_RUN,
                settings.TELEGRAM_ADMIN_ID,
            )
            await dp.start_polling(
                bot,
                allowed_updates=dp.resolve_used_update_types(),
            )
        finally:
            await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
