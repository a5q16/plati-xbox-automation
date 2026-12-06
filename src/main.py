"""
src/main.py
===========
Unified async platform runner launching:
  1. FastAPI Fulfillment & Complimentary Bonus Portal (uvicorn)
  2. aiogram Telegram Admin Bot (long polling)
  3. BotScheduler (30m scan & expiry guard, hourly quota/balance guard,
     and 2m Digiseller sales chat redirect worker)

Usage:
    python -m src.main
"""

from __future__ import annotations

import asyncio
import os
import signal
from contextlib import suppress
from typing import Any, Optional

import httpx
import uvicorn
from loguru import logger

from src.core.config import settings
from src.core.crypto import get_encryption_key
from src.db.session import get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.fulfillment_portal.main import create_app
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.scanner_service import ScannerService
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
from src.modules.telegram_bot._helpers import is_panic_stopped
from src.modules.telegram_bot.bot import ADMIN_COMMANDS, create_bot_and_dispatcher


def warn_if_encryption_key_missing() -> bool:
    """Log a clear startup warning if ENCRYPTION_KEY is missing or invalid."""
    if not settings.ENCRYPTION_KEY.strip():
        logger.warning(
            "ENCRYPTION_KEY is missing! MS account encryption/decryption (/add_acc, /import_accs, fulfillment) will fail. "
            'Generate one with: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"'
        )
        return False

    try:
        get_encryption_key()
    except ValueError as exc:
        logger.warning(
            "ENCRYPTION_KEY is invalid ({}). MS account encryption/decryption will fail until fixed.",
            exc,
        )
        return False

    return True


async def run_platform(
    *,
    host: Optional[str] = None,
    port: Optional[int] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    bot_token: Optional[str] = None,
    admin_id: Optional[int] = None,
) -> None:
    """
    Start FastAPI (uvicorn), aiogram Telegram Bot, and BotScheduler inside a
    single asyncio event loop with coordinated graceful shutdown.
    """
    warn_if_encryption_key_missing()

    resolved_token = (
        bot_token if bot_token is not None else settings.TELEGRAM_BOT_TOKEN
    ).strip()
    resolved_admin = admin_id if admin_id is not None else settings.TELEGRAM_ADMIN_ID

    if not resolved_token:
        raise ValueError("TELEGRAM_BOT_TOKEN must be configured before starting.")
    if resolved_admin <= 0:
        raise ValueError("TELEGRAM_ADMIN_ID must be a positive Telegram user ID.")

    await init_db()

    async def _panic_checker() -> bool:
        async with get_session() as session:
            return await is_panic_stopped(session)

    owns_http = http_client is None
    client_http = http_client or httpx.AsyncClient(timeout=30.0, follow_redirects=True)

    try:
        auth = DigisellerAuth(
            settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY
        )
        digiseller_client = DigisellerClient(
            auth,
            client_http,
            panic_checker=_panic_checker,
        )
        xbox_catalog = XboxCatalogClient(client_http)
        plati_analyzer = PlatiAnalyzer(client_http)
        scanner_service = ScannerService(
            xbox_catalog=xbox_catalog,
            plati_analyzer=plati_analyzer,
        )

        bot, dp = create_bot_and_dispatcher(
            bot_token=resolved_token,
            admin_id=resolved_admin,
            session_factory=get_session,
            digiseller_client=digiseller_client,
            scanner_service=scanner_service,
            plati_analyzer=plati_analyzer,
            xbox_catalog=xbox_catalog,
            enable_scheduler=True,
        )

        portal_app = create_app(
            session_factory=get_session,
            digiseller_client=digiseller_client,
            bot=bot,
            dp=dp,
            scanner_service=scanner_service,
            plati_analyzer=plati_analyzer,
            portal_base_url=settings.PORTAL_BASE_URL,
            init_db_on_startup=False,
        )

        bind_host = host or settings.PORTAL_HOST
        bind_port = port if port is not None else settings.PORTAL_PORT
        uv_config = uvicorn.Config(
            portal_app,
            host=bind_host,
            port=bind_port,
            log_level=settings.LOG_LEVEL.lower(),
            access_log=True,
        )
        uv_server = uvicorn.Server(uv_config)
        # Let our unified loop manage SIGINT/SIGTERM for both uvicorn & aiogram.
        uv_server.install_signal_handlers = lambda: None  # type: ignore[method-assign]

        try:
            await bot.set_my_commands(list(ADMIN_COMMANDS))
        except Exception as exc:
            logger.warning("Failed to set Telegram bot commands menu: {}", exc)

        stop_event = asyncio.Event()

        def _request_shutdown() -> None:
            logger.info("Shutdown signal received; stopping portal, bot, and scheduler...")
            uv_server.should_exit = True
            stop_event.set()

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, _request_shutdown)

        logger.info(
            "Starting unified Plati platform (DRY_RUN={}, portal=http://{}:{}, admin_id={})",
            settings.DRY_RUN,
            bind_host,
            bind_port,
            resolved_admin,
        )

        portal_task = asyncio.create_task(
            uv_server.serve(), name="fulfillment_portal_uvicorn"
        )
        bot_task = asyncio.create_task(
            dp.start_polling(
                bot,
                allowed_updates=dp.resolve_used_update_types(),
                handle_signals=False,
            ),
            name="telegram_bot_polling",
        )
        stop_wait_task = asyncio.create_task(stop_event.wait(), name="shutdown_signal")

        try:
            done, pending = await asyncio.wait(
                {portal_task, bot_task, stop_wait_task},
                return_when=asyncio.FIRST_COMPLETED,
            )

            uv_server.should_exit = True
            with suppress(Exception):
                await dp.stop_polling()

            for task in pending:
                if task is stop_wait_task:
                    task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

            for finished in done:
                if finished is not stop_wait_task:
                    exc = finished.exception()
                    if exc is not None and not isinstance(exc, asyncio.CancelledError):
                        raise exc
        finally:
            scheduler: Any = dp.get("scheduler")
            if scheduler is not None and getattr(scheduler, "running", False):
                scheduler.shutdown(wait=False)
            await bot.session.close()
    finally:
        if owns_http:
            await client_http.aclose()


def main() -> None:
    """Synchronous CLI entrypoint for ``python -m src.main``."""
    try:
        asyncio.run(run_platform())
    except KeyboardInterrupt:
        logger.info("Platform stopped by KeyboardInterrupt.")


def _is_vercel_env() -> bool:
    val = (os.getenv("VERCEL") or "").strip().lower()
    return val not in ("", "0", "false", "no")


# Top-level FastAPI ASGI app for Vercel serverless (`src/main.py` -> `app`)
app = create_app(init_db_on_startup=not _is_vercel_env(), serverless_scan_limit=3)


if __name__ == "__main__":
    main()
