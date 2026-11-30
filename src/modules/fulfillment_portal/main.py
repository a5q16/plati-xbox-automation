"""
src/modules/fulfillment_portal/main.py
======================================
FastAPI app factory for Module D (Buyer Fulfillment & Review-Bonus Portal).
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncGenerator, Optional

import httpx
from fastapi import FastAPI
from fastapi.templating import Jinja2Templates

from src.core.config import settings
from src.db.session import get_session, init_db
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.fulfillment_portal.routes import SessionFactory, _is_panic_stopped, router
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.repricer import RepricerService
from src.modules.market_scanner.scanner_service import ScannerService
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient
from src.modules.telegram_bot.bot import create_bot_and_dispatcher

TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"


def create_app(
    *,
    session_factory: Optional[SessionFactory] = None,
    digiseller_client: Optional[DigisellerClient] = None,
    bot: Any = None,
    dp: Any = None,
    scanner_service: Optional[ScannerService] = None,
    plati_analyzer: Optional[PlatiAnalyzer] = None,
    repricer_service: Optional[RepricerService] = None,
    portal_base_url: Optional[str] = None,
    init_db_on_startup: bool = False,
    serverless_scan_limit: Optional[int] = None,
) -> FastAPI:
    """
    Build and configure the FastAPI fulfillment portal application.

    Dependencies injected via arguments are immediately placed onto
    ``app.state`` so tests using ``httpx.ASGITransport`` work without
    requiring lifespan startup events.
    """
    resolved_sf = session_factory if session_factory is not None else get_session

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None, None]:
        managed_http: Optional[httpx.AsyncClient] = None
        created_bot: Any = None

        if init_db_on_startup and not getattr(application.state, "_db_initialized", False):
            await init_db()
            application.state._db_initialized = True

        needs_http = (
            getattr(application.state, "digiseller_client", None) is None
            or getattr(application.state, "plati_analyzer", None) is None
            or getattr(application.state, "scanner_service", None) is None
        )
        if needs_http:
            managed_http = httpx.AsyncClient(timeout=30.0, follow_redirects=True)

        if getattr(application.state, "digiseller_client", None) is None:
            async def _panic_checker() -> bool:
                async with resolved_sf() as session:
                    return await _is_panic_stopped(session)

            assert managed_http is not None
            auth = DigisellerAuth(
                settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY
            )
            application.state.digiseller_client = DigisellerClient(
                auth, managed_http, panic_checker=_panic_checker
            )

        if getattr(application.state, "plati_analyzer", None) is None:
            assert managed_http is not None
            if serverless_scan_limit is not None:
                application.state.plati_analyzer = PlatiAnalyzer(
                    managed_http,
                    max_detail_fetches=15,
                    max_concurrency=8,
                    min_delay_s=0.05,
                )
            else:
                application.state.plati_analyzer = PlatiAnalyzer(managed_http)

        if getattr(application.state, "xbox_catalog", None) is None and managed_http is not None:
            application.state.xbox_catalog = XboxCatalogClient(
                managed_http,
                max_items_per_list=serverless_scan_limit or 200,
                max_concurrency=6 if serverless_scan_limit else 4,
                min_delay_s=0.05 if serverless_scan_limit else 0.2,
            )

        if getattr(application.state, "scanner_service", None) is None:
            assert managed_http is not None
            scan_limit = serverless_scan_limit or 200
            xbox_cat = getattr(application.state, "xbox_catalog", None) or XboxCatalogClient(
                managed_http,
                max_items_per_list=scan_limit,
                max_concurrency=6 if serverless_scan_limit else 4,
                min_delay_s=0.05 if serverless_scan_limit else 0.2,
            )
            application.state.scanner_service = ScannerService(
                xbox_catalog=xbox_cat,
                plati_analyzer=application.state.plati_analyzer,
            )

        if getattr(application.state, "dp", None) is None:
            existing_bot = getattr(application.state, "bot", None)
            if existing_bot is not None or (settings.TELEGRAM_BOT_TOKEN or "").strip():
                bot_inst, dp_inst = create_bot_and_dispatcher(
                    bot=existing_bot,
                    session_factory=resolved_sf,
                    digiseller_client=application.state.digiseller_client,
                    scanner_service=application.state.scanner_service,
                    plati_analyzer=application.state.plati_analyzer,
                    xbox_catalog=getattr(application.state, "xbox_catalog", None),
                    enable_scheduler=False,
                )
                if existing_bot is None:
                    created_bot = bot_inst
                application.state.bot = bot_inst
                application.state.dp = dp_inst

        try:
            yield
        finally:
            if created_bot is not None and getattr(created_bot, "session", None) is not None:
                await created_bot.session.close()
            if managed_http is not None:
                await managed_http.aclose()

    application = FastAPI(
        title="Plati Xbox Key Fulfillment Portal",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.session_factory = resolved_sf
    application.state.digiseller_client = digiseller_client
    application.state.bot = bot
    application.state.dp = dp
    application.state.scanner_service = scanner_service
    application.state.plati_analyzer = plati_analyzer
    application.state.repricer_service = repricer_service
    application.state.portal_base_url = portal_base_url or settings.PORTAL_BASE_URL
    application.state.init_db_on_startup = init_db_on_startup
    application.state._db_initialized = False
    application.state.serverless_scan_limit = serverless_scan_limit
    application.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

    application.include_router(router)
    return application


app = create_app(init_db_on_startup=True)
