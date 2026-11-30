"""
src/modules/telegram_bot/_helpers.py
====================================
Shared internal utilities for Module C (Telegram Bot handlers, deal cards, and scheduler).
"""

from __future__ import annotations

import os
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncGenerator, Callable, Optional

import httpx
from aiogram.methods import SendMessage
from aiogram.types import InlineKeyboardMarkup
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.db.models import SystemSetting
from src.db.session import get_session
from src.modules.digiseller_client.auth import DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.plati_analyzer import PlatiAnalyzer
from src.modules.market_scanner.scanner_service import ScannerService
from src.modules.market_scanner.xbox_catalog import XboxCatalogClient

SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

_PROJECT_ROOT = Path(__file__).resolve().parents[3]


def resolve_session_factory(session_factory: Optional[SessionFactory]) -> SessionFactory:
    """Return explicit session_factory or fall back to global get_session."""
    return session_factory if session_factory is not None else get_session


def ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize naive datetimes as UTC so timezone comparisons are always safe."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


async def is_panic_stopped(session: AsyncSession) -> bool:
    """Check SystemSetting('PANIC_STOP') per CONTRACTS.md §8.3."""
    setting = await session.get(SystemSetting, "PANIC_STOP")
    return setting is not None and setting.value.strip().lower() == "true"


async def resolve_runtime_setting(
    session: Optional[AsyncSession],
    key: str,
    *,
    default: str = "",
) -> str:
    """
    Resolve an optional setting value from:
      1. SystemSetting row in DB (when session is supplied)
      2. attribute on ``src.core.config.settings``
      3. ``os.environ``
      4. fallback ``default``
    """
    if session is not None:
        row = await session.get(SystemSetting, key)
        if row is not None and row.value.strip():
            return row.value.strip()

    attr_val = getattr(settings, key, None)
    if attr_val is not None and str(attr_val).strip():
        return str(attr_val).strip()

    env_val = os.environ.get(key, "").strip()
    if env_val:
        return env_val

    return default


@asynccontextmanager
async def resolve_digiseller_client(
    digiseller_client: Optional[DigisellerClient],
    session_factory: SessionFactory,
) -> AsyncGenerator[DigisellerClient, None]:
    """Yield an injected DigisellerClient or create a short-lived managed one."""
    if digiseller_client is not None:
        yield digiseller_client
        return

    async def _panic_checker() -> bool:
        async with session_factory() as session:
            return await is_panic_stopped(session)

    auth = DigisellerAuth(settings.DIGISELLER_SELLER_ID, settings.DIGISELLER_API_KEY)
    async with httpx.AsyncClient(timeout=20.0) as http:
        yield DigisellerClient(auth, http, panic_checker=_panic_checker)


@asynccontextmanager
async def resolve_scanner_service(
    scanner_service: Optional[ScannerService],
) -> AsyncGenerator[ScannerService, None]:
    """Yield an injected ScannerService or create one with a managed httpx client."""
    if scanner_service is not None:
        yield scanner_service
        return

    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as http:
        yield ScannerService(
            xbox_catalog=XboxCatalogClient(http),
            plati_analyzer=PlatiAnalyzer(http),
        )


def _split_text_chunks(text: str, max_len: int = 3800) -> list[str]:
    """Split text along newline boundaries to respect Telegram's 4096-char limit."""
    if len(text) <= max_len:
        return [text]

    chunks: list[str] = []
    current: list[str] = []
    current_len = 0

    for line in text.splitlines():
        if len(line) > max_len:
            if current:
                chunks.append("\n".join(current))
                current = []
                current_len = 0
            for start in range(0, len(line), max_len):
                chunks.append(line[start : start + max_len])
            continue

        added = len(line) + (1 if current else 0)
        if current and current_len + added > max_len:
            chunks.append("\n".join(current))
            current = [line]
            current_len = len(line)
        else:
            current.append(line)
            current_len += added

    if current:
        chunks.append("\n".join(current))
    return chunks or [text[:max_len]]


async def send_telegram_text(
    bot: Any,
    chat_id: int,
    text: str,
    *,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> Any:
    """
    Send a Telegram text message via ``bot.send_message`` (or ``bot(SendMessage(...))``
    for minimal test doubles), safely splitting overly long payloads.
    """
    if chat_id <= 0:
        logger.warning("Cannot send Telegram message: invalid chat_id={}", chat_id)
        return None

    chunks = _split_text_chunks(text)
    last_result: Any = None
    send_fn = getattr(bot, "send_message", None)

    for idx, chunk in enumerate(chunks):
        markup = reply_markup if idx == len(chunks) - 1 else None
        if callable(send_fn):
            last_result = await send_fn(
                chat_id=chat_id,
                text=chunk,
                reply_markup=markup,
            )
        else:
            last_result = await bot(
                SendMessage(
                    chat_id=chat_id,
                    text=chunk,
                    reply_markup=markup,
                )
            )
    return last_result
