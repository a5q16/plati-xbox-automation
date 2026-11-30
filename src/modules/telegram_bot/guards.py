"""
src/modules/telegram_bot/guards.py
==================================
Strict admin access guards for the Telegram bot (CONTRACTS.md §5.2).

Blocks and silently ignores any message, callback query, or update whose
``from_user.id`` does not match ``settings.TELEGRAM_ADMIN_ID``.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Optional

from aiogram import BaseMiddleware
from aiogram.filters import BaseFilter
from aiogram.types import TelegramObject, Update
from loguru import logger

from src.core.config import settings


def extract_from_user(event: TelegramObject) -> Any:
    """Extract ``from_user`` from an ``Update`` or direct Telegram event object."""
    target: Any = event.event if isinstance(event, Update) else event
    if target is None:
        return None
    return getattr(target, "from_user", None)


def is_admin_user(
    from_user: Any,
    admin_id: Optional[int] = None,
) -> bool:
    """
    Return True only when ``from_user`` exists and matches the configured admin ID.

    When ``TELEGRAM_ADMIN_ID <= 0`` (unconfigured), all users are rejected.
    """
    expected_id = settings.TELEGRAM_ADMIN_ID if admin_id is None else admin_id
    if from_user is None or not expected_id or expected_id <= 0:
        return False
    user_id = getattr(from_user, "id", None)
    if not isinstance(user_id, int) or isinstance(user_id, bool):
        return False
    return user_id == expected_id


class AdminGuardMiddleware(BaseMiddleware):
    """
    Outer middleware that strictly drops any non-admin Telegram event.

    Non-admin messages and callback queries receive no response and never reach
    FSM storage or command handlers.
    """

    def __init__(self, admin_id: Optional[int] = None) -> None:
        self._admin_id = admin_id

    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        from_user = extract_from_user(event)
        if not is_admin_user(from_user, self._admin_id):
            logger.warning(
                "Blocked unauthorized Telegram event: type={}, user_id={}",
                type(event).__name__,
                from_user.id if from_user is not None else None,
            )
            return None
        return await handler(event, data)


class AdminOnlyFilter(BaseFilter):
    """Router filter ensuring only ``settings.TELEGRAM_ADMIN_ID`` matches."""

    def __init__(self, admin_id: Optional[int] = None) -> None:
        self._admin_id = admin_id

    async def __call__(self, event: TelegramObject) -> bool:
        return is_admin_user(extract_from_user(event), self._admin_id)
