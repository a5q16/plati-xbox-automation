"""
src/core/ops_log.py
===================
Bounded operational activity log persisted in ``SystemSetting("OPS_ACTIVITY_LOG")``
as a 100-event JSON ring buffer for the upcoming ``/admin`` Web Dashboard.
"""

from __future__ import annotations

import json
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import SystemSetting

OPS_ACTIVITY_LOG_KEY = "OPS_ACTIVITY_LOG"
OPS_ACTIVITY_LOG_MAX = 100

SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]


def _ensure_utc(dt: Optional[datetime]) -> datetime:
    if dt is None:
        return datetime.now(tz=timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_ops_activity_log(raw_json: Optional[str]) -> list[dict[str, Any]]:
    """Deserialize ``OPS_ACTIVITY_LOG`` JSON string into a list of event dicts."""
    if not raw_json or not isinstance(raw_json, str):
        return []
    try:
        loaded = json.loads(raw_json)
    except ValueError:
        return []
    if not isinstance(loaded, list):
        return []
    return [item for item in loaded if isinstance(item, dict)]


async def load_ops_activity_log(session: AsyncSession) -> list[dict[str, Any]]:
    """Load the current ``OPS_ACTIVITY_LOG`` ring buffer from ``SystemSetting``."""
    row = await session.get(SystemSetting, OPS_ACTIVITY_LOG_KEY)
    return parse_ops_activity_log(row.value if row is not None else None)


async def record_ops_activity(
    session: AsyncSession,
    *,
    category: str,
    message: str,
    level: str = "INFO",
    now: Optional[datetime] = None,
    details: Optional[dict[str, Any]] = None,
    max_entries: int = OPS_ACTIVITY_LOG_MAX,
) -> list[dict[str, Any]]:
    """
    Append an operational event to ``SystemSetting("OPS_ACTIVITY_LOG")``,
    keeping only the last ``max_entries`` (default 100) records.
    """
    now_utc = _ensure_utc(now)
    cap = max(1, int(max_entries))

    row = await session.scalar(
        select(SystemSetting)
        .where(SystemSetting.key == OPS_ACTIVITY_LOG_KEY)
        .with_for_update()
    )
    entries = parse_ops_activity_log(row.value if row is not None else None)

    entry: dict[str, Any] = {
        "timestamp": now_utc.isoformat(),
        "level": str(level or "INFO").strip().upper(),
        "category": str(category or "ops").strip().lower(),
        "message": str(message or "").strip(),
    }
    if details:
        entry["details"] = details

    entries.append(entry)
    if len(entries) > cap:
        entries = entries[-cap:]

    serialized = json.dumps(entries, ensure_ascii=False, separators=(",", ":"))
    if row is None:
        session.add(SystemSetting(key=OPS_ACTIVITY_LOG_KEY, value=serialized))
    else:
        row.value = serialized
    await session.flush()
    return entries


async def record_ops_activity_with_factory(
    session_factory: SessionFactory,
    *,
    category: str,
    message: str,
    level: str = "INFO",
    now: Optional[datetime] = None,
    details: Optional[dict[str, Any]] = None,
    max_entries: int = OPS_ACTIVITY_LOG_MAX,
) -> list[dict[str, Any]]:
    """Open a short-lived DB transaction, append to ``OPS_ACTIVITY_LOG``, and commit."""
    async with session_factory() as session:
        entries = await record_ops_activity(
            session,
            category=category,
            message=message,
            level=level,
            now=now,
            details=details,
            max_entries=max_entries,
        )
        await session.commit()
        return entries
