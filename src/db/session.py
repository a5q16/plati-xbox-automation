"""
src/db/session.py
=================
Async SQLAlchemy engine + session factory.

SQLite is configured in WAL mode for concurrent read access.
Switching to PostgreSQL requires only changing DATABASE_URL in .env —
no code changes needed (async drivers: asyncpg or psycopg[async]).

Usage:
    async with get_session() as session:
        result = await session.execute(select(Order))

For scripts/CLI, use `init_db()` to create all tables.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.core.config import settings
from src.db.models import Base

_ASYNCPG_INCOMPATIBLE_PARAMS = frozenset({"sslmode", "pgbouncer", "channel_binding"})

# ------------------------------------------------------------------ #
#  Engine                                                              #
# ------------------------------------------------------------------ #


def _sqlite_pragmas(dbapi_connection, connection_record):  # type: ignore[no-untyped-def]
    """Applied once per new raw SQLite DBAPI connection (before ORM layer)."""
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA journal_mode=WAL;")
    cursor.execute("PRAGMA foreign_keys=ON;")
    cursor.execute("PRAGMA synchronous=NORMAL;")  # Safe with WAL
    cursor.execute("PRAGMA busy_timeout=30000;")  # 30 s retry on lock
    cursor.close()


def normalize_database_url(database_url: str) -> str:
    """
    Normalize ``postgres://`` / ``postgresql://`` URLs to ``postgresql+asyncpg://``
    and strip query parameters incompatible with ``asyncpg`` (``sslmode``,
    ``pgbouncer``, ``channel_binding``).
    """
    raw = (database_url or "").strip()
    if raw.lower().startswith("sqlite"):
        return raw

    if raw.startswith("postgres://"):
        raw = "postgresql+asyncpg://" + raw[len("postgres://") :]
    elif raw.startswith("postgresql://"):
        raw = "postgresql+asyncpg://" + raw[len("postgresql://") :]

    parsed = urlsplit(raw)
    if not parsed.query:
        return raw

    filtered_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() not in _ASYNCPG_INCOMPATIBLE_PARAMS
    ]
    clean_query = urlencode(filtered_params)
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, clean_query, parsed.fragment))


def _build_engine_kwargs(database_url: str) -> tuple[dict[str, Any], bool]:
    """Return (create_async_engine kwargs, is_sqlite) for SQLite or PostgreSQL/Supabase."""
    raw = (database_url or "").strip()
    is_sqlite = raw.lower().startswith("sqlite")
    kwargs: dict[str, Any] = {
        "echo": False,  # Set True during debugging only
        "future": True,
    }
    if is_sqlite:
        kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30}
    else:
        parsed = urlsplit(raw)
        query_keys = {k.lower() for k, _ in parse_qsl(parsed.query, keep_blank_values=True)}
        connect_args: dict[str, Any] = {"ssl": "require"}
        if "pgbouncer" in query_keys or parsed.port == 6543:
            # Supavisor / PgBouncer transaction pooling requires disabling asyncpg stmt cache
            connect_args["statement_cache_size"] = 0
        kwargs["connect_args"] = connect_args
        kwargs["pool_pre_ping"] = True
    return kwargs, is_sqlite


def create_configured_async_engine(database_url: str) -> AsyncEngine:
    """Create an AsyncEngine for SQLite (WAL + PRAGMAs) or PostgreSQL (asyncpg)."""
    kwargs, is_sqlite = _build_engine_kwargs(database_url)
    normalized_url = normalize_database_url(database_url)
    configured_engine = create_async_engine(normalized_url, **kwargs)
    if is_sqlite:
        event.listen(configured_engine.sync_engine, "connect", _sqlite_pragmas)
    return configured_engine


_engine_kwargs, _is_sqlite = _build_engine_kwargs(settings.DATABASE_URL)
_connect_args: dict[str, Any] = dict(_engine_kwargs.get("connect_args", {}))

engine = create_configured_async_engine(settings.DATABASE_URL)


# ------------------------------------------------------------------ #
#  Session factory                                                     #
# ------------------------------------------------------------------ #

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,  # Keep objects usable after commit
    autoflush=False,
    autocommit=False,
)


@asynccontextmanager
async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """
    Async context manager yielding a transactional session.

    Commits on clean exit, rolls back on exception.

    Example::

        async with get_session() as session:
            session.add(some_model_instance)
            # commit happens automatically on __aexit__
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


# ------------------------------------------------------------------ #
#  Schema management                                                   #
# ------------------------------------------------------------------ #

async def init_db() -> None:
    """
    Create all tables defined in models.py.
    Safe to call multiple times (uses CREATE TABLE IF NOT EXISTS semantics).
    """
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def drop_db() -> None:
    """
    Drop ALL tables. Use only in tests with a throwaway DB.
    """
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
