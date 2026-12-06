"""
scripts/migrate_phase2.py
=========================
Idempotent, zero-data-loss Phase 2 schema migration runner for both
Supabase PostgreSQL (``postgresql+asyncpg``) and SQLite.

Features:
  1. Verifies BEFORE and AFTER row counts on ``ms_accounts``,
     ``digiseller_listings``, ``orders``, and ``xbox_games`` to guarantee zero
     data loss.
  2. Applies idempotent DDL from ``migrations/002_phase2_inventory_and_history.sql``
     (PostgreSQL) or equivalent safe SQLite additive statements.
  3. Writes ``SystemSetting('SCHEMA_VERSION') = '2'``.
  4. Supports ``--dry-run`` (prints planned SQL and row counts without mutating)
     and safe repeated execution (running twice is a clean no-op).

Usage:
    python scripts/migrate_phase2.py --dry-run
    python scripts/migrate_phase2.py
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from loguru import logger
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.core.config import settings
from src.db.models import Base, SystemSetting
from src.db.session import create_configured_async_engine
from scripts.verify_system import detect_database_dialect, mask_database_target

MIGRATION_SQL_PATH = PROJECT_ROOT / "migrations" / "002_phase2_inventory_and_history.sql"
TARGET_SCHEMA_VERSION = "2"
VERIFIED_TABLES: tuple[str, ...] = (
    "ms_accounts",
    "digiseller_listings",
    "orders",
    "xbox_games",
)

EXPECTED_DIGISELLER_COLUMNS: tuple[str, ...] = (
    "fulfillment_mode",
    "cost_basis_usd",
    "inventory_lot_id",
    "pinned_competitor_ids",
    "excluded_competitor_ids",
    "pinned_plati_id_cb",
    "pinned_plati_id_c",
)

_SQLITE_STATEMENTS_PRE: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS inventory_lots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        xbox_product_id VARCHAR(32) NOT NULL REFERENCES xbox_games(product_id) ON DELETE RESTRICT,
        digiseller_product_id INTEGER,
        supplier_channel VARCHAR(32) NOT NULL DEFAULT 'xbox_us_gift',
        quantity_total INTEGER NOT NULL CHECK (quantity_total >= 0),
        quantity_remaining INTEGER NOT NULL CHECK (quantity_remaining >= 0),
        unit_cost_usd REAL NOT NULL CHECK (unit_cost_usd >= 0),
        funding_rate_used REAL,
        purchased_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
        notes TEXT,
        created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """.strip(),
    "CREATE INDEX IF NOT EXISTS ix_inventory_lots_xbox_product_id ON inventory_lots (xbox_product_id)",
    "CREATE INDEX IF NOT EXISTS ix_inventory_lots_digiseller_product_id ON inventory_lots (digiseller_product_id)",
    """
    CREATE TABLE IF NOT EXISTS competitor_price_history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        xbox_product_id VARCHAR(32),
        plati_product_id INTEGER NOT NULL,
        seller_id INTEGER,
        seller_name VARCHAR(128) NOT NULL DEFAULT '',
        title VARCHAR(512) NOT NULL,
        edition VARCHAR(64),
        delivery_type VARCHAR(32) NOT NULL DEFAULT 'unknown',
        price_usd REAL NOT NULL CHECK (price_usd >= 0),
        sales_count INTEGER NOT NULL DEFAULT 0 CHECK (sales_count >= 0),
        sales_hidden BOOLEAN NOT NULL DEFAULT 0,
        recent_reviews_7d INTEGER,
        in_stock BOOLEAN NOT NULL DEFAULT 1,
        category_facet_id INTEGER,
        observed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """.strip(),
    "CREATE INDEX IF NOT EXISTS ix_competitor_price_history_xbox_product_id ON competitor_price_history (xbox_product_id)",
    "CREATE INDEX IF NOT EXISTS ix_competitor_price_history_plati_product_id ON competitor_price_history (plati_product_id)",
    "CREATE INDEX IF NOT EXISTS ix_competitor_price_history_seller_id ON competitor_price_history (seller_id)",
    "CREATE INDEX IF NOT EXISTS ix_competitor_price_history_observed_at ON competitor_price_history (observed_at)",
    "CREATE INDEX IF NOT EXISTS ix_comp_hist_plati_observed ON competitor_price_history (plati_product_id, observed_at)",
    "CREATE INDEX IF NOT EXISTS ix_comp_hist_xbox_observed ON competitor_price_history (xbox_product_id, observed_at)",
)

_SQLITE_ADDITIVE_COLUMNS: tuple[tuple[str, str], ...] = (
    (
        "fulfillment_mode",
        "VARCHAR(16) NOT NULL DEFAULT 'on_demand' CHECK (fulfillment_mode IN ('on_demand', 'stocked'))",
    ),
    ("cost_basis_usd", "REAL"),
    (
        "inventory_lot_id",
        "INTEGER REFERENCES inventory_lots(id) ON DELETE SET NULL",
    ),
    ("pinned_competitor_ids", "TEXT"),
    ("excluded_competitor_ids", "TEXT"),
    ("pinned_plati_id_cb", "INTEGER"),
    ("pinned_plati_id_c", "INTEGER"),
)


@dataclass(slots=True)
class MigrationReport:
    """Structured outcome of running the Phase 2 migration."""

    dialect: str
    masked_target: str
    dry_run: bool
    before_counts: dict[str, int]
    after_counts: dict[str, int]
    statements_planned: list[str] = field(default_factory=list)
    statements_executed: int = 0
    already_up_to_date: bool = False
    schema_version: Optional[str] = None
    verified_tables: list[str] = field(default_factory=list)
    verified_digiseller_columns: list[str] = field(default_factory=list)


def _split_sql_statements(sql_text: str) -> list[str]:
    """Strip single-line SQL comments and split into executable statements."""
    cleaned_lines = [
        line for line in sql_text.splitlines() if not line.lstrip().startswith("--")
    ]
    joined = "\n".join(cleaned_lines)
    return [stmt.strip() for stmt in joined.split(";") if stmt.strip()]


def load_postgres_ddl_statements(sql_path: Path = MIGRATION_SQL_PATH) -> list[str]:
    """Load idempotent PostgreSQL DDL statements from the migration SQL file."""
    return _split_sql_statements(sql_path.read_text(encoding="utf-8"))


async def _inspect_schema(
    conn: AsyncConnection,
) -> tuple[set[str], set[str], set[str]]:
    def _do_inspect(sync_conn) -> tuple[set[str], set[str], set[str]]:  # type: ignore[no-untyped-def]
        insp = inspect(sync_conn)
        tables = set(insp.get_table_names())
        cols: set[str] = set()
        if "digiseller_listings" in tables:
            cols = {c["name"] for c in insp.get_columns("digiseller_listings")}
        indexes: set[str] = set()
        for tbl in ("inventory_lots", "competitor_price_history"):
            if tbl in tables:
                indexes.update(
                    idx["name"]
                    for idx in insp.get_indexes(tbl)
                    if idx.get("name")
                )
        return tables, cols, indexes

    return await conn.run_sync(_do_inspect)


async def _collect_row_counts(
    conn: AsyncConnection,
    existing_tables: set[str],
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for table in VERIFIED_TABLES:
        if table not in existing_tables:
            counts[table] = 0
            continue
        val = await conn.scalar(text(f"SELECT COUNT(*) FROM {table}"))
        counts[table] = int(val or 0)
    return counts


async def run_phase2_migration(
    *,
    database_url: Optional[str] = None,
    dry_run: bool = False,
    sql_path: Path = MIGRATION_SQL_PATH,
) -> MigrationReport:
    """
    Execute (or preview with ``dry_run=True``) the idempotent Phase 2 schema migration.
    """
    resolved_url = (
        database_url
        or os.environ.get("DATABASE_URL")
        or settings.DATABASE_URL
        or ""
    ).strip()
    dialect = detect_database_dialect(resolved_url)
    masked = mask_database_target(resolved_url)

    engine = create_configured_async_engine(resolved_url)
    try:
        async with engine.connect() as conn:
            tables_before, digi_cols_before, indexes_before = await _inspect_schema(conn)
            before_counts = await _collect_row_counts(conn, tables_before)

            current_schema_version: Optional[str] = None
            if "system_settings" in tables_before:
                current_schema_version = await conn.scalar(
                    text("SELECT value FROM system_settings WHERE key = 'SCHEMA_VERSION'")
                )
            await conn.rollback()

        expected_index_names = {
            "ix_inventory_lots_xbox_product_id",
            "ix_inventory_lots_digiseller_product_id",
            "ix_competitor_price_history_xbox_product_id",
            "ix_competitor_price_history_plati_product_id",
            "ix_competitor_price_history_seller_id",
            "ix_competitor_price_history_observed_at",
            "ix_comp_hist_plati_observed",
            "ix_comp_hist_xbox_observed",
        }
        missing_tables = not {
            "inventory_lots",
            "competitor_price_history",
        }.issubset(tables_before)
        missing_cols = (
            "digiseller_listings" in tables_before
            and not set(EXPECTED_DIGISELLER_COLUMNS).issubset(digi_cols_before)
        )
        missing_indexes = not expected_index_names.issubset(indexes_before)

        if dialect == "sqlite":
            planned: list[str] = []
            if "xbox_games" not in tables_before or "digiseller_listings" not in tables_before:
                planned.append(
                    "-- Base tables missing; Base.metadata.create_all() will initialize all tables"
                )
            for stmt in _SQLITE_STATEMENTS_PRE:
                upper = stmt.upper()
                if upper.startswith("CREATE TABLE"):
                    if "INVENTORY_LOTS" in upper and "inventory_lots" not in tables_before:
                        planned.append(stmt)
                    elif (
                        "COMPETITOR_PRICE_HISTORY" in upper
                        and "competitor_price_history" not in tables_before
                    ):
                        planned.append(stmt)
                elif upper.startswith("CREATE INDEX"):
                    # Format: CREATE INDEX IF NOT EXISTS <name> ON ...
                    idx_name = stmt.split()[5]
                    if idx_name not in indexes_before:
                        planned.append(stmt)
            if "digiseller_listings" in tables_before:
                for col_name, col_def in _SQLITE_ADDITIVE_COLUMNS:
                    if col_name not in digi_cols_before:
                        planned.append(
                            f"ALTER TABLE digiseller_listings ADD COLUMN {col_name} {col_def}"
                        )
            needed_ddl = bool(planned)
        else:
            all_pg_stmts = load_postgres_ddl_statements(sql_path)
            needed_ddl = (
                missing_tables
                or missing_cols
                or missing_indexes
                or not {"xbox_games", "digiseller_listings", "system_settings"}.issubset(
                    tables_before
                )
            )
            planned = all_pg_stmts if needed_ddl else []

        already_up_to_date = (
            not needed_ddl
            and str(current_schema_version or "").strip() == TARGET_SCHEMA_VERSION
        )

        if dry_run or already_up_to_date:
            return MigrationReport(
                dialect=dialect,
                masked_target=masked,
                dry_run=dry_run,
                before_counts=before_counts,
                after_counts=dict(before_counts),
                statements_planned=planned,
                statements_executed=0,
                already_up_to_date=already_up_to_date,
                schema_version=(
                    str(current_schema_version)
                    if current_schema_version is not None
                    else None
                ),
                verified_tables=sorted(tables_before),
                verified_digiseller_columns=sorted(digi_cols_before),
            )

        executed = 0
        async with engine.begin() as conn:
            if dialect == "sqlite" and not {
                "ms_accounts",
                "xbox_games",
                "digiseller_listings",
                "orders",
                "system_settings",
            }.issubset(tables_before):
                await conn.run_sync(Base.metadata.create_all)
                tables_now, digi_cols_now, _ = await _inspect_schema(conn)
                for col_name, col_def in _SQLITE_ADDITIVE_COLUMNS:
                    if col_name not in digi_cols_now:
                        await conn.execute(
                            text(
                                f"ALTER TABLE digiseller_listings ADD COLUMN {col_name} {col_def}"
                            )
                        )
                        executed += 1
                for stmt in _SQLITE_STATEMENTS_PRE:
                    await conn.execute(text(stmt))
                    executed += 1
            elif dialect == "sqlite":
                for stmt in planned:
                    if stmt.startswith("--"):
                        continue
                    await conn.execute(text(stmt))
                    executed += 1
            else:
                if not {"xbox_games", "digiseller_listings", "system_settings"}.issubset(
                    tables_before
                ):
                    await conn.run_sync(Base.metadata.create_all)
                for stmt in planned:
                    await conn.execute(text(stmt))
                    executed += 1

        maker = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        async with maker() as session:
            setting = await session.get(SystemSetting, "SCHEMA_VERSION")
            if setting is None:
                session.add(
                    SystemSetting(key="SCHEMA_VERSION", value=TARGET_SCHEMA_VERSION)
                )
            elif setting.value != TARGET_SCHEMA_VERSION:
                setting.value = TARGET_SCHEMA_VERSION
            await session.commit()

        async with engine.connect() as conn:
            tables_after, digi_cols_after, _ = await _inspect_schema(conn)
            after_counts = await _collect_row_counts(conn, tables_after)
            saved_version = await conn.scalar(
                text("SELECT value FROM system_settings WHERE key = 'SCHEMA_VERSION'")
            )
            await conn.rollback()

        for table in VERIFIED_TABLES:
            if after_counts[table] != before_counts[table]:
                raise RuntimeError(
                    f"Row count mismatch after migration on '{table}': "
                    f"before={before_counts[table]} != after={after_counts[table]}"
                )

        for req_table in ("inventory_lots", "competitor_price_history"):
            if req_table not in tables_after:
                raise RuntimeError(f"Expected table '{req_table}' missing after migration.")

        missing_after = [
            col for col in EXPECTED_DIGISELLER_COLUMNS if col not in digi_cols_after
        ]
        if missing_after:
            raise RuntimeError(
                f"Expected digiseller_listings columns missing after migration: {missing_after}"
            )

        return MigrationReport(
            dialect=dialect,
            masked_target=masked,
            dry_run=False,
            before_counts=before_counts,
            after_counts=after_counts,
            statements_planned=planned,
            statements_executed=executed,
            already_up_to_date=already_up_to_date,
            schema_version=str(saved_version) if saved_version is not None else None,
            verified_tables=sorted(tables_after),
            verified_digiseller_columns=sorted(digi_cols_after),
        )
    finally:
        await engine.dispose()


def format_migration_report(report: MigrationReport) -> str:
    """Format a concise human-readable migration report."""
    mode = "DRY-RUN (no changes applied)" if report.dry_run else "APPLIED"
    before_str = ", ".join(f"{k}={v}" for k, v in report.before_counts.items())
    after_str = ", ".join(f"{k}={v}" for k, v in report.after_counts.items())
    lines = [
        "=== Phase 2 Schema Migration Report ===",
        f"Dialect        : {report.dialect}",
        f"Target         : {report.masked_target}",
        f"Mode           : {mode}",
        f"Before Counts  : {before_str}",
        f"After Counts   : {after_str}",
        f"Zero Data Loss : {'YES' if report.before_counts == report.after_counts else 'NO'}",
        f"SCHEMA_VERSION : {report.schema_version}",
        f"No-Op Status   : {'Already up-to-date' if report.already_up_to_date else 'Changes applied/planned'}",
        f"DDL Statements : planned={len(report.statements_planned)}, executed={report.statements_executed}",
    ]
    if report.dry_run and report.statements_planned:
        lines.append("")
        lines.append("--- Planned SQL ---")
        lines.extend(report.statements_planned)
    return "\n".join(lines)


def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run idempotent Phase 2 schema migration on Supabase PostgreSQL or SQLite."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print migration plan and current row counts without mutating the database.",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Optional DATABASE_URL override (defaults to active .env / settings.DATABASE_URL).",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    logger.remove()
    logger.add(sys.stderr, level="WARNING")

    args = _parse_args(argv)
    report = asyncio.run(
        run_phase2_migration(
            database_url=args.database_url,
            dry_run=bool(args.dry_run),
        )
    )
    print(format_migration_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
