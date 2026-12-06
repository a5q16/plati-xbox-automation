"""
scripts/verify_system.py
========================
Read-only Single Source-of-Truth Baseline Report & CLI health diagnostic for the
Plati Arbitrage Platform.

Reports & verifies:
  1. Current git branch & commit hash
  2. Active DATABASE_URL dialect (postgresql vs sqlite — FAILS with clear Supabase
     remediation instructions if local .env still points to sqlite)
  3. Required .env keys present and non-empty (incl. non-example.com PORTAL_BASE_URL)
  4. src/core/crypto.py Fernet round-trip encryption/decryption
  5. Live DB counts: MSAccount (active count + min/max funding rates),
     DigisellerListing (active count), ignored partner count (AUTO_SYNC_IGNORED:*),
     SteamBonusKey, Order, and PANIC_STOP state
  6. DRY_RUN & PANIC_STOP states, plus verification that DRY_RUN=true blocks external
     Digiseller price/listing mutations
  7. Live Digiseller API login (POST /api/apilogin) & permissions (GET /api/token/perms)
  8. Live Fulfillment Portal health check (GET {PORTAL_BASE_URL}/health)
  9. Optional `--probe-plati-api`: read-only check of Plati Partner/XML & public JSON
     API endpoints (`https://plati.market/api/` — categories, seller items, feedback)
     for Phase 3 Winner Finder readiness

Usage:
    python scripts/verify_system.py
    python scripts/verify_system.py --probe-plati-api
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlsplit, urlunsplit

import httpx
from loguru import logger
from sqlalchemy import func, inspect as sa_inspect, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.core.config import settings
from src.core.crypto import decrypt, encrypt, get_encryption_key
from src.core.pricing import calculate_min_sell_price
from src.db.models import (
    DigisellerListing,
    InventoryLot,
    MSAccount,
    MSAccountStatus,
    Order,
    SteamBonusKey,
    SystemSetting,
    XboxGame,
)
from src.db.session import create_configured_async_engine
from src.modules.digiseller_client.auth import DIGISELLER_API_BASE, DigisellerAuth
from src.modules.digiseller_client.client import DigisellerClient
from src.modules.market_scanner.repricer import (
    LISTING_FLOOR_PREFIX,
    calculate_breakeven_sell_price,
    listing_floor_key,
    parse_competitor_id_list,
    parse_listing_floor,
)
from src.modules.market_scanner.scanner_service import resolve_listing_cost_and_rate

EXPECTED_PHASE2_TABLES: tuple[str, ...] = (
    "inventory_lots",
    "competitor_price_history",
)

EXPECTED_PHASE2_DIGISELLER_COLUMNS: tuple[str, ...] = (
    "fulfillment_mode",
    "cost_basis_usd",
    "inventory_lot_id",
    "pinned_competitor_ids",
    "excluded_competitor_ids",
    "pinned_plati_id_cb",
    "pinned_plati_id_c",
)

REQUIRED_ENV_KEYS: tuple[str, ...] = (
    "ENCRYPTION_KEY",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_ADMIN_ID",
    "DIGISELLER_SELLER_ID",
    "DIGISELLER_API_KEY",
    "PORTAL_BASE_URL",
)

IGNORED_PARTNER_PREFIX = "AUTO_SYNC_IGNORED:"


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Single readiness check outcome."""

    name: str
    passed: bool
    detail: str

    def format_line(self) -> str:
        tag = "[PASS]" if self.passed else "[FAIL]"
        return f"{tag} {self.name}: {self.detail}"


@dataclass(frozen=True, slots=True)
class PlatiEndpointProbe:
    """Read-only probe outcome for a Plati/Digiseller API endpoint."""

    name: str
    method: str
    url: str
    status_code: Optional[int]
    payload_format: str  # "JSON" | "XML" | "HTML" | "YML" | "ERROR"
    usable: bool
    detail: str

    def format_line(self) -> str:
        status_str = f"HTTP {self.status_code}" if self.status_code is not None else "ERR"
        usable_tag = "[USABLE]" if self.usable else "[LIMITED/FAIL]"
        return (
            f"  {usable_tag:<14} {self.name:<28} | {self.method:<4} {status_str:<8} | "
            f"{self.payload_format:<5} | {self.detail}"
        )


def _parse_dotenv(dotenv_path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not dotenv_path.is_file():
        return values
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        key = k.strip()
        val = v.strip().strip('"').strip("'")
        if key:
            values[key] = val
    return values


def get_git_baseline(repo_root: Path = PROJECT_ROOT) -> dict[str, Any]:
    """Return current git commit hash, short hash, branch, and dirty flag."""

    def _run_git(*args: str) -> Optional[str]:
        try:
            proc = subprocess.run(
                ["git", "-C", str(repo_root), *args],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
        except Exception:
            return None
        if proc.returncode != 0:
            return None
        return proc.stdout.strip()

    commit_hash = _run_git("rev-parse", "HEAD") or "unknown"
    short_hash = _run_git("rev-parse", "--short=7", "HEAD") or (
        commit_hash[:7] if commit_hash != "unknown" else "unknown"
    )
    branch = _run_git("rev-parse", "--abbrev-ref", "HEAD") or "unknown"
    porcelain = _run_git("status", "--porcelain")
    return {
        "commit_hash": commit_hash,
        "short_hash": short_hash,
        "branch": branch,
        "dirty": bool(porcelain),
    }


def detect_database_dialect(database_url: str) -> str:
    """Classify an active SQLAlchemy DATABASE_URL as 'postgresql', 'sqlite', or scheme."""
    raw = (database_url or "").strip().lower()
    if not raw:
        return "unknown"
    if raw.startswith(("postgresql", "postgres://")):
        return "postgresql"
    if raw.startswith("sqlite"):
        return "sqlite"
    scheme = urlsplit(raw).scheme
    return scheme or "unknown"


def mask_database_target(database_url: str) -> str:
    """Mask userinfo credentials in DATABASE_URL before printing to stdout."""
    raw = (database_url or "").strip()
    if not raw:
        return "unset"
    if raw.lower().startswith("sqlite"):
        return raw
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return "postgresql (unparseable)"
    host = parsed.hostname or "?"
    port = f":{parsed.port}" if parsed.port else ""
    netloc = f"***@{host}{port}" if (parsed.username or parsed.password) else f"{host}{port}"
    return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))


def check_database_dialect(
    database_url: Optional[str] = None,
    dotenv_path: Optional[Path] = None,
) -> CheckResult:
    """
    Verify active DATABASE_URL targets PostgreSQL (Supabase), failing with clear
    remediation instructions if local .env is still pointing to sqlite.
    """
    if database_url is not None:
        resolved = database_url.strip()
    elif dotenv_path is not None:
        resolved = (_parse_dotenv(dotenv_path).get("DATABASE_URL") or "").strip()
    else:
        env_vals = _parse_dotenv(PROJECT_ROOT / ".env")
        resolved = (
            os.environ.get("DATABASE_URL")
            or env_vals.get("DATABASE_URL")
            or settings.DATABASE_URL
            or ""
        ).strip()

    dialect = detect_database_dialect(resolved)
    masked = mask_database_target(resolved)
    if dialect == "postgresql":
        return CheckResult(
            name="Database dialect (Supabase PostgreSQL)",
            passed=True,
            detail=f"postgresql ({masked})",
        )

    return CheckResult(
        name="Database dialect (Supabase PostgreSQL)",
        passed=False,
        detail=(
            f"Active DATABASE_URL uses '{dialect}' ({masked}) instead of Supabase PostgreSQL! "
            "Remediation: set DATABASE_URL in .env to your Supabase PostgreSQL pooler URI "
            "(e.g. postgresql://postgres.<project_ref>:<password>@aws-0-<region>.pooler.supabase.com:6543/postgres) "
            "so local_scan.py, verify_system.py, and Vercel share one database."
        ),
    )


def check_env_keys(dotenv_path: Optional[Path] = None) -> CheckResult:
    """Verify all required environment keys are present and non-empty."""
    path = dotenv_path if dotenv_path is not None else (PROJECT_ROOT / ".env")
    if not path.is_file():
        return CheckResult(
            name=".env required keys",
            passed=False,
            detail=f"Missing .env file at {path}",
        )

    file_vals = _parse_dotenv(path)
    missing: list[str] = []
    invalid: list[str] = []

    for key in REQUIRED_ENV_KEYS:
        val = file_vals.get(key) or os.environ.get(key) or ""
        val = str(val).strip()
        if not val:
            missing.append(key)
            continue
        if key == "PORTAL_BASE_URL" and "example.com" in val.lower():
            invalid.append(f"{key} contains example.com")
            continue
        if key in ("TELEGRAM_ADMIN_ID", "DIGISELLER_SELLER_ID"):
            try:
                if int(val) <= 0:
                    invalid.append(f"{key}<=0")
            except ValueError:
                invalid.append(f"{key}=non-int")

    if missing or invalid:
        parts: list[str] = []
        if missing:
            parts.append(f"missing/empty={', '.join(missing)}")
        if invalid:
            parts.append(f"invalid={', '.join(invalid)}")
        return CheckResult(
            name=".env required keys",
            passed=False,
            detail="; ".join(parts),
        )

    return CheckResult(
        name=".env required keys",
        passed=True,
        detail=f"All {len(REQUIRED_ENV_KEYS)} required keys present",
    )


def check_crypto_roundtrip() -> CheckResult:
    """Verify ENCRYPTION_KEY loads cleanly and Fernet encrypt/decrypt round-trips."""
    try:
        key = get_encryption_key()
        sample = "plati-verify-system-roundtrip-check"
        token = encrypt(sample, key)
        recovered = decrypt(token, key)
        if recovered != sample:
            return CheckResult(
                name="Crypto Fernet round-trip",
                passed=False,
                detail="Decrypted text did not match original plaintext",
            )
        return CheckResult(
            name="Crypto Fernet round-trip",
            passed=True,
            detail="Fernet key valid; encrypt/decrypt round-trip OK",
        )
    except Exception as exc:
        return CheckResult(
            name="Crypto Fernet round-trip",
            passed=False,
            detail=str(exc),
        )


async def check_dry_run_mutation_guard() -> CheckResult:
    """
    Verify programmatically that ``DRY_RUN=True`` blocks external Digiseller
    price and listing mutations with zero outbound HTTP calls.
    """
    attempted_calls: list[tuple[str, str]] = []

    def _forbid_http(request: httpx.Request) -> httpx.Response:
        attempted_calls.append((request.method, str(request.url)))
        raise AssertionError(
            f"DRY_RUN=True leaked external HTTP call: {request.method} {request.url}"
        )

    orig_dry_run = settings.DRY_RUN
    settings.DRY_RUN = True
    try:
        auth = DigisellerAuth(
            seller_id=settings.DIGISELLER_SELLER_ID or 1,
            api_key=settings.DIGISELLER_API_KEY or "dry-run-probe",
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(_forbid_http)
        ) as mock_http:
            client = DigisellerClient(auth, mock_http)
            await client.update_prices_bulk({999999: Decimal("19.99")})
            await client.set_product_active(999999, False)
            created_id = await client.create_uniquefixed_product(
                "DryRunProbe", Decimal("19.99"), 1, "Probe"
            )
        if attempted_calls or created_id != 0:
            return CheckResult(
                name="DRY_RUN mutation guard",
                passed=False,
                detail=(
                    f"DRY_RUN=True failed to block mutations "
                    f"(calls={attempted_calls}, created_id={created_id})"
                ),
            )
        return CheckResult(
            name="DRY_RUN mutation guard",
            passed=True,
            detail=(
                f"Verified DRY_RUN=True blocks update_prices_bulk, set_product_active, "
                f"and create_uniquefixed_product (0 HTTP calls; live DRY_RUN={orig_dry_run})"
            ),
        )
    except Exception as exc:
        return CheckResult(
            name="DRY_RUN mutation guard",
            passed=False,
            detail=str(exc),
        )
    finally:
        settings.DRY_RUN = orig_dry_run


async def fetch_database_snapshot(database_url: Optional[str] = None) -> dict[str, Any]:
    """Read live operational counts, funding-rate bounds, ignored partners, and PANIC_STOP."""
    db_url = database_url or settings.DATABASE_URL
    engine = create_configured_async_engine(db_url)
    maker = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    try:
        async with maker() as session:
            await session.execute(text("SELECT 1"))

            ms_total = await session.scalar(select(func.count(MSAccount.id))) or 0
            ms_active_stats = (
                await session.execute(
                    select(
                        func.count(MSAccount.id),
                        func.min(MSAccount.funding_rate),
                        func.max(MSAccount.funding_rate),
                    ).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).one()
            ms_active = int(ms_active_stats[0] or 0)
            min_rate = float(ms_active_stats[1]) if ms_active_stats[1] is not None else None
            max_rate = float(ms_active_stats[2]) if ms_active_stats[2] is not None else None

            listings_total = (
                await session.scalar(select(func.count(DigisellerListing.id))) or 0
            )
            listings_active = (
                await session.scalar(
                    select(func.count(DigisellerListing.id)).where(
                        DigisellerListing.is_active.is_(True)
                    )
                )
                or 0
            )
            ignored_partners = (
                await session.scalar(
                    select(func.count(SystemSetting.key)).where(
                        SystemSetting.key.like(f"{IGNORED_PARTNER_PREFIX}%")
                    )
                )
                or 0
            )
            steam_total = await session.scalar(select(func.count(SteamBonusKey.id))) or 0
            steam_available = (
                await session.scalar(
                    select(func.count(SteamBonusKey.id)).where(
                        SteamBonusKey.is_used.is_(False)
                    )
                )
                or 0
            )
            orders_total = await session.scalar(select(func.count(Order.id))) or 0
            panic_setting = await session.get(SystemSetting, "PANIC_STOP")
            panic_stop = (
                panic_setting is not None
                and panic_setting.value.strip().lower() == "true"
            )

        return {
            "ms_total": int(ms_total),
            "ms_active": ms_active,
            "min_rate": min_rate,
            "max_rate": max_rate,
            "listings_total": int(listings_total),
            "listings_active": int(listings_active),
            "ignored_partners": int(ignored_partners),
            "steam_total": int(steam_total),
            "steam_available": int(steam_available),
            "orders_total": int(orders_total),
            "panic_stop": bool(panic_stop),
        }
    finally:
        await engine.dispose()


async def check_database_counts(
    database_url: Optional[str] = None,
    *,
    snapshot_out: Optional[dict[str, Any]] = None,
) -> CheckResult:
    """Verify read-only DB connectivity and summarize core operational counts."""
    try:
        snap = await fetch_database_snapshot(database_url)
    except Exception as exc:
        return CheckResult(
            name="Database connectivity & counts",
            passed=False,
            detail=str(exc),
        )

    if snapshot_out is not None:
        snapshot_out.update(snap)

    rate_str = (
        f"{snap['min_rate']:.4f}".rstrip("0").rstrip(".")
        + ".."
        + f"{snap['max_rate']:.4f}".rstrip("0").rstrip(".")
        if snap["min_rate"] is not None and snap["max_rate"] is not None
        else "N/A"
    )
    return CheckResult(
        name="Database connectivity & counts",
        passed=True,
        detail=(
            f"MSAccount={snap['ms_total']} (active={snap['ms_active']}, rates={rate_str}), "
            f"DigisellerListing={snap['listings_total']} (active={snap['listings_active']}), "
            f"IgnoredPartners={snap['ignored_partners']}, "
            f"SteamBonusKey={snap['steam_available']}/{snap['steam_total']}, "
            f"Order={snap['orders_total']}, PANIC_STOP={snap['panic_stop']}"
        ),
    )


async def check_digiseller_auth_and_perms(
    *,
    http_client: Optional[httpx.AsyncClient] = None,
    seller_id: Optional[int] = None,
    api_key: Optional[str] = None,
    base_url: str = DIGISELLER_API_BASE,
) -> CheckResult:
    """Verify live read-only Digiseller authentication and token permissions."""
    sid = seller_id if seller_id is not None else settings.DIGISELLER_SELLER_ID
    key = api_key if api_key is not None else settings.DIGISELLER_API_KEY
    if not sid or sid <= 0 or not key.strip():
        return CheckResult(
            name="Digiseller API auth & perms",
            passed=False,
            detail="DIGISELLER_SELLER_ID or DIGISELLER_API_KEY is not configured",
        )

    auth = DigisellerAuth(sid, key, base_url=base_url)
    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=15.0)
    try:
        token = await auth.get_token(http=client)
        resp = await client.get(
            f"{base_url.rstrip('/')}/api/token/perms",
            params={"token": token},
            headers={"Accept": "application/json"},
        )
        if resp.status_code >= 400:
            return CheckResult(
                name="Digiseller API auth & perms",
                passed=False,
                detail=f"/api/token/perms HTTP {resp.status_code}: {resp.text[:200]}",
            )
        payload: Any = resp.json()
        if isinstance(payload, dict) and payload.get("retval") not in (None, 0, "0"):
            return CheckResult(
                name="Digiseller API auth & perms",
                passed=False,
                detail=f"/api/token/perms retval={payload.get('retval')} ({payload.get('retdesc') or payload.get('desc')})",
            )
        perms_summary = (
            payload.get("perms") or payload.get("permissions") or payload.get("content") or payload
            if isinstance(payload, dict)
            else payload
        )
        return CheckResult(
            name="Digiseller API auth & perms",
            passed=True,
            detail=f"Authenticated seller_id={sid}; perms={str(perms_summary)[:160]}",
        )
    except Exception as exc:
        return CheckResult(
            name="Digiseller API auth & perms",
            passed=False,
            detail=str(exc),
        )
    finally:
        if owns_client:
            await client.aclose()


async def check_portal_health(
    *,
    http_client: Optional[httpx.AsyncClient] = None,
    portal_base_url: Optional[str] = None,
) -> CheckResult:
    """Verify GET {PORTAL_BASE_URL}/health responds HTTP 200."""
    base = (portal_base_url or settings.PORTAL_BASE_URL).strip().rstrip("/")
    if not base.startswith(("http://", "https://")):
        return CheckResult(
            name="Portal /health reachability",
            passed=False,
            detail=f"Invalid PORTAL_BASE_URL: {base!r}",
        )

    health_url = f"{base}/health"
    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=15.0, follow_redirects=True)
    try:
        resp = await client.get(health_url, headers={"Accept": "application/json"})
        if resp.status_code != 200:
            return CheckResult(
                name="Portal /health reachability",
                passed=False,
                detail=f"GET {health_url} returned HTTP {resp.status_code}",
            )
        try:
            body = resp.json()
        except ValueError:
            body = resp.text[:120]
        return CheckResult(
            name="Portal /health reachability",
            passed=True,
            detail=f"GET {health_url} -> 200 OK ({body})",
        )
    except Exception as exc:
        return CheckResult(
            name="Portal /health reachability",
            passed=False,
            detail=f"GET {health_url} failed: {exc}",
        )
    finally:
        if owns_client:
            await client.aclose()


def _inspect_probe_payload(
    resp: httpx.Response,
    expected_kind: str,
) -> tuple[str, bool, str]:
    """Classify HTTP response payload into (format, usable, detail_summary)."""
    body_text = resp.text or ""
    if resp.status_code != 200:
        return "ERROR", False, f"HTTP {resp.status_code}: {body_text[:100]!r}"

    stripped = body_text.lstrip()
    if expected_kind == "HTML":
        usable = len(stripped) > 0 and "<html" in stripped.lower()
        return "HTML", usable, f"len={len(body_text):,} bytes"

    if expected_kind == "YML":
        usable = "<yml_catalog" in stripped.lower() or "<?xml" in stripped.lower()
        return "YML", usable, f"header={stripped[:80]!r}"

    if expected_kind == "XML" or stripped.startswith("<"):
        try:
            root = ET.fromstring(body_text)
        except ET.ParseError as exc:
            return "XML", False, f"XML parse error: {exc}"
        retval_el = root.find(".//retval")
        retdesc_el = root.find(".//retdesc")
        retval = retval_el.text.strip() if retval_el is not None and retval_el.text else ""
        retdesc = retdesc_el.text.strip() if retdesc_el is not None and retdesc_el.text else ""
        if retval in ("0", ""):
            cnt_el = root.find(".//cnt_goods")
            cnt_info = f", cnt_goods={cnt_el.text}" if cnt_el is not None and cnt_el.text else ""
            return "XML", True, f"retval={retval or '0'}{cnt_info}"
        return "XML", False, f"retval={retval} ({retdesc[:100]})"

    try:
        data = resp.json()
    except ValueError:
        return "TEXT", False, f"Non-JSON response: {stripped[:100]!r}"

    if isinstance(data, list):
        return "JSON", len(data) > 0, f"list[{len(data)}]"
    if isinstance(data, dict):
        retval = data.get("retval")
        if retval is not None and str(retval) != "0":
            desc = data.get("retdesc") or data.get("desc") or ""
            return "JSON", False, f"retval={retval} ({str(desc)[:100]})"
        keys = list(data.keys())[:6]
        extra = ""
        if "totalItems" in data:
            extra = f", totalItems={data.get('totalItems')}"
        elif "cnt_goods" in data:
            extra = f", cnt_goods={data.get('cnt_goods')}"
        elif isinstance(data.get("content"), dict) and "total_count" in data["content"]:
            extra = f", total_count={data['content'].get('total_count')}"
        elif isinstance(data.get("items"), list):
            extra = f", items={len(data['items'])}"
        return "JSON", True, f"keys={keys}{extra}"

    return "JSON", False, f"Unexpected JSON type {type(data).__name__}"


async def probe_plati_api_endpoints(
    *,
    http_client: Optional[httpx.AsyncClient] = None,
    seller_id: Optional[int] = None,
    api_key: Optional[str] = None,
    digiseller_base_url: str = DIGISELLER_API_BASE,
) -> list[PlatiEndpointProbe]:
    """
    Perform read-only probes on Plati Partner/XML API endpoints (`https://plati.market/api/`)
    and complementary public/authenticated Digiseller JSON endpoints for Phase 3 Winner Finder.
    """
    sid = seller_id if seller_id is not None else (settings.DIGISELLER_SELLER_ID or 1460977)
    key = api_key if api_key is not None else settings.DIGISELLER_API_KEY
    guid_agent = (os.environ.get("PLATI_GUID_AGENT") or "").strip()

    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(
        timeout=15.0,
        follow_redirects=True,
        headers={"User-Agent": "PlatiVerifySystemProbe/1.0"},
    )
    probes: list[PlatiEndpointProbe] = []

    sample_good_id = "5957900"

    specs: list[tuple[str, str, str, dict[str, Any], Optional[str], str]] = [
        (
            "plati_api_docs",
            "GET",
            "https://plati.market/api/",
            {"lang": "en-US"},
            None,
            "HTML",
        ),
        (
            "plati_xml_categories",
            "POST",
            "https://plati.market/xml/sections.asp",
            {},
            f"<digiseller.request><guid_agent>{guid_agent}</guid_agent><id_catalog>1</id_catalog></digiseller.request>",
            "XML",
        ),
        (
            "plati_xml_category_items",
            "POST",
            "https://plati.market/xml/goods.asp",
            {},
            f"<digiseller.request><guid_agent>{guid_agent}</guid_agent><id_section>20884</id_section><rows>3</rows></digiseller.request>",
            "XML",
        ),
        (
            "plati_xml_seller_items",
            "POST",
            "https://plati.market/xml/seller_goods.asp",
            {},
            f"<digiseller.request><id_seller>{int(sid)}</id_seller><rows>3</rows></digiseller.request>",
            "XML",
        ),
        (
            "plati_xml_feedback",
            "POST",
            "https://plati.market/xml/responses.asp",
            {},
            f"<digiseller.request><guid_agent>{guid_agent}</guid_agent><id_seller>{int(sid)}</id_seller><id_good>{sample_good_id}</id_good><rows>3</rows></digiseller.request>",
            "XML",
        ),
        (
            "plati_xml_seller_info",
            "POST",
            "https://plati.market/xml/seller_info.asp",
            {},
            f"<digiseller.request><guid_agent>{guid_agent}</guid_agent><id_seller>{int(sid)}</id_seller></digiseller.request>",
            "XML",
        ),
        (
            "plati_api_suggest",
            "GET",
            "https://plati.market/api/suggest.ashx",
            {"q": "Elden Ring", "lang": "en-US"},
            None,
            "JSON",
        ),
        (
            "plati_api_search_json",
            "GET",
            "https://plati.market/api/search.ashx",
            {"query": "Xbox", "response": "json", "pagesize": 5},
            None,
            "JSON",
        ),
        (
            "digiseller_cataloguer_cats",
            "GET",
            "https://api.digiseller.com/api/cataloguer/front/categories",
            {"ownerId": "plati", "lang": "en-US"},
            None,
            "JSON",
        ),
        (
            "digiseller_cataloguer_pop",
            "GET",
            "https://api.digiseller.com/api/cataloguer/front/products",
            {
                "ownerId": "plati",
                "currency": "USD",
                "page": 1,
                "count": 3,
                "sortBy": "popular",
                "categoryId": 33177,
            },
            None,
            "JSON",
        ),
        (
            "digiseller_reviews_json",
            "GET",
            f"{digiseller_base_url.rstrip('/')}/api/reviews",
            {"seller_id": int(sid), "type": "all", "rows": 3},
            None,
            "JSON",
        ),
    ]

    try:
        for name, method, url, params, xml_body, expected_kind in specs:
            try:
                if method == "POST":
                    resp = await client.post(
                        url,
                        content=(xml_body or "").encode("utf-8"),
                        headers={"Content-Type": "application/xml"},
                    )
                else:
                    resp = await client.get(
                        url,
                        params=params,
                        headers={"Accept": "application/json, text/xml, */*"},
                    )
                fmt, usable, detail = _inspect_probe_payload(resp, expected_kind)
                probes.append(
                    PlatiEndpointProbe(
                        name=name,
                        method=method,
                        url=url,
                        status_code=resp.status_code,
                        payload_format=fmt,
                        usable=usable,
                        detail=detail,
                    )
                )
            except Exception as exc:
                probes.append(
                    PlatiEndpointProbe(
                        name=name,
                        method=method,
                        url=url,
                        status_code=None,
                        payload_format="ERROR",
                        usable=False,
                        detail=str(exc),
                    )
                )

        # Streamed check for YML feed (read only first chunk to verify HTTP 200 + XML header)
        yml_url = "https://plati.market/feed_games.yml"
        try:
            async with client.stream("GET", yml_url) as stream_resp:
                chunk_bytes = b""
                async for chunk in stream_resp.aiter_bytes():
                    chunk_bytes += chunk
                    if len(chunk_bytes) >= 512:
                        break
                preview = chunk_bytes[:512].decode("utf-8", errors="replace").lstrip()
                if stream_resp.status_code == 200 and (
                    "<?xml" in preview.lower() or "<yml_catalog" in preview.lower()
                ):
                    probes.append(
                        PlatiEndpointProbe(
                            name="plati_yml_games_feed",
                            method="GET",
                            url=yml_url,
                            status_code=stream_resp.status_code,
                            payload_format="YML",
                            usable=True,
                            detail=f"streamed XML/YML header={preview[:70]!r}",
                        )
                    )
                else:
                    probes.append(
                        PlatiEndpointProbe(
                            name="plati_yml_games_feed",
                            method="GET",
                            url=yml_url,
                            status_code=stream_resp.status_code,
                            payload_format="YML",
                            usable=False,
                            detail=f"HTTP {stream_resp.status_code}: {preview[:80]!r}",
                        )
                    )
        except Exception as exc:
            probes.append(
                PlatiEndpointProbe(
                    name="plati_yml_games_feed",
                    method="GET",
                    url=yml_url,
                    status_code=None,
                    payload_format="ERROR",
                    usable=False,
                    detail=str(exc),
                )
            )

        # Authenticated Digiseller Seller Goods JSON (using existing Digiseller credentials)
        seller_goods_url = f"{digiseller_base_url.rstrip('/')}/api/seller-goods"
        if sid > 0 and key.strip():
            try:
                auth = DigisellerAuth(sid, key, base_url=digiseller_base_url)
                token = await auth.get_token(http=client)
                resp = await client.post(
                    seller_goods_url,
                    params={"token": token},
                    json={
                        "id_seller": int(sid),
                        "order_col": "cntsell",
                        "order_dir": "desc",
                        "rows": 3,
                        "page": 1,
                        "currency": "USD",
                    },
                    headers={"Accept": "application/json", "Content-Type": "application/json"},
                )
                fmt, usable, detail = _inspect_probe_payload(resp, "JSON")
                probes.append(
                    PlatiEndpointProbe(
                        name="digiseller_seller_goods_json",
                        method="POST",
                        url=seller_goods_url,
                        status_code=resp.status_code,
                        payload_format=fmt,
                        usable=usable,
                        detail=detail,
                    )
                )
            except Exception as exc:
                probes.append(
                    PlatiEndpointProbe(
                        name="digiseller_seller_goods_json",
                        method="POST",
                        url=seller_goods_url,
                        status_code=None,
                        payload_format="ERROR",
                        usable=False,
                        detail=str(exc),
                    )
                )
        else:
            probes.append(
                PlatiEndpointProbe(
                    name="digiseller_seller_goods_json",
                    method="POST",
                    url=seller_goods_url,
                    status_code=None,
                    payload_format="ERROR",
                    usable=False,
                    detail="DIGISELLER_SELLER_ID/API_KEY not configured",
                )
            )
    finally:
        if owns_client:
            await client.aclose()

    return probes


def _sanitize_secret(text: str, secret: str) -> str:
    """Redact any accidental reflection of a secret token from diagnostic output."""
    if secret and secret in text:
        return text.replace(secret, "***")
    return text


def _strip_json_fences(raw_text: str) -> str:
    stripped = raw_text.strip()
    if stripped.startswith("```"):
        stripped = re.sub(r"^```(?:json)?\s*", "", stripped, flags=re.IGNORECASE)
        stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


async def probe_llm_endpoint(
    *,
    http_client: Optional[httpx.AsyncClient] = None,
    llm_base_url: Optional[str] = None,
    llm_api_key: Optional[str] = None,
    llm_model: Optional[str] = None,
) -> CheckResult:
    """
    Send one minimal structured-JSON classification request to
    ``{LLM_API_BASE_URL}/chat/completions`` using ``LLM_MODEL`` and report
    HTTP status, latency, and valid JSON parse (never printing the API key).
    """
    dotenv_vals = _parse_dotenv(PROJECT_ROOT / ".env")
    base_url = (
        llm_base_url
        if llm_base_url is not None
        else (
            os.environ.get("LLM_API_BASE_URL")
            or dotenv_vals.get("LLM_API_BASE_URL")
            or settings.LLM_API_BASE_URL
            or ""
        )
    ).strip().rstrip("/")
    api_key = (
        llm_api_key
        if llm_api_key is not None
        else (
            os.environ.get("LLM_API_KEY")
            or dotenv_vals.get("LLM_API_KEY")
            or settings.LLM_API_KEY
            or ""
        )
    ).strip()
    model = (
        llm_model
        if llm_model is not None
        else (
            os.environ.get("LLM_MODEL")
            or dotenv_vals.get("LLM_MODEL")
            or settings.LLM_MODEL
            or ""
        )
    ).strip()

    if not base_url:
        return CheckResult(
            name="LLM JSON-mode probe",
            passed=False,
            detail="LLM_API_BASE_URL is not configured",
        )
    if not api_key:
        return CheckResult(
            name="LLM JSON-mode probe",
            passed=False,
            detail=f"LLM_API_KEY is not configured (base_url={base_url}, model={model})",
        )
    if not model:
        return CheckResult(
            name="LLM JSON-mode probe",
            passed=False,
            detail=f"LLM_MODEL is not configured (base_url={base_url})",
        )

    endpoint_url = (
        base_url
        if base_url.endswith("/chat/completions")
        else f"{base_url}/chat/completions"
    )
    payload = {
        "model": model,
        "temperature": 0,
        "max_tokens": 512,
        "response_format": {"type": "json_object"},
        "messages": [
            {
                "role": "system",
                "content": (
                    "You are a marketplace listing classifier. Respond ONLY with a valid "
                    "JSON object containing keys: delivery_type (string), is_key (boolean)."
                ),
            },
            {
                "role": "user",
                "content": "Classify: Elden Ring Xbox Series X|S 25-Digit Digital Key (US)",
            },
        ],
    }

    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=20.0, follow_redirects=True)
    started = time.perf_counter()
    try:
        resp = await client.post(
            endpoint_url,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            json=payload,
        )
        latency_ms = round((time.perf_counter() - started) * 1000.0, 1)
        if resp.status_code != 200:
            body_preview = _sanitize_secret((resp.text or "")[:200], api_key)
            return CheckResult(
                name="LLM JSON-mode probe",
                passed=False,
                detail=(
                    f"POST {endpoint_url} | model={model} | HTTP {resp.status_code} | "
                    f"latency={latency_ms:.1f}ms | error={body_preview}"
                ),
            )

        data = resp.json()
        choices = data.get("choices") if isinstance(data, dict) else None
        if not isinstance(choices, list) or not choices:
            return CheckResult(
                name="LLM JSON-mode probe",
                passed=False,
                detail=(
                    f"POST {endpoint_url} | model={model} | HTTP {resp.status_code} | "
                    f"latency={latency_ms:.1f}ms | missing choices"
                ),
            )
        msg = choices[0].get("message") if isinstance(choices[0], dict) else None
        content = msg.get("content") if isinstance(msg, dict) else None
        if not isinstance(content, str) or not content.strip():
            return CheckResult(
                name="LLM JSON-mode probe",
                passed=False,
                detail=(
                    f"POST {endpoint_url} | model={model} | HTTP {resp.status_code} | "
                    f"latency={latency_ms:.1f}ms | empty message content"
                ),
            )

        parsed = json.loads(_strip_json_fences(content))
        if not isinstance(parsed, dict) or not parsed:
            return CheckResult(
                name="LLM JSON-mode probe",
                passed=False,
                detail=(
                    f"POST {endpoint_url} | model={model} | HTTP {resp.status_code} | "
                    f"latency={latency_ms:.1f}ms | JSON is not a non-empty object"
                ),
            )

        safe_parsed = _sanitize_secret(
            json.dumps(parsed, ensure_ascii=False, separators=(",", ":")),
            api_key,
        )
        return CheckResult(
            name="LLM JSON-mode probe",
            passed=True,
            detail=(
                f"endpoint={endpoint_url} | model={model} | HTTP {resp.status_code} | "
                f"latency={latency_ms:.1f}ms | valid_json=True | output={safe_parsed}"
            ),
        )
    except Exception as exc:
        latency_ms = round((time.perf_counter() - started) * 1000.0, 1)
        return CheckResult(
            name="LLM JSON-mode probe",
            passed=False,
            detail=(
                f"POST {endpoint_url} | model={model} | latency={latency_ms:.1f}ms | "
                f"error={_sanitize_secret(str(exc), api_key)}"
            ),
        )
    finally:
        if owns_client:
            await client.aclose()


@dataclass(frozen=True, slots=True)
class PilotListingRow:
    """Single active tracked listing row for the Phase 4 pilot checklist."""

    digiseller_product_id: int
    xbox_product_id: str
    title: str
    fulfillment_mode: str
    lot_remaining: Optional[int]
    current_price_usd: Decimal
    hard_floor_usd: Decimal
    custom_floor_usd: Optional[Decimal]
    pinned_count: int
    excluded_count: int


@dataclass(slots=True)
class PilotCheckReport:
    """Complete Go/No-Go pilot cutover readiness report."""

    checks: list[CheckResult] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    listings: list[PilotListingRow] = field(default_factory=list)
    database_dialect: str = "unknown"
    database_target: str = "unset"
    schema_version: Optional[str] = None
    dry_run: bool = True
    panic_stop: Optional[bool] = None
    ms_active_count: int = 0
    ms_total_balance_usd: Decimal = Decimal("0.00")
    ms_min_rate: Optional[float] = None
    ms_max_rate: Optional[float] = None
    ignored_partners_count: int = 0
    llm_configured: bool = False
    llm_base_url: str = ""
    llm_model: str = ""
    go: bool = False
    _secret_to_redact: str = ""


async def run_pilot_check(
    *,
    database_url: Optional[str] = None,
    dotenv_path: Optional[Path] = None,
    http_client: Optional[httpx.AsyncClient] = None,
    portal_base_url: Optional[str] = None,
    llm_api_key: Optional[str] = None,
) -> PilotCheckReport:
    """Run the Phase 4 Go/No-Go pilot cutover readiness checklist."""
    env_file = dotenv_path if dotenv_path is not None else (PROJECT_ROOT / ".env")
    dotenv_vals = _parse_dotenv(env_file)

    resolved_db_url = (
        database_url
        if database_url is not None
        else (
            os.environ.get("DATABASE_URL")
            or dotenv_vals.get("DATABASE_URL")
            or settings.DATABASE_URL
            or ""
        )
    ).strip()

    dialect_res = check_database_dialect(database_url=resolved_db_url)
    dialect_name = detect_database_dialect(resolved_db_url)
    masked_db = mask_database_target(resolved_db_url)

    llm_base = (
        os.environ.get("LLM_API_BASE_URL")
        or dotenv_vals.get("LLM_API_BASE_URL")
        or settings.LLM_API_BASE_URL
        or ""
    ).strip()
    llm_model = (
        os.environ.get("LLM_MODEL")
        or dotenv_vals.get("LLM_MODEL")
        or settings.LLM_MODEL
        or ""
    ).strip()
    resolved_llm_key = (
        llm_api_key
        if llm_api_key is not None
        else (
            os.environ.get("LLM_API_KEY")
            or dotenv_vals.get("LLM_API_KEY")
            or settings.LLM_API_KEY
            or ""
        )
    ).strip()
    llm_configured = bool(llm_base and resolved_llm_key and llm_model)

    report = PilotCheckReport(
        database_dialect=dialect_name,
        database_target=masked_db,
        dry_run=bool(settings.DRY_RUN),
        llm_configured=llm_configured,
        llm_base_url=llm_base,
        llm_model=llm_model,
        _secret_to_redact=resolved_llm_key,
    )

    schema_version: Optional[str] = None
    missing_tables: list[str] = []
    missing_cols: list[str] = []
    db_error: Optional[str] = None
    panic_stop: Optional[bool] = None
    ms_active_count = 0
    ms_total_balance = Decimal("0.00")
    ms_min_rate: Optional[float] = None
    ms_max_rate: Optional[float] = None
    ignored_partners_count = 0
    listing_rows: list[PilotListingRow] = []

    engine = create_configured_async_engine(resolved_db_url)
    try:
        async with engine.connect() as conn:
            def _inspect_schema(sync_conn: Any) -> tuple[set[str], set[str]]:
                insp = sa_inspect(sync_conn)
                tables = set(insp.get_table_names())
                cols: set[str] = set()
                if "digiseller_listings" in tables:
                    cols = {c["name"] for c in insp.get_columns("digiseller_listings")}
                return tables, cols

            tables, digi_cols = await conn.run_sync(_inspect_schema)
            missing_tables = [t for t in EXPECTED_PHASE2_TABLES if t not in tables]
            missing_cols = [c for c in EXPECTED_PHASE2_DIGISELLER_COLUMNS if c not in digi_cols]
            await conn.rollback()

        maker = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
        async with maker() as session:
            await session.execute(text("SELECT 1"))
            schema_row = await session.get(SystemSetting, "SCHEMA_VERSION")
            schema_version = schema_row.value.strip() if schema_row is not None else None

            panic_row = await session.get(SystemSetting, "PANIC_STOP")
            panic_stop = (
                panic_row is not None
                and panic_row.value.strip().lower() == "true"
            )

            default_rate_row = await session.get(SystemSetting, "DEFAULT_FUNDING_RATE")
            default_rate = settings.default_funding_rate_decimal
            if default_rate_row is not None:
                try:
                    rv = Decimal(default_rate_row.value.strip())
                    if Decimal("0") < rv <= Decimal("1"):
                        default_rate = rv
                except Exception:
                    pass

            active_accounts = (
                await session.scalars(
                    select(MSAccount).where(MSAccount.status == MSAccountStatus.active.value)
                )
            ).all()
            ms_active_count = len(active_accounts)
            if active_accounts:
                ms_total_balance = sum(
                    (Decimal(str(a.balance_usd)) for a in active_accounts),
                    Decimal("0.00"),
                ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                ms_min_rate = min(float(a.funding_rate) for a in active_accounts)
                ms_max_rate = max(float(a.funding_rate) for a in active_accounts)

            ignored_rows = (
                await session.scalars(
                    select(SystemSetting).where(
                        SystemSetting.key.like(f"{IGNORED_PARTNER_PREFIX}%")
                    )
                )
            ).all()
            ignored_partners_count = sum(
                1 for row in ignored_rows if row.value.strip().lower() == "true"
            )

            active_db_rows = (
                await session.execute(
                    select(DigisellerListing, XboxGame, InventoryLot)
                    .join(XboxGame, DigisellerListing.xbox_product_id == XboxGame.product_id)
                    .outerjoin(
                        InventoryLot, DigisellerListing.inventory_lot_id == InventoryLot.id
                    )
                    .where(DigisellerListing.is_active.is_(True))
                    .order_by(DigisellerListing.id.asc())
                )
            ).all()

            floor_rows: dict[int, Decimal] = {}
            if active_db_rows:
                floor_keys = [
                    listing_floor_key(listing.digiseller_product_id)
                    for listing, _, _ in active_db_rows
                ]
                for frow in (
                    await session.scalars(
                        select(SystemSetting).where(SystemSetting.key.in_(floor_keys))
                    )
                ).all():
                    raw_pid = frow.key[len(LISTING_FLOOR_PREFIX) :]
                    if raw_pid.isdigit():
                        parsed_f = parse_listing_floor(frow.value)
                        if parsed_f is not None:
                            floor_rows[int(raw_pid)] = parsed_f

            min_profit = settings.min_net_profit_decimal
            total_fee = settings.total_fee_decimal
            for listing, game, lot in active_db_rows:
                xbox_cost, eff_rate, is_stocked = resolve_listing_cost_and_rate(
                    listing,
                    game,
                    active_accounts,
                    inventory_lot=lot,
                    default_rate=default_rate,
                )
                breakeven = calculate_breakeven_sell_price(
                    xbox_us_price_usd=xbox_cost,
                    funding_rate=eff_rate,
                    total_fee_pct=total_fee,
                )
                auto_floor = calculate_min_sell_price(
                    xbox_us_price_usd=xbox_cost,
                    funding_rate=eff_rate,
                    min_profit_usd=min_profit,
                    total_fee_pct=total_fee,
                )
                custom_floor = floor_rows.get(listing.digiseller_product_id)
                hard_floor = (
                    max(custom_floor, breakeven) if custom_floor is not None else auto_floor
                )
                curr_price = Decimal(str(listing.current_price_usd)).quantize(
                    Decimal("0.01"), rounding=ROUND_HALF_UP
                )
                pinned_cnt = len(parse_competitor_id_list(listing.pinned_competitor_ids))
                excl_cnt = len(parse_competitor_id_list(listing.excluded_competitor_ids))

                listing_rows.append(
                    PilotListingRow(
                        digiseller_product_id=int(listing.digiseller_product_id),
                        xbox_product_id=str(game.product_id),
                        title=str(game.title),
                        fulfillment_mode="stocked" if is_stocked else "on_demand",
                        lot_remaining=(
                            int(lot.quantity_remaining) if is_stocked and lot is not None else None
                        ),
                        current_price_usd=curr_price,
                        hard_floor_usd=hard_floor,
                        custom_floor_usd=custom_floor,
                        pinned_count=pinned_cnt,
                        excluded_count=excl_cnt,
                    )
                )
    except Exception as exc:
        db_error = str(exc)
    finally:
        await engine.dispose()

    report.schema_version = schema_version
    report.panic_stop = panic_stop
    report.ms_active_count = ms_active_count
    report.ms_total_balance_usd = ms_total_balance
    report.ms_min_rate = ms_min_rate
    report.ms_max_rate = ms_max_rate
    report.ignored_partners_count = ignored_partners_count
    report.listings = listing_rows

    # 1. PostgreSQL + SCHEMA_VERSION == "2" + Phase 2 tables/columns
    schema_ok = (
        db_error is None
        and dialect_res.passed
        and schema_version == "2"
        and not missing_tables
        and not missing_cols
    )
    if db_error is not None:
        db_detail = f"DB connection/inspection failed: {db_error}"
    elif not dialect_res.passed:
        db_detail = dialect_res.detail
    elif schema_version != "2" or missing_tables or missing_cols:
        db_detail = (
            f"dialect=postgresql ({masked_db}), SCHEMA_VERSION={schema_version!r} (expected '2'), "
            f"missing_tables={missing_tables}, missing_cols={missing_cols}"
        )
    else:
        db_detail = f"dialect=postgresql ({masked_db}), SCHEMA_VERSION='2', all Phase 2 tables/columns present"
    report.checks.append(
        CheckResult(name="1. Database PostgreSQL & Schema v2", passed=schema_ok, detail=db_detail)
    )

    # 2. Active MSAccount count, total USD balance & funding rates
    all_stocked = bool(listing_rows) and all(
        row.fulfillment_mode == "stocked" for row in listing_rows
    )
    ms_ok = db_error is None and (ms_active_count > 0 or all_stocked)
    rate_str = (
        f"{ms_min_rate:.4f}".rstrip("0").rstrip(".")
        + ".."
        + f"{ms_max_rate:.4f}".rstrip("0").rstrip(".")
        if ms_min_rate is not None and ms_max_rate is not None
        else "N/A"
    )
    ms_detail = (
        f"active={ms_active_count}, total_balance=${ms_total_balance:.2f}, funding_rates={rate_str}"
        if db_error is None
        else "DB unavailable"
    )
    report.checks.append(
        CheckResult(name="2. Active MSAccount Fleet", passed=ms_ok, detail=ms_detail)
    )

    # 3. Active DigisellerListing table + 0-pinned warning
    for row in listing_rows:
        if row.pinned_count == 0:
            report.warnings.append(
                f"Active listing #{row.digiseller_product_id} ({row.title}) has 0 pinned competitors (use /pin_comp)"
            )
    if db_error is None and not listing_rows:
        report.warnings.append("No active DigisellerListing rows tracked.")
    report.checks.append(
        CheckResult(
            name="3. Active Tracked Listings",
            passed=(db_error is None),
            detail=(
                f"{len(listing_rows)} active listing(s) inspected"
                if db_error is None
                else "DB unavailable"
            ),
        )
    )

    # 4. PANIC_STOP == false, PORTAL_BASE_URL /health HTTP 200 & DRY_RUN flag
    health_res = await check_portal_health(
        http_client=http_client,
        portal_base_url=portal_base_url,
    )
    safety_ok = (db_error is None) and (panic_stop is False) and health_res.passed
    report.checks.append(
        CheckResult(
            name="4. Safety Flags & Portal /health",
            passed=safety_ok,
            detail=(
                f"PANIC_STOP={panic_stop}, DRY_RUN={bool(settings.DRY_RUN)}, "
                f"portal_health={'200 OK' if health_res.passed else health_res.detail}"
            ),
        )
    )

    # 5. Partner safety (AUTO_SYNC_IGNORED:*)
    report.checks.append(
        CheckResult(
            name="5. Partner Safety (AUTO_SYNC_IGNORED)",
            passed=(db_error is None),
            detail=(
                f"{ignored_partners_count} ignored partner listing(s) active"
                if db_error is None
                else "DB unavailable"
            ),
        )
    )

    # 6. Groq LLM config presence (without printing key)
    llm_detail = (
        f"configured (base_url={llm_base}, model={llm_model}, api_key=PRESENT [redacted])"
        if llm_configured
        else f"LLM_API_KEY missing (base_url={llm_base or 'unset'}, model={llm_model or 'unset'})"
    )
    if not llm_configured:
        report.warnings.append("Groq LLM API key is not set (Winner Finder LLM fallback disabled).")
    report.checks.append(
        CheckResult(name="6. Groq LLM Config Presence", passed=True, detail=llm_detail)
    )

    report.go = all(c.passed for c in report.checks)
    return report


def format_pilot_check_report(report: PilotCheckReport) -> str:
    """Format the Phase 4 Go/No-Go pilot cutover checklist."""
    verdict = "GO — READY FOR PILOT CUTOVER" if report.go else "NO-GO — BLOCKERS PRESENT"
    lines = [
        "=== Plati Arbitrage Platform — Phase 4 Pilot Cutover Readiness (--pilot-check) ===",
        f"Verdict      : {verdict}",
        f"Database     : dialect={report.database_dialect} | target={report.database_target} | SCHEMA_VERSION={report.schema_version}",
        f"Safety Flags : DRY_RUN={report.dry_run} | PANIC_STOP={report.panic_stop}",
        "",
        "--- Go/No-Go Checklist ---",
    ]
    for item in report.checks:
        lines.append(item.format_line())

    lines.append("")
    lines.append("--- Active Tracked DigisellerListings ---")
    if not report.listings:
        lines.append("  (none)")
    else:
        lines.append(
            "  ID       | Title                          | Mode                | Price   | Floor (Custom)     | Pinned | Excl"
        )
        lines.append(
            "  ---------+--------------------------------+---------------------+---------+--------------------+--------+-----"
        )
        for row in report.listings:
            mode_str = (
                f"stocked({row.lot_remaining if row.lot_remaining is not None else '?'})"
                if row.fulfillment_mode == "stocked"
                else "on_demand"
            )
            floor_str = (
                f"${row.hard_floor_usd:.2f} (C:${row.custom_floor_usd:.2f})"
                if row.custom_floor_usd is not None
                else f"${row.hard_floor_usd:.2f} (auto)"
            )
            title_short = row.title[:30]
            lines.append(
                f"  #{row.digiseller_product_id:<7} | {title_short:<30} | {mode_str:<19} | "
                f"${row.current_price_usd:<6.2f} | {floor_str:<18} | {row.pinned_count:<6} | {row.excluded_count}"
            )

    if report.warnings:
        lines.append("")
        lines.append("--- Warnings ---")
        for warn in report.warnings:
            lines.append(f"  [WARN] {warn}")

    passed_count = sum(1 for c in report.checks if c.passed)
    lines.append("")
    lines.append(f"Checklist Summary: {passed_count}/{len(report.checks)} critical gates passed | Verdict: {verdict}")
    rendered = "\n".join(lines)
    return _sanitize_secret(rendered, report._secret_to_redact)


async def run_verification(
    *,
    probe_plati_api: bool = False,
    probe_llm: bool = False,
) -> tuple[list[CheckResult], dict[str, Any], list[PlatiEndpointProbe]]:
    """Execute all baseline readiness checks and optional Plati / LLM API probes."""
    db_snapshot: dict[str, Any] = {}
    git_info = get_git_baseline()

    results = [
        check_env_keys(),
        check_database_dialect(),
        check_crypto_roundtrip(),
        await check_dry_run_mutation_guard(),
        await check_database_counts(snapshot_out=db_snapshot),
        await check_digiseller_auth_and_perms(),
        await check_portal_health(),
    ]
    if probe_llm:
        results.append(await probe_llm_endpoint())

    probes = await probe_plati_api_endpoints() if probe_plati_api else []
    report_meta = {
        "git": git_info,
        "database_dialect": detect_database_dialect(settings.DATABASE_URL),
        "database_target": mask_database_target(settings.DATABASE_URL),
        "dry_run": bool(settings.DRY_RUN),
        "panic_stop": db_snapshot.get("panic_stop"),
        "db_snapshot": db_snapshot,
    }
    return results, report_meta, probes


def _format_baseline_report(
    results: list[CheckResult],
    meta: dict[str, Any],
    probes: list[PlatiEndpointProbe],
) -> str:
    git_info = meta.get("git", {})
    snap = meta.get("db_snapshot", {})
    dirty_tag = " (dirty)" if git_info.get("dirty") else ""
    min_r = snap.get("min_rate")
    max_r = snap.get("max_rate")
    rate_str = (
        f"{min_r:.4f}".rstrip("0").rstrip(".") + " .. " + f"{max_r:.4f}".rstrip("0").rstrip(".")
        if min_r is not None and max_r is not None
        else "N/A"
    )
    panic_val = meta.get("panic_stop")
    panic_str = str(panic_val) if panic_val is not None else "unknown (DB unreachable)"

    lines = [
        "=== Plati Arbitrage Platform — Single Source-of-Truth Baseline Report ===",
        f"Git          : branch={git_info.get('branch', 'unknown')} | "
        f"commit={git_info.get('commit_hash', 'unknown')}{dirty_tag}",
        f"Database     : dialect={meta.get('database_dialect', 'unknown')} | "
        f"target={meta.get('database_target', 'unknown')}",
        f"Safety Flags : DRY_RUN={meta.get('dry_run')} | PANIC_STOP={panic_str}",
        f"Live DB      : MSAccount active={snap.get('ms_active', 'N/A')}/{snap.get('ms_total', 'N/A')} "
        f"(rates: {rate_str}) | DigisellerListing active={snap.get('listings_active', 'N/A')}/"
        f"{snap.get('listings_total', 'N/A')} | IgnoredPartners={snap.get('ignored_partners', 'N/A')}",
        "",
        "--- Verification Checks ---",
    ]
    for item in results:
        lines.append(item.format_line())

    if probes:
        lines.append("")
        lines.append("--- Plati Partner/XML & Digiseller JSON API Probe (Read-Only) ---")
        for probe in probes:
            lines.append(probe.format_line())
        usable_cnt = sum(1 for p in probes if p.usable)
        lines.append(f"API Probe Summary: {usable_cnt}/{len(probes)} endpoints usable.")

    passed_count = sum(1 for item in results if item.passed)
    lines.append("")
    lines.append(f"Summary: {passed_count}/{len(results)} checks passed.")
    return "\n".join(lines)


def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Print baseline readiness report for Plati Arbitrage Platform."
    )
    parser.add_argument(
        "--probe-plati-api",
        action="store_true",
        help="Perform read-only probes on Plati Partner/XML and Digiseller JSON endpoints.",
    )
    parser.add_argument(
        "--probe-llm",
        action="store_true",
        help="Send one minimal JSON-mode classification probe to LLM_API_BASE_URL using LLM_MODEL.",
    )
    parser.add_argument(
        "--pilot-check",
        action="store_true",
        help="Print Phase 4 Go/No-Go pilot cutover readiness checklist.",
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
    if args.pilot_check:
        pilot_report = asyncio.run(run_pilot_check())
        print(format_pilot_check_report(pilot_report))
        return 0 if pilot_report.go else 1

    results, meta, probes = asyncio.run(
        run_verification(
            probe_plati_api=bool(args.probe_plati_api),
            probe_llm=bool(args.probe_llm),
        )
    )
    print(_format_baseline_report(results, meta, probes))
    passed_count = sum(1 for item in results if item.passed)
    return 0 if passed_count == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
