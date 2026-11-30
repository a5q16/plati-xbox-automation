"""
scripts/verify_system.py
========================
Read-only CLI readiness & health diagnostic script for the Plati Arbitrage Platform.

Checks and prints [PASS] / [FAIL] for:
  1. Required .env keys present and non-empty
  2. src/core/crypto.py Fernet round-trip encryption/decryption
  3. Database connectivity and row counts (MSAccount, DigisellerListing, SteamBonusKey, Order)
  4. Live Digiseller API login (POST /api/apilogin) & token permissions (GET /api/token/perms)
  5. Live Fulfillment Portal health check (GET {PORTAL_BASE_URL}/health)

Usage:
    python scripts/verify_system.py
"""

from __future__ import annotations

import asyncio
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.core.config import settings
from src.core.crypto import decrypt, encrypt, get_encryption_key
from src.db.models import DigisellerListing, MSAccount, Order, SteamBonusKey
from src.db.session import create_configured_async_engine
from src.modules.digiseller_client.auth import DIGISELLER_API_BASE, DigisellerAuth

REQUIRED_ENV_KEYS: tuple[str, ...] = (
    "ENCRYPTION_KEY",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_ADMIN_ID",
    "DIGISELLER_SELLER_ID",
    "DIGISELLER_API_KEY",
    "PORTAL_BASE_URL",
)


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Single readiness check outcome."""

    name: str
    passed: bool
    detail: str

    def format_line(self) -> str:
        tag = "[PASS]" if self.passed else "[FAIL]"
        return f"{tag} {self.name}: {self.detail}"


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


async def check_database_counts(database_url: Optional[str] = None) -> CheckResult:
    """Verify read-only DB connectivity and count core tables."""
    db_url = database_url or settings.DATABASE_URL
    engine = create_configured_async_engine(db_url)
    maker = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    try:
        async with maker() as session:
            await session.execute(text("SELECT 1"))
            ms_accounts = await session.scalar(select(func.count(MSAccount.id))) or 0
            listings = (
                await session.scalar(select(func.count(DigisellerListing.id))) or 0
            )
            steam_keys = await session.scalar(select(func.count(SteamBonusKey.id))) or 0
            orders = await session.scalar(select(func.count(Order.id))) or 0

        return CheckResult(
            name="Database connectivity & counts",
            passed=True,
            detail=(
                f"MSAccount={ms_accounts}, DigisellerListing={listings}, "
                f"SteamBonusKey={steam_keys}, Order={orders}"
            ),
        )
    except Exception as exc:
        return CheckResult(
            name="Database connectivity & counts",
            passed=False,
            detail=str(exc),
        )
    finally:
        await engine.dispose()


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


async def run_verification() -> list[CheckResult]:
    """Execute all 5 read-only readiness checks and return results."""
    results = [
        check_env_keys(),
        check_crypto_roundtrip(),
        await check_database_counts(),
        await check_digiseller_auth_and_perms(),
        await check_portal_health(),
    ]
    return results


def main() -> int:
    results = asyncio.run(run_verification())
    print("=== Plati Arbitrage Platform Readiness Check ===")
    for item in results:
        print(item.format_line())
    passed_count = sum(1 for item in results if item.passed)
    print(f"Summary: {passed_count}/{len(results)} checks passed.")
    return 0 if passed_count == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
