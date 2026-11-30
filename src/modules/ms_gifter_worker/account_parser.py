"""
src/modules/ms_gifter_worker/account_parser.py
==============================================
Bulk MS account parser, credential JSON encoder/decoder, Fernet encryption
helpers, and DB bulk-import service with duplicate email/proxy checks.

Supported string formats:
  - Outlook OAuth2 (4-7 pipe-separated fields):
      email|password|refresh_token|client_id
      email|password|refresh_token|client_id|proxy_url
      email|password|refresh_token|client_id|proxy_url|balance_usd
      email|password|refresh_token|client_id|proxy_url|balance_usd|funding_rate
  - Standard TOTP (3-6 pipe-separated fields):
      email|password|totp_secret
      email|password|totp_secret|proxy_url
      email|password|totp_secret|proxy_url|balance_usd
      email|password|totp_secret|proxy_url|balance_usd|funding_rate

Credentials are serialized as JSON and encrypted via ``src.core.crypto`` into
``MSAccount.encrypted_totp_secret`` so no DB schema changes are required.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Any, Literal, Optional
from urllib.parse import urlparse

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.crypto import decrypt, encrypt, get_encryption_key
from src.db.models import MSAccount, MSAccountStatus, SystemSetting

ALLOWED_PROXY_SCHEMES: frozenset[str] = frozenset(
    {"http", "https", "socks4", "socks5", "socks5h"}
)
DIRECT_PROXY_SCHEME = "direct"
SKIP_INPUT_TOKENS: frozenset[str] = frozenset({"skip", "no", "none", "-"})

CredentialType = Literal["outlook_oauth2", "totp", "manual"]


@dataclass(slots=True)
class ParsedMSAccount:
    """Validated account record parsed from a single pipe-delimited string."""

    email: str
    password: str
    credential_type: CredentialType
    refresh_token: Optional[str] = None
    client_id: Optional[str] = None
    totp_secret: Optional[str] = None
    proxy_url: Optional[str] = None
    balance_usd: float = 0.0
    funding_rate: Optional[float] = None

    def to_secret_json(self) -> str:
        """Encode OAuth2, TOTP, or manual credentials into JSON for encrypted storage."""
        if self.credential_type == "outlook_oauth2":
            if not self.refresh_token or not self.client_id:
                raise ValueError(
                    "Outlook OAuth2 account requires non-empty refresh_token and client_id."
                )
            return encode_outlook_oauth2_secret(self.refresh_token, self.client_id)

        if self.credential_type == "manual":
            return encode_manual_secret()

        if not self.totp_secret:
            raise ValueError("TOTP account requires non-empty totp_secret.")
        return encode_totp_secret(self.totp_secret)


@dataclass(slots=True)
class BulkImportErrorItem:
    """Details of a single line skipped/rejected during bulk import."""

    line_number: int
    email_hint: str
    reason: str


@dataclass(slots=True)
class BulkImportResult:
    """Summary returned after bulk-importing lines into ``ms_accounts``."""

    imported: list[MSAccount] = field(default_factory=list)
    errors: list[BulkImportErrorItem] = field(default_factory=list)


# ------------------------------------------------------------------ #
#  Field Validators                                                    #
# ------------------------------------------------------------------ #


def validate_email(raw: str) -> str:
    email = raw.strip().lower()
    if not email or len(email) > 254 or " " in email or "@" not in email:
        raise ValueError("Invalid email format | صيغة البريد الإلكتروني غير صحيحة.")
    local, _, domain = email.partition("@")
    if not local or "." not in domain or domain.startswith(".") or domain.endswith("."):
        raise ValueError("Invalid email domain | نطاق البريد الإلكتروني غير صحيح.")
    return email


def validate_password(raw: str) -> str:
    password = raw.strip()
    if not password:
        raise ValueError("Password cannot be empty | كلمة المرور مطلوبة.")
    return password


def validate_totp_secret(raw: str) -> str:
    secret = "".join(raw.split())
    if not secret:
        raise ValueError("TOTP secret cannot be empty | رمز TOTP مطلوب.")
    return secret


def validate_proxy_url(raw: str) -> str:
    proxy = raw.strip()
    if not proxy or len(proxy) > 512:
        raise ValueError("Invalid proxy URL length | رابط البروكسي غير صالح.")
    try:
        parsed = urlparse(proxy)
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid proxy URL port | منفذ البروكسي غير صالح: {exc}") from exc

    if parsed.scheme.lower() not in ALLOWED_PROXY_SCHEMES or not parsed.hostname:
        raise ValueError(
            "Proxy URL must use http/https/socks4/socks5 with a valid host "
            "(e.g. socks5://user:pass@host:port) | رابط البروكسي غير مكتمل."
        )
    return proxy


def parse_balance_usd(raw: str) -> float:
    cleaned = raw.strip().lstrip("$").replace(",", "").strip()
    try:
        val = float(cleaned)
    except ValueError as exc:
        raise ValueError(
            "Balance must be a valid number >= 0 | الرصيد يجب أن يكون رقماً >= 0."
        ) from exc
    if not math.isfinite(val) or val < 0.0:
        raise ValueError("Balance must be >= 0 USD | الرصيد يجب أن يكون 0 أو أكثر.")
    return val


def parse_funding_rate(raw: str) -> float:
    cleaned = raw.strip()
    try:
        val = float(cleaned)
    except ValueError as exc:
        raise ValueError(
            "Funding rate must be a number in (0, 1], e.g. 0.85 | نسبة التمويل غير صالحة."
        ) from exc
    if not math.isfinite(val) or val <= 0.0 or val > 1.0:
        raise ValueError(
            "Funding rate must satisfy 0 < rate <= 1 | يجب أن تكون النسبة بين 0 و 1."
        )
    return val


def is_skip_token(raw: str) -> bool:
    """Return True if the user supplied an explicit skip token ('skip', 'no', 'none', '-')."""
    return raw.strip().lower() in SKIP_INPUT_TOKENS


def make_direct_proxy_url(email: str) -> str:
    """Build a unique direct:// placeholder URL for accounts operating without a proxy."""
    normalized = validate_email(email)
    return f"{DIRECT_PROXY_SCHEME}://{normalized}"


def is_direct_proxy_url(proxy_url: Optional[str]) -> bool:
    """Return True when proxy_url is a direct:// no-proxy placeholder."""
    return bool(
        proxy_url and proxy_url.strip().lower().startswith(f"{DIRECT_PROXY_SCHEME}://")
    )


def _looks_like_proxy_url(raw: str) -> bool:
    return "://" in raw.strip()


def _mask_email_hint(raw: str) -> str:
    cleaned = raw.strip()
    if "@" not in cleaned:
        return cleaned[:24] if cleaned else "<empty>"
    local, domain = cleaned.split("@", 1)
    prefix = local[:2] if len(local) > 2 else local[:1]
    return f"{prefix}***@{domain}"


# ------------------------------------------------------------------ #
#  Credential JSON Encoding / Decoding & Encryption                    #
# ------------------------------------------------------------------ #


def encode_outlook_oauth2_secret(refresh_token: str, client_id: str) -> str:
    """Serialize Outlook OAuth2 refresh credentials as compact JSON."""
    rt = refresh_token.strip()
    cid = client_id.strip()
    if not rt or not cid:
        raise ValueError("refresh_token and client_id must be non-empty.")
    return json.dumps(
        {
            "type": "outlook_oauth2",
            "refresh_token": rt,
            "client_id": cid,
        },
        separators=(",", ":"),
    )


def encode_totp_secret(secret: str) -> str:
    """Serialize a standard TOTP secret as compact JSON."""
    cleaned = validate_totp_secret(secret)
    return json.dumps(
        {
            "type": "totp",
            "secret": cleaned,
        },
        separators=(",", ":"),
    )


def encode_manual_secret() -> str:
    """Serialize a manual-auth marker (no TOTP/OAuth2) as compact JSON."""
    return json.dumps({"type": "manual"}, separators=(",", ":"))


def decode_secret_payload(raw_decrypted: str) -> dict[str, Any]:
    """
    Decode decrypted ``MSAccount.encrypted_totp_secret`` contents.

    Supports:
      - JSON ``{"type": "outlook_oauth2", "refresh_token": "...", "client_id": "..."}``
      - JSON ``{"type": "totp", "secret": "..."}``
      - JSON ``{"type": "manual"}``
      - Legacy plain TOTP secret string (returned normalized as ``{"type": "totp", "secret": ...}``)
    """
    text = raw_decrypted.strip()
    if not text:
        raise ValueError("Decrypted credential secret is empty.")

    if text.startswith("{"):
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Malformed credential JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("Credential JSON payload must be an object.")

        cred_type = payload.get("type")
        if cred_type == "outlook_oauth2":
            rt = str(payload.get("refresh_token") or "").strip()
            cid = str(payload.get("client_id") or "").strip()
            if not rt or not cid:
                raise ValueError("outlook_oauth2 credential missing refresh_token or client_id.")
            return {
                "type": "outlook_oauth2",
                "refresh_token": rt,
                "client_id": cid,
            }
        if cred_type == "totp":
            sec = validate_totp_secret(str(payload.get("secret") or ""))
            return {"type": "totp", "secret": sec}
        if cred_type == "manual":
            return {"type": "manual"}

        raise ValueError(f"Unsupported credential type: {cred_type!r}")

    return {"type": "totp", "secret": validate_totp_secret(text)}


def encrypt_account_credentials(
    parsed: ParsedMSAccount,
    *,
    key: Optional[bytes] = None,
) -> tuple[str, str]:
    """
    Encrypt ``password`` and serialized credential JSON via ``src.core.crypto``.

    Returns:
        ``(encrypted_password, encrypted_totp_secret)``
    """
    fernet_key = key if key is not None else get_encryption_key()
    enc_password = encrypt(parsed.password, fernet_key)
    enc_secret = encrypt(parsed.to_secret_json(), fernet_key)
    return enc_password, enc_secret


def decrypt_account_password(account: MSAccount, *, key: Optional[bytes] = None) -> str:
    """Decrypt ``MSAccount.encrypted_password`` using Fernet key."""
    fernet_key = key if key is not None else get_encryption_key()
    return decrypt(account.encrypted_password, fernet_key)


def decrypt_account_secret(
    account: MSAccount,
    *,
    key: Optional[bytes] = None,
) -> dict[str, Any]:
    """Decrypt and decode ``MSAccount.encrypted_totp_secret`` into a typed dict."""
    fernet_key = key if key is not None else get_encryption_key()
    raw = decrypt(account.encrypted_totp_secret, fernet_key)
    return decode_secret_payload(raw)


def detect_account_auth_type(
    account: MSAccount,
    *,
    key: Optional[bytes] = None,
) -> str:
    """Safely inspect an MSAccount's credential type without raising on invalid/legacy tokens."""
    try:
        payload = decrypt_account_secret(account, key=key)
        return str(payload.get("type") or "unknown")
    except Exception:
        return "unknown"


# ------------------------------------------------------------------ #
#  Line & Bulk String Parsing                                          #
# ------------------------------------------------------------------ #


def parse_account_line(
    line: str,
    *,
    default_balance_usd: float = 0.0,
    default_funding_rate: Optional[float] = None,
) -> ParsedMSAccount:
    """
    Parse one pipe-delimited account line.

    Supports:
      - ``email|password|refresh_token|client_id``
      - ``email|password|refresh_token|client_id|proxy_url[|balance_usd[|funding_rate]]``
      - ``email|password|totp_secret``
      - ``email|password|totp_secret|proxy_url[|balance_usd[|funding_rate]]``
    """
    stripped = line.strip()
    if not stripped:
        raise ValueError("Account line is empty.")

    parts = [part.strip() for part in stripped.split("|")]
    count = len(parts)
    if count < 3 or count > 7:
        raise ValueError(
            "Expected 3 to 7 pipe-separated fields: "
            "email|password|refresh_token|client_id[|proxy_url|balance_usd|funding_rate] "
            "or email|password|totp_secret[|proxy_url|balance_usd|funding_rate]."
        )

    email = validate_email(parts[0])
    password = validate_password(parts[1])

    proxy_raw: Optional[str] = None
    balance_raw: Optional[str] = None
    rate_raw: Optional[str] = None

    if count == 3:
        cred_type: CredentialType = "totp"
        totp_secret = validate_totp_secret(parts[2])
        refresh_token = None
        client_id = None
    elif count == 4 and _looks_like_proxy_url(parts[3]):
        cred_type = "totp"
        totp_secret = validate_totp_secret(parts[2])
        refresh_token = None
        client_id = None
        proxy_raw = parts[3]
    elif count == 4:
        cred_type = "outlook_oauth2"
        refresh_token = parts[2]
        client_id = parts[3]
        totp_secret = None
    elif count in (5, 6) and _looks_like_proxy_url(parts[3]):
        cred_type = "totp"
        totp_secret = validate_totp_secret(parts[2])
        refresh_token = None
        client_id = None
        proxy_raw = parts[3]
        balance_raw = parts[4] or None
        if count == 6:
            rate_raw = parts[5] or None
    else:
        # 5, 6, or 7 fields in Outlook OAuth2 format:
        # email|password|refresh_token|client_id|proxy_url[|balance_usd[|funding_rate]]
        cred_type = "outlook_oauth2"
        refresh_token = parts[2]
        client_id = parts[3]
        totp_secret = None
        proxy_raw = parts[4] or None
        if count >= 6:
            balance_raw = parts[5] or None
        if count == 7:
            rate_raw = parts[6] or None

    if cred_type == "outlook_oauth2":
        if not refresh_token:
            raise ValueError("refresh_token cannot be empty.")
        if not client_id:
            raise ValueError("client_id cannot be empty.")

    proxy_url = validate_proxy_url(proxy_raw) if proxy_raw else None
    balance_usd = (
        parse_balance_usd(balance_raw)
        if balance_raw is not None
        else float(default_balance_usd)
    )
    funding_rate = (
        parse_funding_rate(rate_raw)
        if rate_raw is not None
        else default_funding_rate
    )

    return ParsedMSAccount(
        email=email,
        password=password,
        credential_type=cred_type,
        refresh_token=refresh_token,
        client_id=client_id,
        totp_secret=totp_secret,
        proxy_url=proxy_url,
        balance_usd=balance_usd,
        funding_rate=funding_rate,
    )


def parse_bulk_accounts(
    raw_text: str,
    *,
    default_balance_usd: float = 0.0,
    default_funding_rate: Optional[float] = None,
) -> list[ParsedMSAccount]:
    """Parse multiple non-empty lines of account strings into ``ParsedMSAccount`` items."""
    parsed: list[ParsedMSAccount] = []
    for line_no, raw_line in enumerate(raw_text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        try:
            parsed.append(
                parse_account_line(
                    stripped,
                    default_balance_usd=default_balance_usd,
                    default_funding_rate=default_funding_rate,
                )
            )
        except ValueError as exc:
            raise ValueError(f"Line {line_no}: {exc}") from exc
    return parsed


# ------------------------------------------------------------------ #
#  DB Bulk Import                                                      #
# ------------------------------------------------------------------ #


async def _resolve_default_rate(session: AsyncSession) -> float:
    setting = await session.get(SystemSetting, "DEFAULT_FUNDING_RATE")
    if setting is not None:
        try:
            val = float(setting.value.strip())
            if math.isfinite(val) and 0.0 < val <= 1.0:
                return val
        except ValueError:
            pass
    return float(settings.DEFAULT_FUNDING_RATE)


async def bulk_import_accounts(
    session: AsyncSession,
    raw_text: str,
    *,
    key: Optional[bytes] = None,
) -> BulkImportResult:
    """
    Parse bulk lines and safely import unique MS accounts into DB.

    Performs duplicate checks on both ``email`` (case-insensitive) and
    ``proxy_url`` against existing DB rows and earlier lines in the same batch.
    Requires ``proxy_url`` on every row because ``MSAccount.proxy_url`` is
    NOT NULL and UNIQUE in the database schema.
    """
    fernet_key = key if key is not None else get_encryption_key()
    default_rate = await _resolve_default_rate(session)

    existing_rows = (
        await session.execute(select(MSAccount.id, MSAccount.email, MSAccount.proxy_url))
    ).all()
    seen_emails: dict[str, int] = {str(e).lower(): int(aid) for aid, e, _ in existing_rows}
    seen_proxies: dict[str, int] = {str(p): int(aid) for aid, _, p in existing_rows}

    batch_emails: set[str] = set()
    batch_proxies: set[str] = set()
    result = BulkImportResult()

    for line_no, raw_line in enumerate(raw_text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        first_col = stripped.split("|", 1)[0]
        email_hint = _mask_email_hint(first_col)

        try:
            parsed = parse_account_line(
                stripped,
                default_balance_usd=0.0,
                default_funding_rate=default_rate,
            )
        except ValueError as exc:
            result.errors.append(
                BulkImportErrorItem(line_number=line_no, email_hint=email_hint, reason=str(exc))
            )
            continue

        email_hint = _mask_email_hint(parsed.email)
        if not parsed.proxy_url:
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason=(
                        "Missing proxy_url (required unique static US proxy per MSAccount): "
                        "use email|pass|refresh_token|client_id|proxy_url|balance_usd|funding_rate."
                    ),
                )
            )
            continue

        if parsed.email in seen_emails:
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason=f"Duplicate email (already exists as MSAccount #{seen_emails[parsed.email]}).",
                )
            )
            continue
        if parsed.email in batch_emails:
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason="Duplicate email within import batch.",
                )
            )
            continue

        if parsed.proxy_url in seen_proxies:
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason=f"Duplicate proxy_url (used by MSAccount #{seen_proxies[parsed.proxy_url]}).",
                )
            )
            continue
        if parsed.proxy_url in batch_proxies:
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason="Duplicate proxy_url within import batch.",
                )
            )
            continue

        # Double-check against concurrent DB writes before inserting
        dup_email_id = await session.scalar(
            select(MSAccount.id).where(func.lower(MSAccount.email) == parsed.email)
        )
        if dup_email_id is not None:
            seen_emails[parsed.email] = int(dup_email_id)
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason=f"Duplicate email (already exists as MSAccount #{dup_email_id}).",
                )
            )
            continue

        dup_proxy_id = await session.scalar(
            select(MSAccount.id).where(MSAccount.proxy_url == parsed.proxy_url)
        )
        if dup_proxy_id is not None:
            seen_proxies[parsed.proxy_url] = int(dup_proxy_id)
            result.errors.append(
                BulkImportErrorItem(
                    line_number=line_no,
                    email_hint=email_hint,
                    reason=f"Duplicate proxy_url (used by MSAccount #{dup_proxy_id}).",
                )
            )
            continue

        enc_password, enc_secret = encrypt_account_credentials(parsed, key=fernet_key)
        account = MSAccount(
            email=parsed.email,
            encrypted_password=enc_password,
            encrypted_totp_secret=enc_secret,
            proxy_url=parsed.proxy_url,
            balance_usd=parsed.balance_usd,
            funding_rate=(
                parsed.funding_rate if parsed.funding_rate is not None else default_rate
            ),
            status=MSAccountStatus.active.value,
        )
        session.add(account)
        await session.flush()

        batch_emails.add(parsed.email)
        batch_proxies.add(parsed.proxy_url)
        seen_emails[parsed.email] = int(account.id)
        seen_proxies[parsed.proxy_url] = int(account.id)
        result.imported.append(account)

    return result
