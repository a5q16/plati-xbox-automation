"""
src/modules/ms_gifter_worker/outlook_oauth.py
=============================================
Outlook OAuth2 email reader for assisted Xbox gift fulfillment.

Exchanges a stored Microsoft OAuth2 ``refresh_token`` + ``client_id`` for a
fresh ``access_token``, connects to Outlook via IMAP ``XOAUTH2``
(``outlook.office365.com:993``) with Microsoft Graph ``/me/messages`` fallback,
and extracts:
  - 25-char Xbox gift keys (``XXXXX-XXXXX-XXXXX-XXXXX-XXXXX``)
  - 4-8 digit Microsoft account login / security verification OTP codes

Respects ``settings.DRY_RUN``: returns simulated codes with zero network calls.
"""

from __future__ import annotations

import asyncio
import email
import email.policy
import email.utils
import html
import imaplib
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional, Sequence

import httpx
from loguru import logger

from src.core.config import settings
from src.core.exceptions import MSLoginError
from src.db.models import MSAccount
from src.modules.ms_gifter_worker.account_parser import decrypt_account_secret

MICROSOFT_TOKEN_URL = "https://login.microsoftonline.com/consumers/oauth2/v2.0/token"
IMAP_SCOPE = "https://outlook.office.com/IMAP.AccessAsUser.All offline_access"
GRAPH_SCOPE = "https://graph.microsoft.com/Mail.Read offline_access"
OUTLOOK_IMAP_HOST = "outlook.office365.com"
OUTLOOK_IMAP_PORT = 993
GRAPH_MESSAGES_URL = "https://graph.microsoft.com/v1.0/me/messages"

DEFAULT_LOOKBACK_MINUTES = 15
DRY_RUN_XBOX_GIFT_CODE = "DRYRN-FAKE1-KEY23-45678-9ABCD"
DRY_RUN_SECURITY_OTP = "482915"

XBOX_KEY_FULL_RE = re.compile(r"^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){4}$")
_XBOX_KEY_FIND_RE = re.compile(
    r"(?<![A-Z0-9-])([A-Za-z0-9]{5}(?:-[A-Za-z0-9]{5}){4})(?![A-Z0-9-])"
)

_STYLE_SCRIPT_RE = re.compile(r"<(?:style|script)\b[^>]*>.*?</(?:style|script)>", re.I | re.S)
_INLINE_TAG_RE = re.compile(
    r"</?(?:span|b|strong|i|em|u|font|a|code|small)\b[^>]*>", re.I
)
_BLOCK_END_TAG_RE = re.compile(r"</?(?:br|p|div|tr|li|td|th|h[1-6])\b[^>]*>", re.I)
_HTML_TAG_RE = re.compile(r"<[^>]+>")

_OTP_CONTEXT_RE = re.compile(
    r"(?:security\s+code|verification\s+code|single[- ]use\s+code|one[- ]time\s+code|"
    r"login\s+code|sign[- ]in\s+code|use\s+(?:this|the)\s+(?:following\s+)?code|"
    r"your\s+code(?:\s+is)?|code\s*[:\-]|"
    r"رمز\s+التحقق|رمز\s+الأمان|код\s+подтверждения|код\s+безопасности)"
    r"[^\d#\$\+\-\n]{0,40}(?:\n\s*){0,4}(?<![#\$\+\-\d])(\d{4,8})(?![\d%])",
    re.IGNORECASE,
)
_OTP_STANDALONE_LINE_RE = re.compile(r"^\s*(\d{4,8})\s*$", re.MULTILINE)

_TITLE_STOP_WORDS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "of",
        "in",
        "to",
        "a",
        "an",
        "edition",
        "standard",
        "xbox",
        "series",
        "one",
        "digital",
        "code",
        "game",
    }
)


@dataclass(slots=True)
class EmailMessageRecord:
    """Normalized email payload inspected by ``OutlookOAuthReader``."""

    subject: str
    sender: str
    received_at: datetime
    text_body: str = ""
    html_body: str = ""

    @property
    def combined_plain_text(self) -> str:
        parts: list[str] = []
        if self.text_body:
            parts.append(self.text_body)
        if self.html_body:
            parts.append(strip_html_to_text(self.html_body))
        return "\n".join(parts)


# ------------------------------------------------------------------ #
#  Text Cleaning & Code Extraction Helpers                             #
# ------------------------------------------------------------------ #


def strip_html_to_text(raw_html: str) -> str:
    """Strip HTML tags/styles/scripts cleanly while preserving line breaks."""
    cleaned = _STYLE_SCRIPT_RE.sub(" ", raw_html)
    cleaned = _INLINE_TAG_RE.sub("", cleaned)
    cleaned = _BLOCK_END_TAG_RE.sub("\n", cleaned)
    cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    cleaned = html.unescape(cleaned)
    cleaned = cleaned.replace("\xa0", " ").replace("\r\n", "\n").replace("\r", "\n")
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in cleaned.splitlines()]
    return "\n".join(line for line in lines if line)


def _normalize_search_text(raw: str, *, is_html: bool = False) -> str:
    if is_html or ("<" in raw and ">" in raw):
        return strip_html_to_text(raw)
    return html.unescape(raw).replace("\xa0", " ")


def extract_xbox_gift_code_from_text(raw: str, *, is_html: bool = False) -> Optional[str]:
    """
    Extract and normalize a 25-character Xbox gift key matching
    ``^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){4}$`` from email text or HTML.
    """
    if not raw:
        return None
    normalized_text = _normalize_search_text(raw, is_html=is_html)
    for candidate in _XBOX_KEY_FIND_RE.findall(normalized_text):
        upper = candidate.upper()
        if upper == "XXXXX-XXXXX-XXXXX-XXXXX-XXXXX":
            continue
        if XBOX_KEY_FULL_RE.fullmatch(upper):
            return upper
    return None


def extract_security_otp_from_text(raw: str, *, is_html: bool = False) -> Optional[str]:
    """
    Extract a 4-8 digit Microsoft security/verification OTP code from email text or HTML.
    """
    if not raw:
        return None
    normalized_text = _normalize_search_text(raw, is_html=is_html)

    context_match = _OTP_CONTEXT_RE.search(normalized_text)
    if context_match:
        return context_match.group(1)

    standalone_candidates = _OTP_STANDALONE_LINE_RE.findall(normalized_text)
    if standalone_candidates:
        # Prefer 6-8 digit codes over 4-digit numbers (which are more often years).
        for cand in standalone_candidates:
            if len(cand) >= 6:
                return cand
        return standalone_candidates[0]

    return None


def _is_microsoft_gift_email(msg: EmailMessageRecord) -> bool:
    sender_low = msg.sender.lower()
    haystack = f"{msg.subject}\n{msg.combined_plain_text}".lower()
    has_ms_sender = any(
        tok in sender_low for tok in ("microsoft", "xbox", "live.com", "outlook")
    )
    has_gift_context = any(
        kw in haystack
        for kw in (
            "gift",
            "xbox",
            "redeem",
            "digital code",
            "microsoft store",
            "подарок",
            "هدية",
        )
    )
    return has_ms_sender or has_gift_context


def _is_microsoft_security_email(msg: EmailMessageRecord) -> bool:
    sender_low = msg.sender.lower()
    haystack = f"{msg.subject}\n{msg.combined_plain_text}".lower()
    has_ms_sender = any(
        tok in sender_low
        for tok in ("accountprotection", "microsoft", "live.com", "outlook")
    )
    has_sec_context = any(
        kw in haystack
        for kw in (
            "security code",
            "verification code",
            "single-use code",
            "one-time code",
            "verify your",
            "sign-in",
            "login code",
            "رمز التحقق",
            "رمز الأمان",
            "код безопасности",
            "код подтверждения",
        )
    )
    return has_sec_context or (has_ms_sender and "code" in haystack)


def _matches_game_title(msg: EmailMessageRecord, expected_game_title: Optional[str]) -> bool:
    if not expected_game_title or not expected_game_title.strip():
        return True

    clean_expected = re.sub(r"[^a-z0-9\s]", " ", expected_game_title.lower())
    clean_expected = re.sub(r"\s+", " ", clean_expected).strip()
    if not clean_expected:
        return True

    haystack_raw = f"{msg.subject} {msg.combined_plain_text}".lower()
    haystack = re.sub(r"[^a-z0-9\s]", " ", haystack_raw)
    haystack = re.sub(r"\s+", " ", haystack)

    if clean_expected in haystack:
        return True

    all_tokens = [tok for tok in clean_expected.split() if len(tok) >= 2]
    core_tokens = [tok for tok in all_tokens if tok not in _TITLE_STOP_WORDS] or all_tokens
    if not core_tokens:
        return True

    matched = sum(1 for tok in core_tokens if re.search(rf"\b{re.escape(tok)}\b", haystack))
    needed = max(1, (len(core_tokens) * 6 + 9) // 10)  # ceil(60% of core tokens)
    return matched >= needed


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _decode_mime_email(raw_bytes: bytes) -> EmailMessageRecord:
    parsed = email.message_from_bytes(raw_bytes, policy=email.policy.default)
    subject = str(parsed.get("Subject") or "")
    sender = str(parsed.get("From") or "")

    date_header = parsed.get("Date")
    received_at = datetime.now(tz=timezone.utc)
    if date_header:
        try:
            dt = email.utils.parsedate_to_datetime(str(date_header))
            if dt is not None:
                received_at = _ensure_utc(dt)
        except (TypeError, ValueError):
            pass

    text_parts: list[str] = []
    html_parts: list[str] = []

    if parsed.is_multipart():
        for part in parsed.walk():
            if part.get_content_maintype() == "multipart":
                continue
            disp = str(part.get_content_disposition() or "").lower()
            if disp == "attachment":
                continue
            ctype = part.get_content_type()
            try:
                content = part.get_content()
            except Exception:
                payload = part.get_payload(decode=True) or b""
                charset = part.get_content_charset() or "utf-8"
                content = payload.decode(charset, errors="replace")
            if not isinstance(content, str):
                content = str(content)
            if ctype == "text/html":
                html_parts.append(content)
            elif ctype == "text/plain":
                text_parts.append(content)
    else:
        ctype = parsed.get_content_type()
        try:
            content = parsed.get_content()
        except Exception:
            payload = parsed.get_payload(decode=True) or b""
            charset = parsed.get_content_charset() or "utf-8"
            content = payload.decode(charset, errors="replace")
        if not isinstance(content, str):
            content = str(content)
        if ctype == "text/html":
            html_parts.append(content)
        else:
            text_parts.append(content)

    return EmailMessageRecord(
        subject=subject,
        sender=sender,
        received_at=received_at,
        text_body="\n".join(text_parts),
        html_body="\n".join(html_parts),
    )


def _sync_imap_fetch(
    *,
    email_addr: str,
    access_token: str,
    since_utc: datetime,
    host: str,
    port: int,
    max_messages: int,
    imap_factory: Optional[Callable[[str, int], Any]] = None,
) -> list[EmailMessageRecord]:
    """Connect to Outlook IMAP over TLS using XOAUTH2 and fetch recent emails."""
    conn_factory = imap_factory or (
        lambda h, p: imaplib.IMAP4_SSL(h, p, timeout=20.0)
    )
    conn = conn_factory(host, port)
    records: list[EmailMessageRecord] = []
    since_query = (since_utc - timedelta(days=1)).strftime("%d-%b-%Y")

    try:
        auth_bytes = f"user={email_addr}\x01auth=Bearer {access_token}\x01\x01".encode(
            "utf-8"
        )
        conn.authenticate("XOAUTH2", lambda _challenge: auth_bytes)

        for folder in ("INBOX", "Junk"):
            status, _ = conn.select(folder, readonly=True)
            if status != "OK":
                continue

            search_status, data = conn.search(None, f"(SINCE {since_query})")
            if search_status != "OK" or not data or not data[0]:
                continue

            msg_ids = data[0].split()
            for msg_id in reversed(msg_ids[-max_messages:]):
                fetch_status, msg_data = conn.fetch(msg_id, "(RFC822)")
                if fetch_status != "OK" or not msg_data:
                    continue
                for item in msg_data:
                    if isinstance(item, tuple) and isinstance(item[1], (bytes, bytearray)):
                        rec = _decode_mime_email(bytes(item[1]))
                        if rec.received_at >= since_utc:
                            records.append(rec)
    finally:
        try:
            conn.logout()
        except Exception:
            pass

    records.sort(key=lambda r: r.received_at, reverse=True)
    return records


# ------------------------------------------------------------------ #
#  OutlookOAuthReader                                                  #
# ------------------------------------------------------------------ #


class OutlookOAuthReader:
    """
    Async Outlook OAuth2 mailbox reader for extracting Xbox gift keys and
    Microsoft security OTP codes without Playwright browser sessions.
    """

    def __init__(
        self,
        *,
        http_client: Optional[httpx.AsyncClient] = None,
        imap_factory: Optional[Callable[[str, int], Any]] = None,
        token_url: str = MICROSOFT_TOKEN_URL,
        imap_host: str = OUTLOOK_IMAP_HOST,
        imap_port: int = OUTLOOK_IMAP_PORT,
        graph_messages_url: str = GRAPH_MESSAGES_URL,
        max_messages: int = 25,
        prefer_graph: bool = False,
        encryption_key: Optional[bytes] = None,
    ) -> None:
        self._http_client = http_client
        self._imap_factory = imap_factory
        self._token_url = token_url
        self._imap_host = imap_host
        self._imap_port = imap_port
        self._graph_messages_url = graph_messages_url
        self._max_messages = max_messages
        self._prefer_graph = prefer_graph
        self._encryption_key = encryption_key

    async def exchange_refresh_token(
        self,
        *,
        refresh_token: str,
        client_id: str,
        scope: str = IMAP_SCOPE,
    ) -> tuple[str, Optional[str]]:
        """
        Exchange Microsoft OAuth2 ``refresh_token`` + ``client_id`` for a fresh
        ``access_token`` via ``POST /consumers/oauth2/v2.0/token``.
        """
        payload = {
            "client_id": client_id,
            "refresh_token": refresh_token,
            "grant_type": "refresh_token",
            "scope": scope,
        }

        async def _post(client: httpx.AsyncClient) -> httpx.Response:
            return await client.post(
                self._token_url,
                data=payload,
                headers={"Accept": "application/json"},
            )

        try:
            if self._http_client is not None:
                response = await _post(self._http_client)
            else:
                async with httpx.AsyncClient(timeout=20.0) as client:
                    response = await _post(client)
        except httpx.HTTPError as exc:
            raise MSLoginError(f"Outlook OAuth2 token request failed: {exc}") from exc

        try:
            data = response.json()
        except ValueError as exc:
            raise MSLoginError(
                f"Outlook OAuth2 token response invalid JSON (HTTP {response.status_code})"
            ) from exc

        if response.status_code >= 400 or not isinstance(data, dict) or not data.get("access_token"):
            err_code = data.get("error", "unknown_error") if isinstance(data, dict) else "http_error"
            err_desc = data.get("error_description", "") if isinstance(data, dict) else ""
            raise MSLoginError(
                f"Outlook OAuth2 token exchange failed ({response.status_code}, {err_code}): {err_desc}"
            )

        return str(data["access_token"]), (
            str(data["scope"]) if data.get("scope") is not None else None
        )

    async def _fetch_messages_imap(
        self,
        email_addr: str,
        access_token: str,
        since_utc: datetime,
    ) -> list[EmailMessageRecord]:
        try:
            return await asyncio.to_thread(
                _sync_imap_fetch,
                email_addr=email_addr,
                access_token=access_token,
                since_utc=since_utc,
                host=self._imap_host,
                port=self._imap_port,
                max_messages=self._max_messages,
                imap_factory=self._imap_factory,
            )
        except Exception as exc:
            raise MSLoginError(f"Outlook IMAP XOAUTH2 fetch failed: {exc}") from exc

    async def _fetch_messages_graph(
        self,
        access_token: str,
        since_utc: datetime,
    ) -> list[EmailMessageRecord]:
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        }
        params = {
            "$top": str(self._max_messages),
            "$orderby": "receivedDateTime desc",
            "$select": "subject,from,receivedDateTime,body,bodyPreview",
        }

        async def _get(client: httpx.AsyncClient) -> httpx.Response:
            return await client.get(self._graph_messages_url, headers=headers, params=params)

        try:
            if self._http_client is not None:
                response = await _get(self._http_client)
            else:
                async with httpx.AsyncClient(timeout=20.0) as client:
                    response = await _get(client)
        except httpx.HTTPError as exc:
            raise MSLoginError(f"Microsoft Graph /me/messages request failed: {exc}") from exc

        if response.status_code >= 400:
            raise MSLoginError(
                f"Microsoft Graph /me/messages error HTTP {response.status_code}: {response.text[:250]}"
            )

        data = response.json()
        items: Sequence[Any] = data.get("value", []) if isinstance(data, dict) else []
        records: list[EmailMessageRecord] = []

        for item in items:
            if not isinstance(item, dict):
                continue
            raw_dt = str(item.get("receivedDateTime") or "").strip()
            received_at = datetime.now(tz=timezone.utc)
            if raw_dt:
                try:
                    received_at = _ensure_utc(
                        datetime.fromisoformat(raw_dt.replace("Z", "+00:00"))
                    )
                except ValueError:
                    pass
            if received_at < since_utc:
                continue

            sender_info = item.get("from") or {}
            email_obj = sender_info.get("emailAddress") if isinstance(sender_info, dict) else {}
            sender = (
                str(email_obj.get("address") or email_obj.get("name") or "")
                if isinstance(email_obj, dict)
                else ""
            )

            body_obj = item.get("body") if isinstance(item.get("body"), dict) else {}
            content_type = str(body_obj.get("contentType") or "").lower()
            content = str(body_obj.get("content") or item.get("bodyPreview") or "")

            records.append(
                EmailMessageRecord(
                    subject=str(item.get("subject") or ""),
                    sender=sender,
                    received_at=received_at,
                    text_body=content if content_type != "html" else str(item.get("bodyPreview") or ""),
                    html_body=content if content_type == "html" else "",
                )
            )

        records.sort(key=lambda r: r.received_at, reverse=True)
        return records

    async def fetch_recent_messages(
        self,
        account: MSAccount,
        *,
        since_utc: Optional[datetime] = None,
    ) -> list[EmailMessageRecord]:
        """
        Authenticate using stored OAuth2 credentials and read emails received
        since ``since_utc`` (defaults to the last 15 minutes).
        """
        effective_since = (
            _ensure_utc(since_utc)
            if since_utc is not None
            else datetime.now(tz=timezone.utc) - timedelta(minutes=DEFAULT_LOOKBACK_MINUTES)
        )

        cred = decrypt_account_secret(account, key=self._encryption_key)
        if cred.get("type") != "outlook_oauth2":
            raise MSLoginError(
                f"MSAccount #{account.id} ({account.email}) does not store Outlook OAuth2 credentials."
            )

        refresh_token = str(cred["refresh_token"])
        client_id = str(cred["client_id"])

        if self._prefer_graph:
            token, _ = await self.exchange_refresh_token(
                refresh_token=refresh_token,
                client_id=client_id,
                scope=GRAPH_SCOPE,
            )
            return await self._fetch_messages_graph(token, effective_since)

        imap_err: Optional[Exception] = None
        try:
            token, granted_scope = await self.exchange_refresh_token(
                refresh_token=refresh_token,
                client_id=client_id,
                scope=IMAP_SCOPE,
            )
            if granted_scope and "mail.read" in granted_scope.lower() and "imap" not in granted_scope.lower():
                return await self._fetch_messages_graph(token, effective_since)
            return await self._fetch_messages_imap(account.email, token, effective_since)
        except MSLoginError as exc:
            imap_err = exc
            logger.warning(
                "IMAP OAuth2 failed for MSAccount #{} ({}), trying Graph fallback: {}",
                account.id,
                account.email,
                exc,
            )

        try:
            graph_token, _ = await self.exchange_refresh_token(
                refresh_token=refresh_token,
                client_id=client_id,
                scope=GRAPH_SCOPE,
            )
            return await self._fetch_messages_graph(graph_token, effective_since)
        except MSLoginError as graph_exc:
            raise MSLoginError(
                f"Both Outlook IMAP ({imap_err}) and Graph fallback ({graph_exc}) failed "
                f"for MSAccount #{account.id}."
            ) from graph_exc

    async def fetch_latest_xbox_gift_code(
        self,
        account: MSAccount,
        expected_game_title: Optional[str] = None,
        since_utc: Optional[datetime] = None,
    ) -> Optional[str]:
        """
        Return the newest normalized 25-char Xbox gift key from recent Microsoft
        Store emails, or ``None`` if no matching key has arrived yet.
        """
        if settings.DRY_RUN:
            logger.info(
                "[DRY_RUN] Returning simulated Xbox gift key for MSAccount #{}",
                account.id,
            )
            return DRY_RUN_XBOX_GIFT_CODE

        messages = await self.fetch_recent_messages(account, since_utc=since_utc)
        for msg in messages:
            if not _is_microsoft_gift_email(msg):
                continue
            if not _matches_game_title(msg, expected_game_title):
                continue
            code = extract_xbox_gift_code_from_text(msg.html_body, is_html=True)
            if code is None:
                code = extract_xbox_gift_code_from_text(msg.text_body, is_html=False)
            if code is not None:
                return code

        return None

    async def fetch_latest_security_otp(
        self,
        account: MSAccount,
        since_utc: Optional[datetime] = None,
    ) -> Optional[str]:
        """
        Return the latest 4-8 digit Microsoft security/login verification code
        from recent emails, or ``None`` if none found.
        """
        if settings.DRY_RUN:
            logger.info(
                "[DRY_RUN] Returning simulated Microsoft security OTP for MSAccount #{}",
                account.id,
            )
            return DRY_RUN_SECURITY_OTP

        messages = await self.fetch_recent_messages(account, since_utc=since_utc)
        for msg in messages:
            if not _is_microsoft_security_email(msg):
                continue
            otp = extract_security_otp_from_text(msg.html_body, is_html=True)
            if otp is None:
                otp = extract_security_otp_from_text(msg.text_body, is_html=False)
            if otp is not None:
                return otp

        return None
